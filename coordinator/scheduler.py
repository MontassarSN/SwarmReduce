import json
import logging
import os
import threading
import time

from common import config
from jobs import get_job
from jobs.base import read_chunk, split_file

log = logging.getLogger("scheduler")


class Task:
    def __init__(self, task_id, job_id, phase, spec):
        self.task_id = task_id
        self.job_id = job_id
        self.phase = phase           
        self.spec = spec             
        self.state = "pending"       
        self.attempts = 0
        self.worker = None
        self.started = 0.0
        self.deadline = 0.0

    def copy(self):
        """Snapshot given to a worker (attempt number must stay frozen)."""
        t = Task(self.task_id, self.job_id, self.phase, self.spec)
        t.state = self.state
        t.attempts = self.attempts
        t.worker = self.worker
        t.started = self.started
        t.deadline = self.deadline
        return t


class Job:
    def __init__(self, job_id, name, file, path, params, submitted_by):
        self.job_id = job_id
        self.name = name
        self.file = file
        self.path = path
        self.params = params
        self.submitted_by = submitted_by
        self.state = "queued"         
        self.created = time.time()
        self.started = 0.0
        self.finished = 0.0
        self.n_map = 0
        self.n_reduce = 0
        self.map_done = 0
        self.reduce_done = 0
        self.records = 0
        self.retries = 0
        self.error = None
        self.result = None
        self.partials = {}            
        self.reduced = {}
        self.map_seconds = 0.0
        self.reduce_seconds = 0.0

    def summary(self):
        end = self.finished or time.time()
        return {
            "job_id": self.job_id, "name": self.name, "file": self.file, "params": self.params,
            "state": self.state, "submitted_by": self.submitted_by,
            "map": [self.map_done, self.n_map], "reduce": [self.reduce_done, self.n_reduce],
            "records": self.records, "retries": self.retries, "error": self.error,
            "elapsed": round(end - self.started, 2) if self.started else 0.0,
            "map_seconds": round(self.map_seconds, 2),
            "reduce_seconds": round(self.reduce_seconds, 2),
        }


class Scheduler:
    def __init__(self, events, metrics, data_dir=config.DATA_DIR,
                 results_dir=config.RESULTS_DIR, num_partitions=config.NUM_PARTITIONS,
                 chunk_bytes=config.CHUNK_BYTES, max_attempts=config.MAX_ATTEMPTS,
                 task_timeout=config.TASK_TIMEOUT,
                 max_concurrent_jobs=config.MAX_CONCURRENT_JOBS):
        self.events = events
        self.metrics = metrics
        self.data_dir = data_dir
        self.results_dir = results_dir
        self.num_partitions = num_partitions
        self.chunk_bytes = chunk_bytes
        self.max_attempts = max_attempts
        self.task_timeout = task_timeout
        self.lock = threading.RLock()
        self.cv_tasks = threading.Condition(self.lock)
        self.cv_progress = threading.Condition(self.lock)
        self.job_slots = threading.Semaphore(max_concurrent_jobs)
        self.tasks = {}
        self.pending = []             # FIFO list of task ids
        self.running = set()
        self.jobs = {}
        self._job_counter = 0
        os.makedirs(results_dir, exist_ok=True)

    def submit_job(self, name, path, params, submitted_by="unknown"):
        job_def = get_job(name)
        clean = job_def.clean_params(params)
        with self.lock:
            self._job_counter += 1
            job_id = "j%d" % self._job_counter
            job = Job(job_id, name, os.path.basename(path), path, clean, submitted_by)
            self.jobs[job_id] = job
        self.events.publish("job_submitted",
                            "Job %s (%s) submitted by %s" % (job_id, name, submitted_by),
                            job_id=job_id)
        threading.Thread(target=self._run_job, args=(job,), name="job-%s" % job_id,
                         daemon=True).start()
        return job_id

    def _run_job(self, job):
        try:
            with self.job_slots:
                self._map_phase(job)
                if job.state == "failed":
                    return
                self._reduce_phase(job)
                if job.state == "failed":
                    return
                self._finish(job)
        except Exception as exc:
            log.exception("job %s crashed", job.job_id)
            with self.lock:
                self._fail_job(job, "internal error: %s" % exc)

    def _map_phase(self, job):
        job.started = time.time()
        job.state = "map"
        ranges = split_file(job.path, self.chunk_bytes)
        with self.lock:
            job.n_map = len(ranges)
            for i, (offset, length) in enumerate(ranges):
                self._add_task(job, "map", {"offset": offset, "length": length},
                               "%s-m%d" % (job.job_id, i))
            self.cv_tasks.notify_all()
        self.events.publish("job_started",
                            "Job %s: map phase, %d tasks" % (job.job_id, len(ranges)),
                            job_id=job.job_id)
        # Shuffle barrier: wait until every map task is done (Condition, not Barrier,
        # because the number of tasks is known only after split_file).
        self._wait(job, lambda: job.map_done >= job.n_map)
        job.map_seconds = time.time() - job.started

    def _reduce_phase(self, job):
        started = time.time()
        with self.lock:
            if job.state == "failed":
                return
            job.state = "reduce"
            job.n_reduce = self.num_partitions
            for pid in range(self.num_partitions):
                self._add_task(job, "reduce", {"partition": pid},
                               "%s-r%d" % (job.job_id, pid))
            self.cv_tasks.notify_all()
        self.events.publish("phase_changed",
                            "Job %s: shuffle done, reduce phase" % job.job_id,
                            job_id=job.job_id)
        self._wait(job, lambda: job.reduce_done >= job.n_reduce)
        job.reduce_seconds = time.time() - started

    def _finish(self, job):
        merged = {}
        for partition in job.reduced.values():
            merged.update(partition)
        result = get_job(job.name).finalize(merged, job.params)
        path = os.path.join(self.results_dir, "%s.json" % job.job_id)
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"job": job.summary(), "result": result}, f, indent=1)
        with self.lock:
            job.result = result
            job.state = "done"
            job.finished = time.time()
            job.partials.clear()
            job.reduced.clear()
            self.cv_progress.notify_all()
        self.events.publish(
            "job_done",
            "Job %s finished in %.2fs (%d records, %d retries)" % (
                job.job_id, job.finished - job.started, job.records, job.retries),
            "success", job_id=job.job_id)

    def _wait(self, job, done):
        """Always wait in a while loop (never `if cv.wait`)."""
        with self.cv_progress:
            while job.state != "failed" and not done():
                self.cv_progress.wait(timeout=1.0)

    def _add_task(self, job, phase, spec, task_id):
        self.tasks[task_id] = Task(task_id, job.job_id, phase, spec)
        self.pending.append(task_id)

    def next_task(self, worker_id, timeout=2.0):
        end = time.time() + timeout
        with self.cv_tasks:
            while True:
                while not self.pending:
                    remaining = end - time.time()
                    if remaining <= 0:
                        return None
                    self.cv_tasks.wait(remaining)
                task = self.tasks[self.pending.pop(0)]
                if task.state != "pending" or self.jobs[task.job_id].state == "failed":
                    continue
                task.state = "running"
                task.worker = worker_id
                task.attempts += 1
                task.started = time.time()
                task.deadline = task.started + self.task_timeout
                self.running.add(task.task_id)
                return task.copy()

    def build_payload(self, task):
        job = self.jobs[task.job_id]
        payload = {
            "type": "task", "job_id": job.job_id, "task_id": task.task_id,
            "attempt": task.attempts, "phase": task.phase, "job": job.name,
            "params": job.params, "partitions": self.num_partitions,
        }
        if task.phase == "map":
            payload["text"] = read_chunk(job.path, task.spec["offset"], task.spec["length"])
        else:
            with self.lock:
                payload["partials"] = list(job.partials.get(task.spec["partition"], []))
        return payload

    def complete(self, worker_id, task_id, attempt, output):
        with self.lock:
            task = self.tasks.get(task_id)
            if (task is None or task.state != "running"
                    or task.attempts != attempt or task.worker != worker_id):
                self.metrics.inc("duplicate_results")
                self.events.publish("duplicate_result",
                                    "Ignored late/duplicate result for %s from %s" % (
                                        task_id, worker_id), "warning")
                return False
            job = self.jobs[task.job_id]
            try:
                self._store_output(job, task, output)
            except (ValueError, TypeError, KeyError) as exc:
                self._retry_or_fail(task, "invalid output from %s: %s" % (worker_id, exc))
                return False
            task.state = "done"
            self.running.discard(task_id)
            self.metrics.record_task()
            self.cv_progress.notify_all()
            return True

    def _store_output(self, job, task, output):
        if task.phase == "map":
            partitions, records = output["partitions"], output["records"]
            if not isinstance(partitions, dict) or not isinstance(records, int):
                raise ValueError("bad map output")
            checked = {}
            for pid, data in partitions.items():
                if not isinstance(data, dict) or not 0 <= int(pid) < self.num_partitions:
                    raise ValueError("bad partition")
                checked[int(pid)] = data
            for pid, data in checked.items():
                if data:
                    job.partials.setdefault(pid, []).append(data)
            job.records += records
            job.map_done += 1
        else:
            merged = output["merged"]
            if not isinstance(merged, dict):
                raise ValueError("bad reduce output")
            job.reduced[task.spec["partition"]] = merged
            job.reduce_done += 1

    def fail(self, worker_id, task_id, attempt, reason):
        with self.lock:
            task = self.tasks.get(task_id)
            if task and task.state == "running" and task.attempts == attempt and task.worker == worker_id:
                self._retry_or_fail(task, "%s: %s" % (worker_id, reason))

    def worker_lost(self, worker_id):
        with self.lock:
            lost = [t for t in self.running if self.tasks[t].worker == worker_id]
            for task_id in lost:
                self._retry_or_fail(self.tasks[task_id], "worker %s lost" % worker_id)

    def check_timeouts(self):
        now = time.time()
        with self.lock:
            late = [t for t in self.running if self.tasks[t].deadline < now]
            for task_id in late:
                self._retry_or_fail(self.tasks[task_id], "task timeout")

    def _retry_or_fail(self, task, reason):
        self.running.discard(task.task_id)
        job = self.jobs[task.job_id]
        if job.state == "failed":
            task.state = "cancelled"
        elif task.attempts >= self.max_attempts:
            task.state = "failed"
            self._fail_job(job, "task %s failed %d times (%s)" % (
                task.task_id, task.attempts, reason))
        else:
            task.state = "pending"
            task.worker = None
            job.retries += 1
            self.pending.insert(0, task.task_id)   # retry first
            self.metrics.inc("task_retries")
            self.events.publish(
                "task_retried",
                "Task %s re-queued: %s (attempt %d/%d)" % (
                    task.task_id, reason, task.attempts, self.max_attempts),
                "warning", job_id=job.job_id)
            self.cv_tasks.notify()

    def _fail_job(self, job, reason):
        if job.state == "failed":
            return
        job.state = "failed"
        job.error = reason
        job.finished = time.time()
        self.events.publish("job_failed", "Job %s failed: %s" % (job.job_id, reason),
                            "error", job_id=job.job_id)
        self.cv_progress.notify_all()

    def job_summary(self, job_id):
        with self.lock:
            job = self.jobs.get(job_id)
            return job.summary() if job else None

    def job_result(self, job_id):
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                return None
            return {"summary": job.summary(),
                    "result": job.result if job.state == "done" else None}

    def list_jobs(self):
        with self.lock:
            return [j.summary() for j in self.jobs.values()]

    def snapshot(self):
        with self.lock:
            return {"jobs": [j.summary() for j in self.jobs.values()],
                    "pending": len(self.pending), "running": len(self.running)}

import threading
import unittest

from coordinator.events import EventBus, Metrics
from coordinator.scheduler import Scheduler
from jobs import get_job
from jobs.base import run_serial
from tests.helpers import make_reviews, tmpdir
from worker.executor import ParallelExecutor


def make_scheduler(d, **kw):
    kw.setdefault("chunk_bytes", 20_000)
    return Scheduler(EventBus(), Metrics(), data_dir=d, results_dir=d, **kw)


def drain(sched, job_id, worker="w1"):
    """Act as one worker until the job ends."""
    ex = ParallelExecutor(1)
    while sched.jobs[job_id].state not in ("done", "failed"):
        task = sched.next_task(worker, timeout=0.2)
        if task is None:
            continue
        out = ex.run(sched.build_payload(task))
        sched.complete(worker, task.task_id, task.attempts, out)


class SchedulerTests(unittest.TestCase):
    def test_job_completes_and_matches_serial(self):
        with tmpdir() as d:
            path = make_reviews(d, 3000)
            sched = make_scheduler(d)
            job_id = sched.submit_job("game_stats", path, {})
            drain(sched, job_id)
            job = get_job("game_stats")
            self.assertEqual(sched.jobs[job_id].state, "done")
            self.assertEqual(sched.jobs[job_id].result, run_serial(job, path, job.clean_params({}))[0])

    def test_lost_worker_task_is_requeued_and_late_result_ignored(self):
        with tmpdir() as d:
            sched = make_scheduler(d)
            path = make_reviews(d, 3000)
            job_id = sched.submit_job("wordcount", path, {})
            first = None
            while first is None:
                first = sched.next_task("dead-worker", timeout=0.2)
            sched.worker_lost("dead-worker")
            second = sched.next_task("w2", timeout=1.0)
            self.assertEqual(second.task_id, first.task_id)                      # same task, back at the front
            self.assertEqual(second.attempts, 2)
            ex = ParallelExecutor(1)
            late = ex.run(sched.build_payload(first))
            self.assertFalse(sched.complete("dead-worker", first.task_id, first.attempts, late))   # ignored
            self.assertTrue(sched.complete("w2", second.task_id, second.attempts, late))
            self.assertFalse(sched.complete("w2", second.task_id, second.attempts, late))          # duplicate
            drain(sched, job_id, "w2")
            self.assertEqual(sched.jobs[job_id].state, "done")
            self.assertGreaterEqual(sched.jobs[job_id].retries, 1)

    def test_job_fails_after_max_attempts(self):
        with tmpdir() as d:
            sched = make_scheduler(d, max_attempts=2)
            job_id = sched.submit_job("wordcount", make_reviews(d, 500), {})
            for _ in range(2):
                task = None
                while task is None:
                    task = sched.next_task("w", timeout=0.2)
                sched.fail("w", task.task_id, task.attempts, "boom")
            self.assertEqual(sched.jobs[job_id].state, "failed")
            self.assertIn("failed 2 times", sched.jobs[job_id].error)

    def test_timeout_requeues(self):
        with tmpdir() as d:
            sched = make_scheduler(d, task_timeout=0.05)
            sched.submit_job("wordcount", make_reviews(d, 500), {})
            task = None
            while task is None:
                task = sched.next_task("slow", timeout=0.2)
            import time
            time.sleep(0.1)
            sched.check_timeouts()
            again = sched.next_task("fast", timeout=1.0)
            self.assertEqual((again.task_id, again.attempts), (task.task_id, 2))

    def test_invalid_output_is_rejected(self):
        with tmpdir() as d:
            sched = make_scheduler(d)
            sched.submit_job("wordcount", make_reviews(d, 500), {})
            task = None
            while task is None:
                task = sched.next_task("w", timeout=0.2)
            self.assertFalse(sched.complete("w", task.task_id, task.attempts,
                                            {"partitions": {"99": {"x": 1}}, "records": 1}))

    def test_no_task_is_given_twice_under_concurrency(self):
        """Race-condition test: 8 threads pull tasks at once; every task must go to exactly one."""
        with tmpdir() as d:
            sched = make_scheduler(d, chunk_bytes=2_000)
            sched.submit_job("wordcount", make_reviews(d, 6000), {})
            got, lock = [], threading.Lock()

            def pull():
                while True:
                    task = sched.next_task("w", timeout=0.3)
                    if task is None:
                        return
                    with lock:
                        got.append(task.task_id)

            threads = [threading.Thread(target=pull) for _ in range(8)]
            [t.start() for t in threads]
            [t.join() for t in threads]
            self.assertGreater(len(got), 20)
            self.assertEqual(len(got), len(set(got)))

    def test_job_slots_semaphore_limits_concurrent_jobs(self):
        with tmpdir() as d:
            sched = make_scheduler(d, max_concurrent_jobs=1)
            path = make_reviews(d, 500)
            j1, j2 = sched.submit_job("wordcount", path, {}), sched.submit_job("wordcount", path, {})
            import time
            time.sleep(0.3)
            states = {sched.jobs[j1].state, sched.jobs[j2].state}
            self.assertIn("queued", states)                                       # the second waits for a slot
            drain(sched, j1); drain(sched, j2)
            self.assertEqual({sched.jobs[j1].state, sched.jobs[j2].state}, {"done"})


if __name__ == "__main__":
    unittest.main()

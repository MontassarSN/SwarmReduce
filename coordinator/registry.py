import threading
import time


class WorkerInfo:
    def __init__(self, worker_id, name, addr, conn):
        now = time.time()
        self.worker_id = worker_id
        self.name = name
        self.addr = addr
        self.registered = now
        self.last_seen = now
        self.state = "alive"          # alive | dead
        self.seq = -1
        self.tasks_done = 0
        self.busy_seconds = 0.0
        self.current_task = None
        self.metrics = {}
        self.conn = conn              # TCP socket, closed when we fence the worker


class WorkerRegistry:
    def __init__(self, interval, missed):
        self._lock = threading.Lock()
        self._workers = {}
        self._counter = 0
        self.timeout = interval * missed

    def register(self, name, addr, conn):
        with self._lock:
            self._counter += 1
            worker_id = "%s-%d" % (name, self._counter)
            self._workers[worker_id] = WorkerInfo(worker_id, name, addr, conn)
            return worker_id

    def heartbeat(self, worker_id, seq, metrics):
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None or info.state != "alive" or seq <= info.seq:
                return False
            info.seq = seq
            info.last_seen = time.time()
            clean = {}
            for k, v in metrics.items():
                if isinstance(v, (int, float, str)):
                    clean[k] = v
            info.metrics = clean
            return True

    def check_timeouts(self, now=None):
        now = now if now is not None else time.time()
        dead = []
        with self._lock:
            for info in self._workers.values():
                if info.state == "alive" and now - info.last_seen > self.timeout:
                    info.state = "dead"
                    dead.append(info.worker_id)
        return dead

    def mark_dead(self, worker_id):
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None or info.state == "dead":
                return False
            info.state = "dead"
            return True

    def assign(self, worker_id, task_id):
        with self._lock:
            if worker_id in self._workers:
                self._workers[worker_id].current_task = task_id

    def task_done(self, worker_id, duration, accepted):
        with self._lock:
            info = self._workers.get(worker_id)
            if info is not None:
                info.current_task = None
                if accepted:
                    info.tasks_done += 1
                    info.busy_seconds += float(duration)

    def get_conn(self, worker_id):
        with self._lock:
            info = self._workers.get(worker_id)
            return info.conn if info else None

    def alive_count(self):
        with self._lock:
            n = 0
            for w in self._workers.values():
                if w.state == "alive":
                    n += 1
            return n

    def snapshot(self):
        now = time.time()
        with self._lock:
            rows = []
            for w in self._workers.values():
                rows.append({
                    "worker_id": w.worker_id, "name": w.name, "addr": w.addr, "state": w.state,
                    "tasks_done": w.tasks_done, "busy_seconds": round(w.busy_seconds, 2),
                    "current_task": w.current_task, "last_seen_ago": round(now - w.last_seen, 1),
                    "uptime": round(now - w.registered, 1), "metrics": w.metrics,
                })
            return rows

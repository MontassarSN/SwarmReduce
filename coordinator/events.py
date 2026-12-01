
import logging
import os
import queue
import threading
import time

from common import config

log = logging.getLogger("events")


class EventBus:
    def __init__(self, history=500):
        self._lock = threading.Lock()
        self._events = []
        self._history = history
        self._next_id = 1
        self._queue = queue.Queue()
        self._notifiers = []
        self._thread = None

    def publish(self, kind, message, level="info", **data):
        with self._lock:
            event = {"id": self._next_id, "ts": time.time(), "kind": kind, "level": level,
                     "message": message, "data": data}
            self._next_id += 1
            self._events.append(event)
            if len(self._events) > self._history:
                self._events.pop(0)
        self._queue.put(event)
        return event

    def since(self, last_id, limit=100):
        with self._lock:
            found = [e for e in self._events if e["id"] > last_id]
            return found[-limit:]

    def last_id(self):
        with self._lock:
            return self._next_id - 1

    def add_notifier(self, notifier):
        self._notifiers.append(notifier)

    def start(self):
        self._thread = threading.Thread(target=self._dispatch_loop, name="notifier", daemon=True)
        self._thread.start()

    def stop(self):
        # Sentinel object (not None) so the consumer can stop cleanly.
        self._queue.put({"kind": "_stop"})

    def _dispatch_loop(self):
        while True:
            event = self._queue.get()
            if event.get("kind") == "_stop":
                return
            for notifier in self._notifiers:
                try:
                    notifier(event)
                except Exception:
                    log.exception("notifier failed")


def console_notifier(event):
    level = {"error": logging.ERROR, "warning": logging.WARNING}.get(event["level"], logging.INFO)
    logging.getLogger("notify").log(level, "%s: %s", event["kind"], event["message"])


class Metrics:
    """Named counters + tasks finished per second (for the status page)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._buckets = []   # [second, count], at most 600 entries
        self._counters = {}

    def record_task(self):
        now = int(time.time())
        with self._lock:
            if self._buckets and self._buckets[-1][0] == now:
                self._buckets[-1][1] += 1
            else:
                self._buckets.append([now, 1])
                if len(self._buckets) > 600:
                    self._buckets.pop(0)
            self._counters["tasks_done"] = self._counters.get("tasks_done", 0) + 1

    def inc(self, name, amount=1):
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + amount

    def counters(self):
        with self._lock:
            return dict(self._counters)

    def series(self, seconds=60):
        now = int(time.time())
        with self._lock:
            by_second = dict(self._buckets)
        return [by_second.get(now - seconds + 1 + i, 0) for i in range(seconds)]


class AuditLog:
    """Append-only file: who did what, from which IP."""

    def __init__(self, directory=config.LOG_DIR):
        os.makedirs(directory, exist_ok=True)
        self._path = os.path.join(directory, "audit.log")
        self._lock = threading.Lock()

    def log(self, ip, actor, action, detail=""):
        line = "%s\t%s\t%s\t%s\t%s\n" % (
            time.strftime("%Y-%m-%d %H:%M:%S"), ip, actor, action, detail)
        with self._lock:
            with open(self._path, "a", encoding="utf-8") as f:
                f.write(line)

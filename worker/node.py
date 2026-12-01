import argparse
import json
import logging
import os
import socket
import threading
import time

from common import config
from common.net import connect_authenticated
from common.protocol import AuthError, ConnectionClosed, ProtocolError, recv_msg, send_msg
from common.security import compute_mac
from worker.executor import ParallelExecutor

log = logging.getLogger("worker")

try:
    import psutil  # optional: CPU % on the status page
except ImportError:
    psutil = None


class WorkerNode:
    def __init__(self, host=config.HOST, tcp_port=config.TCP_PORT,
                 udp_port=config.UDP_PORT, name="worker", processes=1,
                 tls=False, cert_dir=config.CERT_DIR, die_after=0):
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.name = name
        self.tls = tls
        self.cert_dir = cert_dir
        self.die_after = die_after
        self.executor = ParallelExecutor(processes)
        self.stop_event = threading.Event()
        self.worker_id = None
        self.tasks_done = 0
        self._received = 0
        self._current = ""

    def run(self):
        threading.Thread(target=self._heartbeat_loop, name="heartbeat", daemon=True).start()
        try:
            while not self.stop_event.is_set():
                try:
                    sock, reply = connect_authenticated(
                        self.host, self.tcp_port, "worker", self.name,
                        tls=self.tls, cert_dir=self.cert_dir)
                except AuthError as exc:
                    log.error("authentication refused: %s", exc)
                    return
                except (OSError, ProtocolError, ConnectionClosed) as exc:
                    log.warning("coordinator unreachable (%s), retrying in 2s", exc)
                    self.stop_event.wait(2.0)
                    continue
                self.worker_id = reply["worker_id"]
                log.info("registered as %s", self.worker_id)
                try:
                    self._session(sock)
                except (OSError, ProtocolError, ConnectionClosed) as exc:
                    log.warning("connection lost: %s", exc)
                finally:
                    self.worker_id = None
                    sock.close()
                self.stop_event.wait(1.0)
        finally:
            self.executor.close()

    def _session(self, sock):
        while not self.stop_event.is_set():
            send_msg(sock, {"type": "get_task"})
            msg = recv_msg(sock)
            if msg["type"] == "shutdown":
                log.info("coordinator is shutting down")
                self.stop_event.set()
            elif msg["type"] == "task":
                self._handle_task(sock, msg)

    def _handle_task(self, sock, task):
        self._received += 1
        self._current = task["task_id"]
        if self.die_after and self._received >= self.die_after:
            log.error("simulated crash while running %s", task["task_id"])
            os._exit(1)
        started = time.time()
        try:
            output = self.executor.run(task)
        except Exception as exc:
            log.exception("task %s failed", task["task_id"])
            send_msg(sock, {"type": "task_error", "job_id": task["job_id"],
                            "task_id": task["task_id"], "attempt": task["attempt"],
                            "error": repr(exc)[:500]})
        else:
            duration = time.time() - started
            send_msg(sock, {"type": "result", "job_id": task["job_id"],
                            "task_id": task["task_id"], "attempt": task["attempt"],
                            "output": output, "duration": duration})
            self.tasks_done += 1
            log.info("%s done in %.2fs", task["task_id"], duration)
        recv_msg(sock)  # ack
        self._current = ""

    def _heartbeat_loop(self):
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        secret = config.role_secret("worker")
        seq = 0
        while not self.stop_event.is_set():
            if self.worker_id is not None:
                seq += 1
                ts = int(time.time())
                packet = {
                    "worker_id": self.worker_id, "seq": seq, "ts": ts,
                    "mac": compute_mac(secret, self.worker_id, str(seq), str(ts)),
                    "metrics": {"tasks_done": self.tasks_done, "task": self._current},
                }
                if psutil is not None:
                    packet["metrics"]["cpu"] = psutil.cpu_percent(interval=None)
                try:
                    udp.sendto(json.dumps(packet).encode(), (self.host, self.udp_port))
                except OSError:
                    pass
            self.stop_event.wait(config.HEARTBEAT_INTERVAL)
        udp.close()


def main():
    parser = argparse.ArgumentParser(description="SwarmReduce worker")
    parser.add_argument("--host", default=config.HOST)
    parser.add_argument("--port", type=int, default=config.TCP_PORT)
    parser.add_argument("--udp-port", type=int, default=config.UDP_PORT)
    parser.add_argument("--name", default="worker")
    parser.add_argument("--processes", type=int, default=2)
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--cert-dir", default=config.CERT_DIR)
    parser.add_argument("--die-after", type=int, default=0,
                        help="chaos test: crash on the Nth task")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)-7s [%(threadName)s] %(message)s",
                        datefmt="%H:%M:%S")
    node = WorkerNode(args.host, args.port, args.udp_port, args.name, args.processes,
                      args.tls, args.cert_dir, args.die_after)
    try:
        node.run()
    except KeyboardInterrupt:
        node.stop_event.set()


if __name__ == "__main__":
    main()

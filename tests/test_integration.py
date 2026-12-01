"""End-to-end tests: real sockets, real threads, a coordinator and workers inside this process."""
import socket
import struct
import threading
import time
import unittest

from client.api import SwarmClient
from common import config
from common.protocol import AuthError, ConnectionClosed, ProtocolError, recv_msg
from coordinator.events import EventBus, Metrics
from coordinator.scheduler import Scheduler
from coordinator.server import Coordinator
from jobs import get_job
from jobs.base import run_serial
from tests.helpers import free_port, make_reviews, tmpdir
from worker.node import WorkerNode


class ClusterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tmpdir()
        cls.dir = cls._tmp.name
        cls.path = make_reviews(cls.dir, 5000)
        cls._old = config.DATA_DIR
        config.DATA_DIR = cls.dir
        sched = Scheduler(EventBus(), Metrics(), data_dir=cls.dir, results_dir=cls.dir, chunk_bytes=30_000)
        cls.coord = Coordinator(tcp_port=free_port(), udp_port=free_port(udp=True), dash_port=None, scheduler=sched)
        cls.coord.start()
        cls.nodes = []
        for i in range(2):
            node = WorkerNode("127.0.0.1", cls.coord.tcp_port, cls.coord.udp_port, f"t{i}", processes=1)
            threading.Thread(target=node.run, daemon=True).start()
            cls.nodes.append(node)
        end = time.time() + 10
        while cls.coord.registry.alive_count() < 2 and time.time() < end:
            time.sleep(0.05)

    @classmethod
    def tearDownClass(cls):
        for n in cls.nodes:
            n.stop_event.set()
        cls.coord.stop()
        config.DATA_DIR = cls._old
        cls._tmp.cleanup()

    def client(self, **kw):
        return SwarmClient("127.0.0.1", self.coord.tcp_port, **kw)

    def test_full_job_over_the_network_matches_serial(self):
        for name, params in (("wordcount", {"max_stars": 2}), ("game_stats", {}), ("volume", {"granularity": "hour"})):
            with self.client() as c:
                reply = c.wait(c.submit(name, "reviews.jsonl", params), poll=0.05, timeout=60)
            job = get_job(name)
            expected = run_serial(job, self.path, job.clean_params(params))[0]
            self.assertEqual(reply["summary"]["state"], "done")
            self.assertEqual(reply["result"], expected, name)

    def test_heartbeats_reach_the_registry(self):
        end = time.time() + 6
        while time.time() < end and self.coord.metrics.counters().get("heartbeats_ok", 0) < 2:
            time.sleep(0.2)
        self.assertGreaterEqual(self.coord.metrics.counters().get("heartbeats_ok", 0), 2)

    def test_wrong_secret_is_refused(self):
        with self.assertRaises((AuthError, ConnectionClosed, ProtocolError)):
            with self.client(secret=b"wrong"):
                pass

    def test_forbidden_requests_are_refused(self):
        with self.client() as c:
            with self.assertRaises(ProtocolError):
                c.request({"type": "get_task"})
        with self.client() as c:                                      # role client may not read stats
            with self.assertRaises(ProtocolError):
                c.request({"type": "stats"})
        with self.client(role="admin") as c:
            self.assertIn("workers", c.stats())

    def test_bad_input_is_refused(self):
        with self.client() as c:
            for job, file, params in (("rm -rf", "reviews.jsonl", {}), ("wordcount", "../secret", {}),
                                      ("wordcount", "reviews.jsonl", {"top_n": -5})):
                with self.assertRaises(ProtocolError):
                    c.submit(job, file, params)

    def test_oversized_frame_before_auth_is_dropped(self):
        s = socket.create_connection(("127.0.0.1", self.coord.tcp_port), timeout=5)
        recv_msg(s)
        s.sendall(struct.pack(">I", 500_000_000))
        try:
            reply = recv_msg(s)
            self.assertEqual(reply["type"], "auth_fail")
        except (ConnectionClosed, OSError):
            pass
        s.close()

    def test_forged_heartbeat_is_dropped(self):
        before = self.coord.metrics.counters().get("heartbeats_dropped", 0)
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp.sendto(b'{"worker_id":"t0-1","seq":99999,"ts":%d,"mac":"forged"}' % int(time.time()), ("127.0.0.1", self.coord.udp_port))
        udp.sendto(b"garbage", ("127.0.0.1", self.coord.udp_port))
        udp.close()
        time.sleep(0.5)
        self.assertGreaterEqual(self.coord.metrics.counters().get("heartbeats_dropped", 0), before + 2)


if __name__ == "__main__":
    unittest.main()

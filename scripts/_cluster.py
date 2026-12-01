import os
import socket
import subprocess
import sys
import time

from client.api import SwarmClient
from common import config


def free_port(udp: bool = False) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM if udp else socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class LocalCluster:
    """A coordinator and N workers on localhost, on free ports, in separate processes."""

    def __init__(self, workers: int, processes: int = 1, env: dict | None = None, die_after: dict | None = None,
                 tls: bool = False, quiet: bool = True) -> None:
        self.tcp, self.udp, self.dash = free_port(), free_port(udp=True), free_port()
        self.env = {**os.environ, "SWARM_TCP_PORT": str(self.tcp), "SWARM_UDP_PORT": str(self.udp),
                    "SWARM_DASH_PORT": str(self.dash), **(env or {})}
        self.n_workers, self.processes, self.die_after, self.tls = workers, processes, die_after or {}, tls
        self.procs: list[subprocess.Popen] = []
        self.workers: dict[str, subprocess.Popen] = {}
        self.out = subprocess.DEVNULL if quiet else None

    def _spawn(self, module: str, *args: str) -> subprocess.Popen:
        extra = ["--tls"] if self.tls else []
        p = subprocess.Popen([sys.executable, "-m", module, *args, *extra], cwd=config.ROOT, env=self.env,
                             stdout=self.out, stderr=self.out)
        self.procs.append(p)
        return p

    def start(self):
        self._spawn("coordinator.server", "--tcp-port", str(self.tcp), "--udp-port", str(self.udp),
                    "--dash-port", str(self.dash))
        self._wait_port()
        for i in range(1, self.n_workers + 1):
            name = f"w{i}"
            extra = ["--die-after", str(self.die_after[name])] if name in self.die_after else []
            self.workers[name] = self._spawn("worker.node", "--port", str(self.tcp), "--udp-port", str(self.udp),
                                             "--name", name, "--processes", str(self.processes), *extra)
        self.wait_workers(self.n_workers)
        return self

    def _wait_port(self, timeout: float = 15.0) -> None:
        end = time.time() + timeout
        while time.time() < end:
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(0.5)
                s.connect(("127.0.0.1", self.tcp))
                s.close()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("coordinator did not start")

    def client(self, role: str = "client") -> SwarmClient:
        return SwarmClient("127.0.0.1", self.tcp, role, "bench", self.tls)

    def wait_workers(self, count: int, timeout: float = 30.0) -> None:
        end = time.time() + timeout
        while time.time() < end:
            try:
                with self.client("admin") as admin:
                    if sum(w["state"] == "alive" for w in admin.stats()["workers"]) >= count:
                        return
            except Exception:
                pass
            time.sleep(0.3)
        raise RuntimeError("workers did not register in time")

    def stop(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()

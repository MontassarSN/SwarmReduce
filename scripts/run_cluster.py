import _path  # noqa: F401
import argparse
import subprocess
import sys
import time

from common import config

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--processes", type=int, default=2, help="pool size inside each worker")
    parser.add_argument("--tls", action="store_true")
    args = parser.parse_args()
    extra = ["--tls"] if args.tls else []
    procs = [subprocess.Popen([sys.executable, "-m", "coordinator.server", *extra], cwd=config.ROOT)]
    time.sleep(1.0)
    for i in range(1, args.workers + 1):
        procs.append(subprocess.Popen([sys.executable, "-m", "worker.node", "--name", f"w{i}",
                                       "--processes", str(args.processes), *extra], cwd=config.ROOT))
    print(f"\ncluster running: dashboard http://127.0.0.1:{config.DASH_PORT}  (Ctrl+C to stop)\n")
    try:
        while all(p.poll() is None for p in procs[:1]):
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait(timeout=10)

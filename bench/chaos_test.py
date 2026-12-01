import sys
sys.path.insert(0, __import__("os").path.dirname(__import__("os").path.dirname(__import__("os").path.abspath(__file__))))
sys.path.insert(0, __import__("os").path.join(__import__("os").path.dirname(__import__("os").path.dirname(__import__("os").path.abspath(__file__))), "scripts"))

import argparse
import json
import os
import signal
import threading
import time
import urllib.request

from _cluster import LocalCluster
from common import config
from jobs import get_job
from jobs.base import run_serial


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=("crash", "freeze"), default="crash")
    parser.add_argument("--file", default="reviews.jsonl")
    args = parser.parse_args()
    if args.scenario == "freeze" and not hasattr(signal, "SIGSTOP"):
        print("the freeze scenario needs POSIX signals (Linux/macOS); use --scenario crash on Windows")
        return 2

    path = os.path.join(config.DATA_DIR, args.file)
    job = get_job("wordcount")
    params = job.clean_params({"max_stars": 2})
    reference = run_serial(job, path, params)[0]

    env = {"SWARM_HEARTBEAT_INTERVAL": "0.5", "SWARM_HEARTBEAT_MISSED": "3", "SWARM_CHUNK_KB": "256"}
    die_after = {"w3": 3} if args.scenario == "crash" else {}
    with LocalCluster(3, processes=1, env=env, die_after=die_after) as cluster, cluster.client() as client:
        job_id = client.submit("wordcount", args.file, {"max_stars": 2})
        print(f"submitted {job_id} to 3 workers; scenario = {args.scenario}")
        if args.scenario == "freeze":
            def freeze_when_busy():
                """Freeze w3 (SIGSTOP) as soon as it is holding a task."""
                while True:
                    state = json.load(urllib.request.urlopen(f"http://127.0.0.1:{cluster.dash}/api/state"))
                    if any(w["name"] == "w3" and w["current_task"] for w in state["workers"]):
                        print("-> freezing worker w3 (SIGSTOP) while it holds a task")
                        os.kill(cluster.workers["w3"].pid, signal.SIGSTOP)
                        return
                    time.sleep(0.01)
            threading.Thread(target=freeze_when_busy, daemon=True).start()
        reply = client.wait(job_id, poll=0.1, timeout=120)
        if args.scenario == "freeze":
            os.kill(cluster.workers["w3"].pid, signal.SIGCONT)
        events = json.load(urllib.request.urlopen(f"http://127.0.0.1:{cluster.dash}/api/events?since=0"))

    print("\nrelevant events:")
    for e in events:
        if e["kind"] in ("worker_joined", "worker_lost", "task_retried", "job_done", "job_failed"):
            print(f"  [{e['level']:<7}] {e['message']}")
    summary = reply["summary"]
    ok = summary["state"] == "done" and json.dumps(reply["result"], sort_keys=True) == json.dumps(reference, sort_keys=True)
    print(f"\nstate={summary['state']} retries={summary['retries']} identical to serial result: {ok}")
    print("CHAOS TEST PASSED" if ok and summary["retries"] > 0 else "CHAOS TEST FAILED")
    return 0 if ok and summary["retries"] > 0 else 1


if __name__ == "__main__":
    sys.exit(main())

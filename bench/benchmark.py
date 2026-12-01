import sys
sys.path.insert(0, __import__("os").path.dirname(__import__("os").path.dirname(__import__("os").path.abspath(__file__))))
sys.path.insert(0, __import__("os").path.join(__import__("os").path.dirname(__import__("os").path.dirname(__import__("os").path.abspath(__file__))), "scripts"))

import argparse
import csv
import json
import multiprocessing
import os
import time
from concurrent.futures import ThreadPoolExecutor

from _cluster import LocalCluster
from common import config
from jobs import get_job
from jobs.base import map_text, merge_dicts, read_chunk, run_serial, split_file

RESULTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
R = config.NUM_PARTITIONS


def _map_range(args):
    """One map task on a byte range (top-level so a process pool can pickle it)."""
    name, path, offset, length, params = args
    return map_text(get_job(name), read_chunk(path, offset, length), params, R)


def _combine(job, params, outputs):
    merged = merge_dicts(job, (d for parts, _ in outputs for d in parts.values()))
    return job.finalize(merged, params)


def bench_serial(job_name, path, params):
    return run_serial(get_job(job_name), path, params)[0]


def bench_threads(job_name, path, params, n):
    ranges = split_file(path, config.CHUNK_BYTES)
    with ThreadPoolExecutor(n) as pool:
        outs = list(pool.map(_map_range, [(job_name, path, o, l, params) for o, l in ranges]))
    return _combine(get_job(job_name), params, outs)


def bench_processes(job_name, path, params, n):
    ranges = split_file(path, config.CHUNK_BYTES)
    with multiprocessing.Pool(n) as pool:
        outs = pool.map(_map_range, [(job_name, path, o, l, params) for o, l in ranges])
    return _combine(get_job(job_name), params, outs)


def bench_distributed(job_name, path, params, workers, tls=False):
    with LocalCluster(workers, processes=1, tls=tls) as cluster, cluster.client() as client:
        start = time.perf_counter()
        job_id = client.submit(job_name, os.path.basename(path), params)
        reply = client.wait(job_id, poll=0.05)
        elapsed = time.perf_counter() - start
    if reply["summary"]["state"] != "done":
        raise RuntimeError(reply["summary"]["error"])
    return reply["result"], elapsed


def timed(fn, *args):
    start = time.perf_counter()
    result = fn(*args)
    return result, time.perf_counter() - start


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", default="reviews.jsonl", help="file name inside data/")
    parser.add_argument("--job", default="wordcount")
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--tls", action="store_true")
    args = parser.parse_args()
    path = os.path.join(config.DATA_DIR, args.file)
    job = get_job(args.job)
    params = job.clean_params({})
    top = max(args.workers)
    print(f"job={args.job} file={args.file} ({os.path.getsize(path) / 1e6:.1f} MB) cores={os.cpu_count()}\n")

    reference, t_serial = timed(bench_serial, args.job, path, params)
    rows = [("serial", 1, t_serial, True)]
    same = lambda r: json.dumps(r, sort_keys=True) == json.dumps(reference, sort_keys=True)
    res, t = timed(bench_threads, args.job, path, params, top)
    rows.append((f"threads x{top}", top, t, same(res)))
    res, t = timed(bench_processes, args.job, path, params, top)
    rows.append((f"processes x{top}", top, t, same(res)))
    for w in args.workers:
        res, t = bench_distributed(args.job, path, params, w, args.tls)
        rows.append((f"distributed {w} worker(s)", w, t, same(res)))

    print(f"{'mode':<26}{'seconds':>10}{'speed-up':>10}  same result")
    for mode, _, secs, ok in rows:
        print(f"{mode:<26}{secs:>10.2f}{t_serial / secs:>10.2f}  {'yes' if ok else 'NO !!'}")
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "benchmark.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["mode", "units", "seconds", "speedup", "same_result"])
        w.writerows((m, u, round(s, 3), round(t_serial / s, 3), ok) for m, u, s, ok in rows)
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, ax = plt.subplots(figsize=(8, 4))
        ax.barh([r[0] for r in rows][::-1], [t_serial / r[2] for r in rows][::-1], color="#0f6e8c")
        ax.axvline(1, color="grey", lw=1, ls="--")
        ax.set_xlabel("speed-up vs serial (higher is better)")
        ax.set_title(f"{args.job} on {os.path.getsize(path) / 1e6:.0f} MB, {os.cpu_count()} cores")
        fig.tight_layout()
        fig.savefig(os.path.join(RESULTS, "benchmark.png"), dpi=140)
        print(f"\nchart saved to {os.path.join(RESULTS, 'benchmark.png')}")
    except ImportError:
        print("\n(install matplotlib to get the chart)")


if __name__ == "__main__":
    main()

# SwarmReduce

**A secure, fault-tolerant, distributed MapReduce engine written from scratch in pure Python.**

A coordinator splits a large file into tasks, independent workers run the *map* step on a process pool, results are *shuffled* by key and *reduced*, and a live web dashboard shows everything that happens. Built with the standard library only: no Spark, no Kafka, no framework doing the concurrency for you.

![Python](https://img.shields.io/badge/python-3.10%2B-blue) ![dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen) ![tests](https://img.shields.io/badge/tests-32%20passing-brightgreen)

<p align="center">
  <img src="docs/dashboard.png" alt="SwarmReduce dashboard" width="800">
</p>

> Built as a university project for the course *Systèmes parallèles et distribués* (ISAMM). The goal: understand what tools like Spark do internally by rebuilding the core ideas with threads, processes and sockets.

---

## Table of contents

- [Features](#features)
- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [Usage](#usage)
- [Jobs](#jobs)
- [Fault tolerance](#fault-tolerance)
- [Security](#security)
- [Dashboard](#dashboard)
- [Benchmarks](#benchmarks)
- [Tests](#tests)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Concurrency concepts used](#concurrency-concepts-used)
- [Limitations](#limitations)
- [Author](#author)

---

## Features

- **Distributed MapReduce**: split → map → shuffle → reduce, on one machine or several.
- **Two levels of parallelism**: many workers (cluster level) and a `multiprocessing.Pool` inside each worker (core level).
- **Fault tolerant**: worker crashes and hangs are detected (TCP drop or missed UDP heartbeats), tasks are retried, late results are ignored.
- **Secure by design**: TLS, mutual HMAC authentication, roles, no `pickle` on the network, input validation, rate limiting and IP bans, audit log.
- **Live dashboard**: throughput chart, workers, job progress, security counters, and toast notifications.
- **Pure standard library**: Python 3.10+, nothing to install to run the core.
- **Tested**: 32 automatic tests, a chaos test that kills workers mid-job, and a reproducible benchmark.

---

## How it works

```mermaid
flowchart LR
    C[Client CLI] -- "TCP (+TLS)" --> K
    B[Browser] -- "HTTP :8080" --> K
    subgraph K[Coordinator]
      direction TB
      V[veilleur thread: accept] --> E[one thread per connection]
      S[Scheduler: Lock, Condition, Semaphore]
      M[Monitor thread: failure detection]
      U[UDP thread: heartbeats]
    end
    K -- "TCP: tasks / results" --> W1[Worker 1 + process pool]
    K -- "TCP: tasks / results" --> W2[Worker 2 + process pool]
    K -- "TCP: tasks / results" --> WN[Worker N + process pool]
    W1 -. "UDP heartbeat" .-> K
    W2 -. "UDP heartbeat" .-> K
    WN -. "UDP heartbeat" .-> K
```

Everyone connects **to the coordinator** (star topology). The client never talks to workers, and workers never talk to each other.

### The MapReduce flow

1. **Submit**: the client sends `(job name, file name, parameters)`. Only whitelisted jobs exist, so no code travels over the network.
2. **Split**: the coordinator cuts the file into byte ranges that end on line boundaries.
3. **Map**: idle workers *pull* a task (`get_task`), receive one chunk, split it across their process pool, and return `{partition: {key: value}}` where `partition = crc32(key) % R`.
4. **Shuffle barrier**: when the last map result arrives (a `Condition`), the coordinator creates one reduce task per partition.
5. **Reduce**: workers merge the partial dictionaries; the coordinator merges the disjoint partitions, applies `finalize` (top-N, averages...) and writes `results/<job>.json`.

### Why TCP *and* UDP?

| Traffic | Protocol | Reason |
|---|---|---|
| Tasks, results, client commands | **TCP** (port 9000) | Must arrive complete and in order |
| Heartbeats | **UDP** (port 9001) | Sent every 2 s; losing one is harmless, and it detects a worker that is frozen while its TCP connection is still open |
| Dashboard | HTTP (port 8080) | Read-only |

### Worker vs processes

A **worker** is one registered identity (one TCP connection, one heartbeat stream). A worker can own several **processes** that only do computation:

```
python -m worker.node --name w1 --processes 2

OS process "w1"
   ├─ main thread       : TCP loop (get_task / result)
   ├─ heartbeat thread  : UDP "I'm alive" every 2 s
   └─ multiprocessing.Pool(2): 2 processes computing the map in parallel
```

---

## Quick start

```bash
git clone https://github.com/MontassarSN/SwarmReduce.git
cd SwarmReduce

# optional: chart in the benchmark and CPU load on the dashboard
pip install matplotlib psutil

# create test data (fake Play Store reviews) -> data/reviews.jsonl
python scripts/generate_sample.py --n 200000

# start a coordinator + 3 workers with one command
python scripts/run_cluster.py --workers 3 --processes 2
```

Open **http://127.0.0.1:8080**, then in a second terminal:

```bash
python -m client.cli submit --job wordcount --file reviews.jsonl --param max_stars=2 --param top_n=10 --wait
```

Stop the cluster with `Ctrl+C`. On Windows use `python`; on Linux/macOS use `python3` if needed.

---

## Usage

> Run every command from the repository root.

### Start the components separately (good for demos)

```bash
python -m coordinator.server                          # terminal 1: coordinator + dashboard
python -m worker.node --name w1 --processes 2         # terminal 2: worker 1
python -m worker.node --name w2 --processes 2         # terminal 3: worker 2
python -m client.cli jobs                             # terminal 4: client
```

Start the coordinator **first**, then the workers, then the client.

### Client commands

```bash
python -m client.cli jobs                                              # list available jobs
python -m client.cli submit --job wordcount --file reviews.jsonl --wait
python -m client.cli submit --job game_stats --file reviews.jsonl --wait
python -m client.cli submit --job volume --file reviews.jsonl --param granularity=hour --wait
python -m client.cli status j1                                         # progress of a job
python -m client.cli result j1                                         # final result
python -m client.cli --role admin stats                                # workers and counters
```

`--file` is a **file name inside `data/`**, not a path (a security rule).

### Several machines

```bash
# every machine: the same secret
export SWARM_SECRET="a-long-random-secret"        # PowerShell: $env:SWARM_SECRET="..."

# machine 1
python -m coordinator.server --host 0.0.0.0

# machine 2..N
python -m worker.node --host <coordinator-ip> --name w2 --processes 4
```

With TLS, copy `certs/server.crt` to every machine and add `--tls` to every command.

### Real data

```bash
pip install google-play-scraper
python scripts/collect_reviews.py --per-game 20000    # one thread per game -> data/reviews.jsonl
```

---

## Jobs

| Job | What it computes | Parameters |
|---|---|---|
| `wordcount` | Most frequent words in review texts | `min_stars`, `max_stars`, `top_n` (use `max_stars=2` for complaint words) |
| `game_stats` | Reviews, average stars and % negative per game | `top_n` |
| `volume` | Number of reviews per day or hour | `granularity=day\|hour` |

Input format: **JSON Lines**, one review per line:

```json
{"game_name": "Brawl Stars", "stars": 2, "content": "too many ads", "date": "2026-03-05T14:22:10"}
```

To add a job, subclass `MapReduceJob` in `jobs/` (about 15 lines: `map_record`, optionally `combine` and `finalize`) and register it in `jobs/__init__.py`.

---

## Fault tolerance

| Failure | Detection | Reaction |
|---|---|---|
| Worker process dies | its TCP connection drops | its running tasks go back to the **front** of the queue |
| Worker freezes (TCP still open) | 3 missed UDP heartbeats | worker is *fenced* (connection cut), tasks re-queued |
| Task runs too long | per-task deadline | re-queued |
| Worker returns invalid output | output validation | re-queued |
| Late or duplicate result | attempt number + state check | ignored (idempotent) |
| Task fails 3 times | `SWARM_MAX_ATTEMPTS` | the job is marked *failed* with the reason |

Prove it yourself:

```bash
python bench/chaos_test.py --scenario crash     # a worker dies after 3 tasks
python bench/chaos_test.py --scenario freeze    # a worker hangs (Linux/macOS only)
```

Both scenarios verify that the final result is **identical to the serial computation**.

---

## Security

1. **TLS 1.2+** with a self-signed certificate (`python scripts/gen_certs.py`, then `--tls`).
2. **Mutual HMAC-SHA256 challenge-response**: the secret never travels. The server sends a fresh nonce, the peer answers `HMAC(secret, nonce|role|name)`, and the server proves itself the same way (no impersonation, no replay).
3. **Roles** (`worker`, `client`, `admin`) with a permission table: a client cannot send worker messages.
4. **No `pickle` on the network**: unpickling untrusted bytes allows remote code execution. Messages are length-prefixed JSON with a schema check, a 16 MB cap, and a 4 KB cap before authentication.
5. **Input hardening**: whitelisted jobs, validated parameters, file names confined to `data/` (no `../`).
6. **Rate limiting**: 5 bad logins in 60 s bans the IP for 60 s; connection caps (total and per IP).
7. **Signed heartbeats**: forged UDP packets are dropped and counted.
8. **Audit log** in `logs/audit.log`: connections, submissions, failures, bans.

```bash
python scripts/security_demo.py      # 30-second live demonstration of all of the above
```

---

## Dashboard

`http://127.0.0.1:8080` (read-only):

- throughput chart (tasks finished per second)
- workers: alive or dead, current task, CPU, heartbeat age
- jobs with map and reduce progress bars (click a job to see its result)
- security counters and banned IPs
- event feed with toast notifications (worker lost, task retried, auth failure, IP banned, job done)

Options: `--dash-token abc` requires `?token=abc`; `--webhook <url>` posts important events to a Discord or Slack style webhook.

---

## Benchmarks

```bash
python scripts/generate_sample.py --n 2000000     # about 330 MB for a meaningful run
python bench/benchmark.py --file reviews.jsonl --job wordcount --workers 1 2 4
```

The benchmark compares serial, threads, processes and the distributed engine, and **checks that every mode returns the same result as the serial run**.

Example run: word count on 200,000 reviews (33 MB), one Windows PC with 20 logical cores. Each distributed worker uses 1 process, so "N workers" means N cores.

| Mode | Time | Speed-up |
|---|---|---|
| Serial | 0.72 s | 1.00× |
| Threads ×4 | 0.70 s | 1.03× |
| Processes ×4 (local `multiprocessing`, no network) | 0.40 s | 1.82× |
| Distributed, 1 worker | 1.02 s | 0.71× |
| Distributed, 2 workers | 0.56 s | 1.28× |
| Distributed, 4 workers | 0.36 s | 1.98× |

How to read it:

- **Threads ≈ serial**: the GIL lets one thread run Python code at a time, so threads do not speed up CPU-bound work.
- **Processes scale**: each process has its own interpreter and GIL.
- **Distributed with 1 worker is slower than serial**: it pays for the network, JSON and scheduling with no parallelism in return.
- **Distributed with 4 workers is not 4× faster**: Amdahl's law (splitting, transfer and final merge are serial), a small file, and the coordinator as a bottleneck. A bigger file gives a better ratio.
- All workers ran on **one machine**, so this measures the architecture's overhead and scaling, not a multi-machine cluster.

Results are saved to `bench/results/benchmark.csv` (and a chart if `matplotlib` is installed).

---

## Tests

```bash
python -m unittest discover -s tests -t . -v
```

32 tests, about 4 seconds:

| File | Covers |
|---|---|
| `test_protocol.py` | framing, oversized and garbage frames, schemas, role permissions |
| `test_security.py` | HMAC, IP ban, connection limits, path traversal |
| `test_jobs.py` | distributed result equals serial result for every job and chunk size |
| `test_scheduler.py` | retries, late results, timeouts, job failure, 8 threads never get the same task, job Semaphore |
| `test_integration.py` | real coordinator and workers over real sockets, auth refusals, forged heartbeats |

Small demos of classic concurrency problems:

```bash
python demos/race_condition.py     # lost updates without a Lock (e.g. 20,000 instead of 40,000)
python demos/deadlock_demo.py      # opposite lock order vs one global order
python demos/barrier_phases.py     # map then reduce with threading.Barrier
```

---

## Configuration

Everything can be overridden with environment variables (see `common/config.py`).

| Variable | Default | Meaning |
|---|---|---|
| `SWARM_SECRET` | `swarm-demo-secret` | Shared secret (**change it** outside demos) |
| `SWARM_HOST` | `127.0.0.1` | Address to bind or connect to |
| `SWARM_TCP_PORT` / `SWARM_UDP_PORT` / `SWARM_DASH_PORT` | 9000 / 9001 / 8080 | Ports |
| `SWARM_CHUNK_KB` | 2048 | Size of one map task |
| `SWARM_PARTITIONS` | 4 | Number of reduce partitions |
| `SWARM_HEARTBEAT_INTERVAL` | 2.0 | Seconds between heartbeats |
| `SWARM_HEARTBEAT_MISSED` | 3 | Missed heartbeats before a worker is declared dead |
| `SWARM_TASK_TIMEOUT` | 60 | Seconds before a task is re-queued |
| `SWARM_MAX_ATTEMPTS` | 3 | Attempts per task before the job fails |
| `SWARM_BAN_SECONDS` | 60 | Length of an IP ban |

---

## Project structure

```
common/       config, protocol (framing, schemas, permissions), security, net (client handshake)
coordinator/  server (threads + sockets), scheduler (locks, conditions), registry, events, dashboard
worker/       node (TCP loop + heartbeat thread), executor (process pool)
jobs/         base (MapReduce framework), wordcount, game_stats, volume
client/       api (library), cli
dashboard/    index.html (no external dependency)
scripts/      generate_sample, collect_reviews, gen_certs, run_cluster, security_demo
bench/        benchmark, chaos_test
demos/        race_condition, deadlock_demo, barrier_phases
tests/        unittest suite
data/         input files (the coordinator reads only from here)
```

Reading order for the code: `jobs/base.py` → `coordinator/scheduler.py` → `coordinator/server.py` → `worker/node.py` → `worker/executor.py` → `common/protocol.py`.

---

## Concurrency concepts used

| Concept | Where |
|---|---|
| `threading.Thread`, daemon threads, `Event` | `coordinator/server.py` (veilleur, one thread per connection, monitor), `worker/node.py` (heartbeat) |
| `Lock` / `RLock` | `scheduler.py` task table, `registry.py`, `events.py` |
| `Condition` | `scheduler.py`: workers wait for tasks; a job waits for the map phase to finish (barrier) |
| `Semaphore` | `scheduler.py` (max concurrent jobs), `security.py` (max connections) |
| `ThreadPoolExecutor` | `scripts/collect_reviews.py` |
| `multiprocessing.Pool` | `worker/executor.py` |
| `Queue` (producer/consumer) | `coordinator/events.py` |
| TCP sockets (`bind`, `listen`, `accept`, `connect`, `send`/`recv` loops) | `coordinator/server.py`, `common/net.py`, `common/protocol.py` |
| UDP sockets (`sendto`, `recvfrom`) | heartbeats: `worker/node.py` → `coordinator/server.py` |

**Threads vs processes in this project:** the coordinator uses threads because it mostly waits on sockets and disk (I/O-bound, the GIL is released while waiting). Workers use processes because the map step is CPU-bound pure Python, where only separate processes use several cores.

---

## Limitations

- The **coordinator is a single point of failure** and keeps state in memory: if it crashes, running jobs are lost (finished results stay in `results/`). Workers reconnect automatically when it returns.
- Chunks travel **through the coordinator** (no shared file system), so it can become the bottleneck with many workers on very large data.
- Benchmarks were run on **one machine**; multi-machine use is supported by the code but not measured here.
- Self-signed certificate and one shared secret per role: fine for a lab, a real deployment would use a CA and per-worker credentials.
- Jobs come from a fixed Python whitelist. This is a deliberate security choice (no remote code execution).

### Ideas for future work

- Persist the task table and add a standby coordinator.
- Workers read chunks directly from shared storage.
- Streaming mode (for example fed by Kafka) with micro-batches.
- Per-worker credentials and certificate authority.

---

## Author

**Montassar Snene**: built for the *Systèmes parallèles et distribués* course (ISAMM), taught by Dr. Ebdelli.

The review data format comes from an earlier Kafka + PySpark sentiment-analysis project by the same author. That project is a different system and no code from it is used here.

## License

Add a `LICENSE` file before publishing (MIT is a common choice for a student project).
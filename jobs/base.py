"""MapReduce helpers shared by the coordinator, the workers and the tests.

A job is a registered class (whitelist): the network only carries the job NAME
and plain parameters, never code.
"""
import json
import os


class MapReduceJob:
    name = ""
    description = ""
    PARAM_SPEC = {}

    def clean_params(self, params):
        for key in params:
            if key not in self.PARAM_SPEC:
                raise ValueError("unknown parameter %r for job %r" % (key, self.name))
        clean = {}
        for key, rule in self.PARAM_SPEC.items():
            value = params.get(key, rule["default"])
            if rule["type"] is int:
                if isinstance(value, bool) or not isinstance(value, int):
                    raise ValueError("parameter %r must be an integer" % key)
                if not rule["min"] <= value <= rule["max"]:
                    raise ValueError("parameter %r must be in [%s, %s]" % (
                        key, rule["min"], rule["max"]))
            elif value not in rule["choices"]:
                raise ValueError("parameter %r must be one of %s" % (key, rule["choices"]))
            clean[key] = value
        return clean

    def parse(self, line):
        line = line.strip()
        if not line:
            return None
        try:
            record = json.loads(line)
        except ValueError:
            return None
        return record if isinstance(record, dict) else None

    def map_record(self, record, params):
        raise NotImplementedError

    def combine(self, a, b):
        return a + b

    def finalize(self, merged, params):
        return merged


def stable_partition(key, num_partitions):
    """Same key always goes to the same reduce bucket.

    Python's built-in hash() is randomized per process, so we cannot use it
    for the shuffle. A simple polynomial hash is stable on every machine.
    """
    n = 0
    for ch in key:
        n = (n * 31 + ord(ch)) % 2147483647
    return n % num_partitions


def accumulate(job, lines, params):
    acc = {}
    records = 0
    for line in lines:
        record = job.parse(line)
        if record is None:
            continue
        records += 1
        for key, value in job.map_record(record, params):
            acc[key] = job.combine(acc[key], value) if key in acc else value
    return acc, records


def map_text(job, text, params, num_partitions):
    acc, records = accumulate(job, text.splitlines(), params)
    partitions = {}
    for p in range(num_partitions):
        partitions[p] = {}
    for key, value in acc.items():
        partitions[stable_partition(key, num_partitions)][key] = value
    return partitions, records


def merge_dicts(job, dicts):
    merged = {}
    for d in dicts:
        for key, value in d.items():
            merged[key] = job.combine(merged[key], value) if key in merged else value
    return merged


def merge_partitions(job, results, num_partitions):
    out = {}
    for p in range(num_partitions):
        out[p] = {}
    for partitions in results:
        for pid, d in partitions.items():
            out[int(pid)] = merge_dicts(job, [out[int(pid)], d])
    return out


def split_file(path, chunk_bytes):
    """Split into (offset, length) ranges that always end on a line boundary."""
    size = os.path.getsize(path)
    ranges = []
    start = 0
    with open(path, "rb") as f:
        while start < size:
            end = min(start + chunk_bytes, size)
            if end < size:
                f.seek(end)
                f.readline()
                end = f.tell()
            ranges.append((start, end - start))
            start = end
    return ranges


def read_chunk(path, offset, length):
    with open(path, "rb") as f:
        f.seek(offset)
        return f.read(length).decode("utf-8", errors="replace")


def run_serial(job, path, params):
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        merged, records = accumulate(job, f, params)
    return job.finalize(merged, params), records

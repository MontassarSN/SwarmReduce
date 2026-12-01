import multiprocessing

from jobs import get_job
from jobs.base import map_text, merge_dicts, merge_partitions

MIN_PARALLEL_CHARS = 100_000


def _map_part(args):
    # Top-level function so multiprocessing.Pool can pickle it.
    name, text, params, num_partitions = args
    return map_text(get_job(name), text, params, num_partitions)


class ParallelExecutor:
    def __init__(self, processes=1):
        self.processes = processes
        self.pool = multiprocessing.Pool(processes) if processes > 1 else None

    def run(self, task):
        if task["phase"] == "map":
            return self.run_map(task)
        return self.run_reduce(task)

    def run_map(self, task):
        job = get_job(task["job"])
        params = task["params"]
        num_partitions = task["partitions"]
        text = task["text"]
        if self.pool is None or len(text) < MIN_PARALLEL_CHARS:
            partitions, records = map_text(job, text, params, num_partitions)
        else:
            lines = text.splitlines()
            parts = max(self.processes * 2, 2)
            step = (len(lines) + parts - 1) // parts
            slices = ["\n".join(lines[i:i + step]) for i in range(0, len(lines), step)]
            results = self.pool.map(_map_part,
                                    [(task["job"], s, params, num_partitions) for s in slices])
            partitions = merge_partitions(job, (r[0] for r in results), num_partitions)
            records = sum(r[1] for r in results)
        out = {}
        for p, d in partitions.items():
            if d:
                out[str(p)] = d
        return {"partitions": out, "records": records}

    def run_reduce(self, task):
        return {"merged": merge_dicts(get_job(task["job"]), task["partials"])}

    def close(self):
        if self.pool is not None:
            self.pool.close()
            self.pool.join()

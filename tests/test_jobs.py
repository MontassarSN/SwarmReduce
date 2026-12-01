import unittest

from jobs import JOBS, get_job
from jobs.base import (accumulate, map_text, merge_dicts, read_chunk, run_serial, split_file,
                       stable_partition)
from tests.helpers import make_reviews, tmpdir


def distributed(job, path, params, chunk_bytes, partitions=4):
    """Pure-python simulation of map -> shuffle -> reduce, without any network."""
    outs = [map_text(job, read_chunk(path, o, l), params, partitions)[0] for o, l in split_file(path, chunk_bytes)]
    reduced = [merge_dicts(job, (o[p] for o in outs)) for p in range(partitions)]
    merged = {}
    for part in reduced:
        merged.update(part)
    return job.finalize(merged, params)


class JobTests(unittest.TestCase):
    def test_distributed_equals_serial_for_every_job(self):
        with tmpdir() as d:
            path = make_reviews(d, 4000)
            for name, job in JOBS.items():
                params = job.clean_params({})
                expected = run_serial(job, path, params)[0]
                for chunk in (1_000, 20_000, 10_000_000):                         # many / few / one chunk
                    self.assertEqual(distributed(job, path, params, chunk), expected, f"{name} chunk={chunk}")

    def test_split_file_covers_file_exactly_on_line_boundaries(self):
        with tmpdir() as d:
            path = make_reviews(d, 500)
            ranges = split_file(path, 3000)
            with open(path, "rb") as f:
                data = f.read()
            self.assertEqual(sum(l for _, l in ranges), len(data))
            for (o, l), (o2, _) in zip(ranges, ranges[1:]):
                self.assertEqual(o + l, o2)
                self.assertEqual(data[o + l - 1:o + l], b"\n")

    def test_partition_is_stable_and_in_range(self):
        self.assertEqual(stable_partition("hello", 4), stable_partition("hello", 4))
        self.assertTrue(all(0 <= stable_partition(str(i), 7) < 7 for i in range(1000)))

    def test_param_validation(self):
        wc = get_job("wordcount")
        self.assertEqual(wc.clean_params({"top_n": 5})["top_n"], 5)
        for bad in ({"top_n": 0}, {"top_n": "5"}, {"nope": 1}, {"max_stars": 9}, {"top_n": True}):
            with self.assertRaises(ValueError):
                wc.clean_params(bad)
        with self.assertRaises(ValueError):
            get_job("volume").clean_params({"granularity": "year"})
        with self.assertRaises(ValueError):
            get_job("rm -rf")

    def test_corrupt_lines_are_skipped(self):
        job = get_job("wordcount")
        acc, records = accumulate(job, ['{"stars": 5, "content": "great fun"}', "{broken", "", "[1]"], job.clean_params({}))
        self.assertEqual(records, 1)
        self.assertEqual(acc, {"great": 1, "fun": 1})


if __name__ == "__main__":
    unittest.main()

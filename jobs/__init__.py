"""Whitelist of jobs a client may request (never arbitrary code)."""
from jobs.game_stats import GameStats
from jobs.volume import VolumeByPeriod
from jobs.wordcount import WordCount

JOBS = {}
for job in (WordCount(), GameStats(), VolumeByPeriod()):
    JOBS[job.name] = job


def get_job(name):
    if name not in JOBS:
        raise ValueError("unknown job %r; available: %s" % (name, sorted(JOBS)))
    return JOBS[name]

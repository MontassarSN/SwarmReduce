"""Word frequency in review texts (optionally restricted by star rating)."""
import re

from jobs.base import MapReduceJob

# re: split review text into words (not a networking API).
_WORD = re.compile(r"[a-z']{3,}")
_STOP = set("""the and for you this that with have are was but not its it's they them his her
 she him our out all can will just get has had from when what your there their been were than then
 would could should about into over more some very too one any also only really""".split())


class WordCount(MapReduceJob):
    name = "wordcount"
    description = "Most frequent words in review texts (use max_stars=2 for complaint words)."
    PARAM_SPEC = {
        "min_stars": {"type": int, "default": 1, "min": 1, "max": 5},
        "max_stars": {"type": int, "default": 5, "min": 1, "max": 5},
        "top_n": {"type": int, "default": 20, "min": 1, "max": 1000},
    }

    def map_record(self, record, params):
        stars = record.get("stars")
        if not isinstance(stars, int) or not params["min_stars"] <= stars <= params["max_stars"]:
            return
        for word in _WORD.findall(str(record.get("content", "")).lower()):
            if word not in _STOP:
                yield word, 1

    def finalize(self, merged, params):
        ranked = sorted(merged.items(), key=lambda kv: (-kv[1], kv[0]))
        return {
            "top": [[w, c] for w, c in ranked[: params["top_n"]]],
            "distinct_words": len(merged),
            "total_words": sum(merged.values()),
        }

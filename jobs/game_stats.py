"""Per-game statistics: reviews, average stars, share of negative reviews."""
from jobs.base import MapReduceJob


class GameStats(MapReduceJob):
    name = "game_stats"
    description = "Reviews count, average stars and % of negative (<=2 stars) reviews per game."
    PARAM_SPEC = {"top_n": {"type": int, "default": 50, "min": 1, "max": 1000}}

    def map_record(self, record, params):
        game, stars = record.get("game_name"), record.get("stars")
        if isinstance(game, str) and isinstance(stars, int) and 1 <= stars <= 5:
            yield game, [1, stars, 1 if stars <= 2 else 0]

    def combine(self, a, b):
        return [a[0] + b[0], a[1] + b[1], a[2] + b[2]]

    def finalize(self, merged, params):
        rows = []
        for g, (n, s, neg) in merged.items():
            rows.append({"game": g, "reviews": n, "avg_stars": round(s / n, 3),
                         "pct_negative": round(100 * neg / n, 2)})
        rows.sort(key=lambda r: (-r["reviews"], r["game"]))
        return {"games": rows[: params["top_n"]]}

"""Review volume per day or per hour."""
from jobs.base import MapReduceJob


class VolumeByPeriod(MapReduceJob):
    name = "volume"
    description = "Number of reviews per day or per hour (granularity=day|hour)."
    PARAM_SPEC = {"granularity": {"type": str, "default": "day", "choices": ("day", "hour")}}

    def map_record(self, record, params):
        date = record.get("date")
        if isinstance(date, str) and len(date) >= 13:
            key = date[:10] if params["granularity"] == "day" else date[:13]
            yield key, 1

    def finalize(self, merged, params):
        series = sorted(merged.items())[:2000]
        peak = max(merged.items(), key=lambda kv: (kv[1], kv[0]))[0] if merged else None
        return {"series": [[k, v] for k, v in series], "peak": peak, "total": sum(merged.values())}

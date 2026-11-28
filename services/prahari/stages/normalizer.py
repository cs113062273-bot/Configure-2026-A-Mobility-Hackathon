"""normalizer: validate, deduplicate, enforce event-time order, derive convenience fields.

Derived fields (generic, consumed by built-in Condense utilities downstream):
  telemetry: fuel_delta_5m (raw sensor change over the last 5 min, for threshold rules), dt_s
  bms:       module_temp_max, cell_mv_spread
Rejected records go to the DLQ with a field-level reason; records older than the vehicle's
watermark (latest event time - 30 s) are rejected as late.
"""
from __future__ import annotations

from collections import OrderedDict, deque
import math

from ..bus import Record
from ..runtime import Out, Stage

LATE_MS = 30_000
SCHEMAS = {"telemetry.v1", "bms.v1", "event.v1"}


class LRU(OrderedDict):
    def __init__(self, cap: int) -> None:
        super().__init__()
        self.cap = cap

    def seen(self, key) -> bool:
        if key in self:
            self.move_to_end(key)
            return True
        self[key] = True
        if len(self) > self.cap:
            self.popitem(last=False)
        return False


def _validate(v: dict) -> str | None:
    if not isinstance(v, dict):
        return "expected JSON object"
    def number(x):
        try:
            return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)
        except OverflowError:
            return False
    s = v.get("schema")
    if s not in SCHEMAS:
        return f"unknown schema {s!r}"
    if not isinstance(v.get("vehicle_id"), str) or not v["vehicle_id"]:
        return "vehicle_id missing"
    if not isinstance(v.get("ts"), int) or isinstance(v.get("ts"), bool):
        return "ts must be integer epoch ms"
    if s == "telemetry.v1":
        if not (number(v.get("lat")) and number(v.get("lon")) and -90 <= v["lat"] <= 90 and -180 <= v["lon"] <= 180):
            return "lat/lon out of range"
        if not (number(v.get("speed_kmh")) and 0 <= v["speed_kmh"] <= 160):
            return "speed_kmh out of range"
        if "fuel_l" in v and not (number(v["fuel_l"]) and 0 <= v["fuel_l"] <= 1500):
            return "fuel_l out of range"
    if s == "bms.v1":
        if any(not isinstance(v.get(k), list) or len(v[k]) != 16 or not all(number(x) for x in v[k]) for k in ("module_temp_c", "cell_group_mv")):
            return "bms arrays must have 16 values"
        if not (number(v.get("soc")) and 0 <= v["soc"] <= 1):
            return "soc out of range"
    if s == "event.v1" and not v.get("kind"):
        return "event kind missing"
    return None


class Normalizer(Stage):
    name = "normalizer"
    inputs = ["raw.telemetry", "raw.bms", "raw.events"]

    async def setup(self) -> None:
        self.dedup = LRU(60000)
        self.watermark: dict[str, int] = {}
        self.fuel_hist: dict[str, deque] = {}
        self.last_ts: dict[str, int] = {}
        self.rejected = 0
        self.late = 0
        self.dups = 0

    def _dlq(self, rec: Record, reason: str) -> Out:
        self.rejected += 1
        return ("dlq", rec.key, {"schema": "dlq.v1", "ts": rec.ts, "origin": self.name, "topic": rec.topic, "offset": rec.offset,
                                 "reason": reason, "vehicle_id": rec.value.get("vehicle_id") if isinstance(rec.value, dict) else None})

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        err = _validate(v)
        if err:
            return [self._dlq(rec, err)]
        vid, s, ts = v["vehicle_id"], v["schema"], v["ts"]
        key = (vid, s, v.get("seq", ts), v.get("kind"))
        if self.dedup.seen(key):
            self.dups += 1
            return None
        wm = self.watermark.get(vid, 0)
        if ts < wm - LATE_MS:
            self.late += 1
            return [self._dlq(rec, f"late by {wm - ts} ms")]
        if s != "event.v1":
            self.watermark[vid] = max(wm, ts)
        if s == "telemetry.v1":
            prev = self.last_ts.get(vid)
            v["dt_s"] = round((ts - prev) / 1000, 2) if prev else None
            self.last_ts[vid] = ts
            if "fuel_l" in v:
                h = self.fuel_hist.setdefault(vid, deque())
                h.append((ts, v["fuel_l"]))
                while h and ts - h[0][0] > 300_000:
                    h.popleft()
                v["fuel_delta_5m"] = round(v["fuel_l"] - max(x[1] for x in h), 1)
        elif s == "bms.v1":
            v["module_temp_max"] = max(v["module_temp_c"])
            v["cell_mv_spread"] = max(v["cell_group_mv"]) - min(v["cell_group_mv"])
        return [("norm.telemetry", vid, v)]

    def extra_metrics(self) -> dict:
        return {"rejected": self.rejected, "late": self.late, "duplicates": self.dups, "vehicles": len(self.watermark)}

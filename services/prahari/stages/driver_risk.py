"""driver-risk: fatigue clock, night driving, harsh-event density vs the driver's own
baseline, zone-aware overspeed, pace variance, and a 0-100 risk score per vehicle.

Harsh events are detected on the device (sub-second accelerometer data) and arrive as
event.v1 records; this stage judges their *density* against each driver's history.
Continuous driving time comes from the device's driver log-in (drive_s). The detector
independently observes qualifying breaks in the motion stream.
"""
from __future__ import annotations

import math
import statistics
from collections import deque

from ..bus import Record
from ..runtime import Out, Stage
from .common import signal

IST_MS = 19800 * 1000
FATIGUE_H = 4.5
SPEED_LIMIT = {"HCV": 80, "EV3W": 45, "ELCV": 60}
ROUGH_LIMIT = 40
REST_MS = 30 * 60_000


class DriverState:
    def __init__(self, vid: str, cls: str) -> None:
        self.vid = vid
        self.cls = cls
        self.harsh: deque = deque()  # ts of harsh events, last 6 h
        self.speeds: deque = deque(maxlen=24)
        self.long_sd: float | None = None
        self.over_since: int | None = None
        self.last_over = 0
        self.fatigue_emitted_h = 0.0
        self.last_night = 0
        self.last_density = 0
        self.last_var = 0
        self.risk = 20.0
        self.km = 0.0
        self.last_ts = 0
        self.rest_since: int | None = None
        self.rest_reported = False
        self.rest_clock_offset = 0.0


class DriverRisk(Stage):
    name = "driver-risk"
    inputs = ["ice.telemetry", "ev.telemetry", "evt.stream"]
    tick_s = 2.0

    async def setup(self) -> None:
        self.v: dict[str, DriverState] = {}

    def st(self, vid: str, cls: str = "HCV") -> DriverState:
        if vid not in self.v:
            self.v[vid] = DriverState(vid, cls)
        return self.v[vid]

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        if topic == "evt.stream":
            if v["kind"].startswith("harsh_"):
                st = self.st(v["vehicle_id"])
                st.harsh.append(v["ts"])
                return self._density(st, v)
            return None
        return self._telemetry(v)

    def _density(self, st: DriverState, e: dict) -> list[Out]:
        ts = e["ts"]
        while st.harsh and ts - st.harsh[0] > 6 * 3600_000:
            st.harsh.popleft()
        last_hour = sum(1 for x in st.harsh if ts - x <= 3600_000)
        span_h = max(1.0, (ts - st.harsh[0]) / 3.6e6) if st.harsh else 1.0
        older = len(st.harsh) - last_hour
        base_rate = max(0.8, older / max(1.0, span_h - 1)) if span_h > 1.5 else 1.5
        ratio = last_hour / base_rate
        st.risk = min(100.0, st.risk + 3.0)
        if last_hour >= 4 and ratio >= 2 and ts - st.last_density > 900_000:
            st.last_density = ts
            return [signal(st.vid, ts, "driver.harsh_density", self.name, value=last_hour, unit="/h", strength=min(1.0, ratio / 4),
                           lat=e.get("lat"), lon=e.get("lon"), label=f"Harsh braking and acceleration {ratio:.1f}× this driver's normal ({last_hour} in the last hour)",
                           ratio=round(ratio, 2))]
        return []

    def _telemetry(self, t: dict) -> list[Out]:
        vid, ts = t["vehicle_id"], t["ts"]
        st = self.st(vid, t.get("cls", "HCV"))
        st.cls = t.get("cls", st.cls)
        if ts <= st.last_ts:
            return []
        dt = (ts - st.last_ts) / 1000 if st.last_ts else 0
        st.last_ts = ts
        speed = t.get("speed_kmh", 0.0)
        st.km += speed * dt / 3600
        outs: list[Out] = []
        moving = speed > 5
        # pace variance
        if moving:
            st.speeds.append(speed)
            if len(st.speeds) >= 12:
                sd = statistics.pstdev(st.speeds)
                st.long_sd = sd if st.long_sd is None else 0.98 * st.long_sd + 0.02 * sd
                if st.long_sd and sd / max(st.long_sd, 1.5) >= 1.8 and ts - st.last_var > 1200_000:
                    st.last_var = ts
                    outs.append(signal(vid, ts, "driver.speed_variance", self.name, value=round(sd, 1), unit="km/h", strength=min(1.0, sd / st.long_sd / 3),
                                       lat=t["lat"], lon=t["lon"], label=f"Pace drifting: speed variance {sd / st.long_sd:.1f}× normal"))
        # overspeed by zone
        limit = ROUGH_LIMIT if any(z.startswith("ROUGH") for z in t.get("zones", [])) else SPEED_LIMIT.get(st.cls, 80)
        if speed > limit:
            st.over_since = st.over_since or ts
            if ts - st.over_since >= 20_000 and ts - st.last_over > 600_000:
                st.last_over = ts
                st.risk = min(100.0, st.risk + 6)
                outs.append(signal(vid, ts, "driver.overspeed", self.name, value=round(speed - limit, 1), unit="km/h", strength=min(1.0, (speed - limit) / 20),
                                   lat=t["lat"], lon=t["lon"], label=f"{speed:.0f} km/h in a {limit} km/h zone"))
        else:
            st.over_since = None
        # fatigue clock
        device_h = (t.get("drive_s") or 0) / 3600
        offset = getattr(st, "rest_clock_offset", 0.0)
        if device_h < offset:
            st.rest_clock_offset = offset = 0.0
        h = device_h - offset
        rest_since = getattr(st, "rest_since", None)
        if speed > 3 or dt > 180:
            st.rest_since, st.rest_reported = None, False
        if speed <= 3:
            if rest_since is None or dt > 180:
                st.rest_since, st.rest_reported = ts, False
            if ts - st.rest_since >= REST_MS and not st.rest_reported:
                st.rest_reported = True
                st.rest_clock_offset = device_h
                h = 0.0
                st.fatigue_emitted_h = 0.0
                outs.append(signal(vid, ts, "driver.rest", self.name, value=30, unit="min", lat=t["lat"], lon=t["lon"],
                                   label="Vehicle observed stopped for 30 continuous minutes"))
        if h >= FATIGUE_H and not getattr(st, "rest_reported", False) and h >= st.fatigue_emitted_h + 0.25:
            st.fatigue_emitted_h = h
            outs.append(signal(vid, ts, "driver.fatigue_clock", self.name, value=round(h, 2), unit="h", strength=min(1.0, 0.5 + (h - FATIGUE_H) * 0.75),
                               lat=t["lat"], lon=t["lon"], label=f"{int(h)} h {round((h % 1) * 60):02d} min without a 30-minute break"))
        elif h < 1:
            st.fatigue_emitted_h = 0.0
        # night driving (00:00-05:00 IST)
        hour = ((ts + IST_MS) / 3.6e6) % 24
        if moving and hour < 5 and ts - st.last_night > 3600_000:
            st.last_night = ts
            outs.append(signal(vid, ts, "driver.night", self.name, value=round(hour, 2), unit="h", strength=1.0, lat=t["lat"], lon=t["lon"],
                               label="Driving between 00:00 and 05:00"))
        # risk score: decays toward a fatigue-aware floor
        floor = 15 + 40 * max(0.0, min(1.0, (h - 3) / 2.5))
        st.risk += (floor - st.risk) * (1 - math.exp(-dt / 1800))
        return outs

    async def tick(self, now_ms: int):
        if not self.v:
            return None
        return [("risk.scores", "all", {"schema": "risk_scores.v1", "ts": max(s.last_ts for s in self.v.values()),
                                        "scores": {vid: round(s.risk) for vid, s in self.v.items()}})]

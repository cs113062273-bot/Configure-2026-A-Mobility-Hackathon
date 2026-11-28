"""load-watch: overload at departure, load removed at unplanned stops, doors opened away
from planned stops (the domain of Bosch's Load Detection block, as a Condense app)."""
from __future__ import annotations

import statistics

from ..bus import Record
from ..runtime import Out, Stage
from .common import Dispatch, StopTracker, signal

OVERLOAD_TOL = 1.02
DROP_MIN_KG = 500


class LoadState:
    def __init__(self, vid: str) -> None:
        self.stops = StopTracker(vid)
        self.dispatch: Dispatch | None = None
        self.gross_at_stop = 0.0
        self.samples: list[float] = []
        self.emitted_kg = 0.0
        self.planned = False
        self.overload_trip: str | None = None
        self.moving_frames = 0


class LoadWatch(Stage):
    name = "load-watch"
    inputs = ["ice.telemetry", "evt.stream", "raw.dispatch"]

    async def setup(self) -> None:
        self.v: dict[str, LoadState] = {}

    def st(self, vid: str) -> LoadState:
        if vid not in self.v:
            self.v[vid] = LoadState(vid)
        return self.v[vid]

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        vid = v["vehicle_id"]
        st = self.st(vid)
        if topic == "raw.dispatch":
            st.dispatch = Dispatch.from_record(v)
            return None
        if topic == "evt.stream":
            if v["kind"] == "door_open" and st.dispatch and not st.dispatch.at_planned_stop(v.get("lat", 0), v.get("lon", 0)):
                ep = st.stops.current.id if st.stops.current else None
                return [signal(vid, v["ts"], "event.door", self.name, strength=1.0, episode_id=ep, lat=v.get("lat"), lon=v.get("lon"),
                               label="Rear door opened away from any planned stop")]
            return None
        axles = v.get("axle_load_kg")
        if not axles:
            return None
        gross = sum(axles)
        ts = v["ts"]
        outs: list[Out] = []
        ev, ep = st.stops.update(v)
        if ev == "start" and ep is not None:
            st.samples = [gross]
            st.emitted_kg = 0.0
            st.planned = bool(st.dispatch and st.dispatch.at_planned_stop(v["lat"], v["lon"])) or any(
                z.startswith(("DEPOT", "CUST", "EVHUB")) for z in v.get("zones", []))
        elif ev == "in" and ep is not None:
            st.samples.append(gross)
            base = statistics.median(st.samples[:3])
            now = statistics.median(st.samples[-3:])
            drop = base - now
            if not st.planned and drop >= DROP_MIN_KG and drop >= st.emitted_kg + 300:
                st.emitted_kg = drop
                outs.append(signal(vid, ts, "load.drop_unscheduled", self.name, value=round(drop), unit="kg", strength=min(1.0, drop / 1500),
                                   episode_id=ep.id, lat=ep.lat, lon=ep.lon, label=f"Axle load fell {drop / 1000:.1f} t while stopped off-plan",
                                   uid=f"sig_{ep.id}_loaddrop"))
        if v.get("speed_kmh", 0) > 8:
            st.moving_frames += 1
        else:
            st.moving_frames = 0
        d = st.dispatch
        if d and d.permit_gvw_kg and st.moving_frames == 2 and gross > d.permit_gvw_kg * OVERLOAD_TOL and st.overload_trip != d.trip_id:
            st.overload_trip = d.trip_id
            over = (gross - d.permit_gvw_kg) / 1000
            outs.append(signal(vid, ts, "load.overload", self.name, value=round(over, 2), unit="t", strength=min(1.0, 0.6 + over / 5),
                               lat=v["lat"], lon=v["lon"], label=f"Departed at {gross / 1000:.1f} t on a {d.permit_gvw_kg / 1000:.0f} t permit",
                               uid=f"sig_{vid}_overload_{d.trip_id}", gross_t=round(gross / 1000, 2), permit_t=round(d.permit_gvw_kg / 1000, 1)))
        return outs

"""trip-state: stop episodes, stop classification, route adherence, GPS sanity, device
events, and the per-vehicle twin snapshot (`state.vehicles`) the console renders.

Signals emitted:
  trip.unscheduled_stop  stop outside any planned stop, depot, approved pump or customer site
  zone.hotspot           a stop inside a known theft hotspot
  trip.ignition_off_dwell ignition off for >= 3 min during such a stop
  trip.route_deviation   > 1.5 km cross-track from the dispatched route for >= 3 min
  trip.no_motion         sudden stop from speed followed by >= 45 s without movement
  gps.jump               implied speed > 180 km/h between consecutive fixes
  device.tamper          main power cut / tamper flag from the device
"""
from __future__ import annotations

from ..bus import Record
from ..geo import haversine
from ..runtime import Out, Stage
from .common import Dispatch, StopTracker, signal

UNSCHEDULED_AFTER_S = 240
DEVIATION_M = 1500
DEVIATION_HOLD_S = 180
LEGIT_ZONE_KINDS = {"depot", "pump", "customer", "service", "hospital"}


class VehicleTrip:
    def __init__(self, vid: str) -> None:
        self.vid = vid
        self.stops = StopTracker(vid)
        self.dispatch: Dispatch | None = None
        self.last: dict | None = None
        self.prev_speed = 0.0
        self.stop_class = ""
        self.stop_emitted: set[str] = set()
        self.ign_off_since: int | None = None
        self.dev_since: int | None = None
        self.dev_emitted_km = 0.0
        self.last_jump = 0
        self.bms: dict | None = None
        self.deviation_km = 0.0
        self.max_g = 0.0
        self.sudden = False
        self.sudden_from = 0.0
        self.risk = 20


class TripState(Stage):
    name = "trip-state"
    inputs = ["ice.telemetry", "ev.telemetry", "ev.bms", "evt.stream", "raw.dispatch", "risk.scores"]

    async def setup(self) -> None:
        self.v: dict[str, VehicleTrip] = {}
        self.emitted = 0

    def veh(self, vid: str) -> VehicleTrip:
        if vid not in self.v:
            self.v[vid] = VehicleTrip(vid)
        return self.v[vid]

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        if topic == "raw.dispatch":
            self.veh(v["vehicle_id"]).dispatch = Dispatch.from_record(v)
            return None
        if topic == "risk.scores":
            for vid, score in v.get("scores", {}).items():
                self.veh(vid).risk = score
            return None
        if topic == "ev.bms":
            self.veh(v["vehicle_id"]).bms = v
            return None
        if topic == "evt.stream":
            return self._event(v)
        return self._telemetry(v)

    def _event(self, e: dict) -> list[Out] | None:
        vid = e["vehicle_id"]
        if e["kind"] in ("main_power_cut", "tamper"):
            return [signal(vid, e["ts"], "device.tamper", self.name, strength=1.0, lat=e.get("lat"), lon=e.get("lon"),
                           episode_id=self._episode(vid), label="Tracker main power cut")]
        return None

    def _episode(self, vid: str) -> str | None:
        st = self.v.get(vid)
        return st.stops.current.id if st and st.stops.current else None

    def _classify(self, st: VehicleTrip, tele: dict) -> str:
        zones = [self.geo.zone_by_id[z] for z in tele.get("zones", []) if z in self.geo.zone_by_id]
        if st.dispatch and st.dispatch.at_planned_stop(tele["lat"], tele["lon"]):
            return "planned"
        kinds = {z.kind for z in zones}
        if kinds & LEGIT_ZONE_KINDS:
            return sorted(kinds & LEGIT_ZONE_KINDS)[0]
        if "hotspot" in kinds:
            return "hotspot"
        return "unscheduled"

    def _telemetry(self, t: dict) -> list[Out]:
        vid, ts = t["vehicle_id"], t["ts"]
        st = self.veh(vid)
        outs: list[Out] = []
        p = (t["lon"], t["lat"])
        zones = t.get("zones", [])
        hotspot = next((z for z in zones if z.startswith("HOTSPOT")), None)

        # GPS sanity
        if st.last is not None:
            dt = (ts - st.last["ts"]) / 1000
            if dt > 0:
                implied = haversine((st.last["lon"], st.last["lat"]), p) / dt * 3.6
                if implied > 180 and ts - st.last_jump > 600_000:
                    st.last_jump = ts
                    outs.append(signal(vid, ts, "gps.jump", self.name, value=round(implied), unit="km/h", strength=min(1.0, implied / 400),
                                       lat=t["lat"], lon=t["lon"], episode_id=self._episode(vid), label=f"GNSS jump, implied {round(implied)} km/h"))
                    # Do not let a spoofed fix move the vehicle in the twin.
                    p = (st.last["lon"], st.last["lat"])
                    t = {**t, "lat": st.last["lat"], "lon": st.last["lon"]}

        # Stops
        ev, ep = st.stops.update(t)
        if ev == "start":
            st.stop_class = self._classify(st, t)
            st.stop_emitted = set()
            st.ign_off_since = None
            st.sudden = st.prev_speed > 25
            st.sudden_from = st.prev_speed
        if ev in ("start", "in") and ep is not None:
            dwell = (ts - ep.start_ts) / 1000
            suspicious = st.stop_class in ("unscheduled", "hotspot")
            if not t.get("ign", True):
                st.ign_off_since = st.ign_off_since or ts
            else:
                st.ign_off_since = None
            if suspicious:
                for thr in (UNSCHEDULED_AFTER_S, 600, 900):
                    tag = f"stop{thr}"
                    if dwell >= thr and tag not in st.stop_emitted:
                        st.stop_emitted.add(tag)
                        outs.append(signal(vid, ts, "trip.unscheduled_stop", self.name, value=round(dwell), unit="s",
                                           strength=min(1.0, dwell / 900), episode_id=ep.id, zone=hotspot, lat=ep.lat, lon=ep.lon,
                                           label=f"Unscheduled stop, {round(dwell / 60)} min", uid=f"sig_{ep.id}_stop{thr}", stop_class=st.stop_class))
                if hotspot and "hotspot" not in st.stop_emitted:
                    st.stop_emitted.add("hotspot")
                    z = self.geo.zone_by_id.get(hotspot)
                    outs.append(signal(vid, ts, "zone.hotspot", "geofence", strength=1.0, episode_id=ep.id, zone=hotspot, lat=ep.lat, lon=ep.lon,
                                       label=f"Inside hotspot: {z.name if z else hotspot}", uid=f"sig_{ep.id}_hotspot"))
                if st.ign_off_since and ts - st.ign_off_since >= 180_000 and "ign" not in st.stop_emitted:
                    st.stop_emitted.add("ign")
                    outs.append(signal(vid, ts, "trip.ignition_off_dwell", self.name, value=round((ts - st.ign_off_since) / 1000), unit="s",
                                       strength=1.0, episode_id=ep.id, zone=hotspot, lat=ep.lat, lon=ep.lon,
                                       label="Ignition off during the stop", uid=f"sig_{ep.id}_ign"))
            if st.sudden and dwell >= 40 and "nomotion" not in st.stop_emitted:
                st.stop_emitted.add("nomotion")
                outs.append(signal(vid, ts, "trip.no_motion", self.name, value=round(dwell), unit="s", strength=1.0, episode_id=ep.id,
                                   lat=ep.lat, lon=ep.lon, label=f"Sudden stop from {round(st.sudden_from)} km/h, no movement for {round(dwell)} s",
                                   uid=f"sig_{ep.id}_nomotion"))
        if ev == "end" and ep is not None and st.stop_class in ("unscheduled", "hotspot") and st.stop_emitted:
            outs.append(signal(vid, ts, "trip.stop_closed", self.name, value=round((ts - ep.start_ts) / 1000), unit="s", strength=0.0,
                               episode_id=ep.id, lat=ep.lat, lon=ep.lon, label="Vehicle moving again", uid=f"sig_{ep.id}_closed"))
        st.prev_speed = t.get("speed_kmh", 0.0)

        # Route adherence
        if st.dispatch is not None:
            s_along, xt, st.dispatch.hint = st.dispatch.path.project(p, st.dispatch.hint)
            st.deviation_km = round(xt / 1000, 2)
            if xt > DEVIATION_M:
                st.dev_since = st.dev_since or ts
                km = xt / 1000
                if ts - st.dev_since >= DEVIATION_HOLD_S * 1000 and km >= st.dev_emitted_km + 0.8:
                    st.dev_emitted_km = km
                    outs.append(signal(vid, ts, "trip.route_deviation", self.name, value=round(km, 1), unit="km", strength=min(1.0, km / 3),
                                       lat=t["lat"], lon=t["lon"], episode_id=self._episode(vid), label=f"{km:.1f} km off the planned route",
                                       uid=f"sig_{vid}_dev_{st.dev_since}_{round(km)}"))
            else:
                st.dev_since, st.dev_emitted_km = None, 0.0

        g = abs(t.get("accel_g", {}).get("lon", 0.0))
        st.max_g = max(g, st.max_g * 0.6)
        st.last = t
        outs.append(("state.vehicles", vid, self._snapshot(st, t)))
        self.emitted += 1
        return outs

    def _snapshot(self, st: VehicleTrip, t: dict) -> dict:
        d = st.dispatch
        speed = t.get("speed_kmh", 0.0)
        bms = st.bms
        if bms and bms.get("charging"):
            state = "CHARGING"
        elif speed >= 3:
            state = "MOVING"
        elif t.get("ign"):
            state = "IDLING" if t.get("cls") == "HCV" else "STOPPED"
        else:
            state = "PARKED"
        snap = {
            "schema": "vehicle_state.v1", "vehicle_id": st.vid, "label": t.get("label", st.vid), "cls": t.get("cls", "HCV"), "ts": t["ts"],
            "lat": t["lat"], "lon": t["lon"], "heading": t.get("heading", 0), "speed_kmh": speed, "state": state,
            "risk": st.risk, "route_id": d.route_id if d else t.get("route_id"), "trip_id": d.trip_id if d else None,
            "driver": {"name": d.driver.get("name"), "lang": d.driver.get("lang", "en")} if d else {"name": "", "lang": "en"},
            "open_incidents": [], "ign": bool(t.get("ign")), "drive_s": t.get("drive_s"), "deviation_km": st.deviation_km,
            "accel_g": round(st.max_g, 3), "place": self.geo.place((t["lon"], t["lat"]), d.route_id if d else t.get("route_id")),
            "zones": t.get("zones", []),
        }
        if "route_progress_m" in t and snap["route_id"] == t.get("route_id"):
            snap["route_progress_m"] = t["route_progress_m"]
        if "fuel_l" in t:
            axles = t.get("axle_load_kg") or []
            snap.update({"fuel_l": t["fuel_l"], "tank_l": d.tank_l if d else None, "coolant_c": t.get("coolant_c"), "axle_load_kg": axles,
                         "load_t": round(sum(axles) / 1000, 2) if axles else None, "permit_gvw_kg": d.permit_gvw_kg if d else None,
                         "permit_t": round((d.permit_gvw_kg or 0) / 1000, 1) if d else None, "door_open": t.get("door_open", False)})
        if bms:
            temps, mv = bms["module_temp_c"], bms["cell_group_mv"]
            snap.update({"soc": bms["soc"], "module_temp_c": temps, "cell_group_mv": mv, "module_max_c": max(temps),
                         "dv_mv": max(mv) - min(mv), "pack_a": bms.get("pack_a")})
        return snap

    def extra_metrics(self) -> dict:
        return {"active": len(self.v), "with_dispatch": sum(1 for s in self.v.values() if s.dispatch)}

"""Physics-based synthetic fleet.

Diesel HCVs run intercity corridors out of Bengaluru, EV last-mile vehicles run city loops.
Every vehicle produces AIS-140-style telemetry with CAN-like fields (and BMS frames for EVs)
from a simple but physically consistent model:

* kinematics: target speed with Ornstein-Uhlenbeck noise, bounded accel/brake
* fuel: idle burn + distance burn scaled by load and speed; the *sensor* adds slosh
  (AR(1) noise driven by acceleration and road roughness) and 0.5 L quantisation
* coolant: first-order lag toward a load/speed dependent target
* axle loads: tare + cargo split over four axles
* EV pack: SoC from current, 16-module lumped thermal model, cell-group voltages from OCV - IR
* device events: harsh brake/accel/corner (driver-dependent rates), doors, DTCs, SOS, tamper
"""
from __future__ import annotations

import math
import random
from dataclasses import dataclass, field

from ..geo import Geo, LonLat, Path, Route, haversine, offset

IST_OFFSET_MS = 19800 * 1000
DIESEL_INR = 89.0

DRIVERS = [
    ("Ramesh Gowda", "kn"), ("Suresh Kumar", "hi"), ("Mohammed Irfan", "hi"), ("Manjunath B", "kn"),
    ("Venkatesh R", "kn"), ("Harpreet Singh", "hi"), ("Arjun Yadav", "hi"), ("Shivakumar H", "kn"),
    ("Prakash Naik", "kn"), ("Santosh Patil", "kn"), ("Ravi Teja", "en"), ("Lakshmi N", "kn"),
    ("Imran Pasha", "hi"), ("Basavaraj M", "kn"), ("Dinesh Chauhan", "hi"), ("Kiran Shetty", "kn"),
    ("Anil Verma", "hi"), ("Nagaraj K", "kn"), ("Joseph D'Souza", "en"), ("Rajesh Kumar", "hi"),
    ("Mahesh Hegde", "kn"), ("Sunil Rathod", "hi"), ("Chandru S", "kn"), ("Farooq Ahmed", "hi"),
    ("Girish Rao", "kn"), ("Vijay Pal", "hi"), ("Puttaswamy", "kn"), ("Deepa M", "kn"),
    ("Sanjay Mishra", "hi"), ("Raghu Prasad", "kn"), ("Ashok Kumar", "hi"), ("Yashwanth", "kn"),
]
CARGO = [
    ("Cement, 40 bags/t", 420000), ("Steel coils", 1850000), ("Packaged FMCG", 2400000), ("Auto components", 3100000),
    ("Tomatoes", 360000), ("Pharma, temperature-controlled", 5200000), ("Textiles", 1600000), ("Electronics", 6800000),
]
HCV_RTO = ["KA-01", "KA-02", "KA-04", "KA-05", "KA-06", "KA-07", "KA-09", "KA-41", "KA-52", "TN-70"]
EV_RTO = ["KA-01", "KA-03", "KA-05", "KA-51", "KA-53"]
LETTERS = "ABCDEFGHJKLMNPRSTUVWXYZ"
HCV_TARE_KG = 13500
AXLE_SPLIT = (0.17, 0.28, 0.275, 0.275)


def ist_hour(ts_ms: int) -> float:
    return ((ts_ms + IST_OFFSET_MS) / 3_600_000) % 24


def ambient_c(ts_ms: int) -> float:
    return 24.5 + 5.0 * math.sin((ist_hour(ts_ms) - 9.0) / 24 * 2 * math.pi)


@dataclass
class Vehicle:
    id: str
    label: str
    cls: str  # HCV | EV3W | ELCV
    route: Route
    driver: dict
    imei: str
    rng: random.Random
    s: float
    dir: int
    cruise_kmh: float
    risk_profile: float
    # dynamic
    v: float = 0.0  # m/s
    a: float = 0.0
    lat_g: float = 0.0
    mode: str = "drive"  # drive | stop | charging | crashed | detour
    stop_until: float = 0.0
    stop_kind: str = ""
    ign: bool = True
    seq: int = 0
    odometer_km: float = 0.0
    drive_s: float = 0.0
    rest_s: float = 0.0
    trip_no: int = 0
    pos_override: LonLat | None = None
    heading_override: float | None = None
    ou: float = 0.0
    # diesel
    tank_l: float = 0.0
    fuel_l: float = 0.0
    slosh: float = 0.0
    slosh_boost: float = 0.0
    coolant_c: float = 84.0
    coolant_bias: float = 0.0
    cargo: dict = field(default_factory=dict)
    cargo_kg: float = 0.0
    permit_gvw_kg: float = 0.0
    door_open: bool = False
    main_power: bool = True
    # ev
    soc: float = 0.8
    capacity_ah: float = 160.0
    pack_a: float = 0.0
    module_c: list[float] = field(default_factory=list)
    module_r: list[float] = field(default_factory=list)
    cell_off: list[float] = field(default_factory=list)
    cell_sag: list[float] = field(default_factory=list)
    module_bias: list[float] = field(default_factory=list)
    charging: bool = False
    # behaviour modifiers set by scenarios
    harsh_mult: float = 1.0
    speed_noise_mult: float = 1.0
    no_pauses_until: float = 0.0
    scenario: str | None = None
    gps_jump: LonLat | None = None
    pending_refuel: dict | None = None
    sos_until: float = 0.0
    pending_events: list[dict] = field(default_factory=list)

    @property
    def is_ev(self) -> bool:
        return self.cls != "HCV"

    @property
    def path(self) -> Path:
        return self.route.path

    def position(self) -> tuple[LonLat, float]:
        if self.pos_override is not None:
            return self.pos_override, self.heading_override or 0.0
        p, h = self.path.at(self.s)
        return p, h if self.dir == 1 else (h + 180) % 360

    @property
    def gross_kg(self) -> float:
        return HCV_TARE_KG + self.cargo_kg

    def event(self, kind: str, ts: int, **detail) -> None:
        self.pending_events.append({"kind": kind, "ts": ts, "detail": detail})


class Fleet:
    def __init__(self, geo: Geo, seed: int = 2026, start_ms: int = 0) -> None:
        self.geo = geo
        self.rng = random.Random(seed)
        self.vehicles: list[Vehicle] = []
        self.by_id: dict[str, Vehicle] = {}
        self.t_ms = start_ms
        self.outbox_http: list[tuple[str, dict]] = []  # ("fuelcard"|"dispatch", payload)
        self.txn_seq = 0
        self._build()

    # ------------------------------------------------------------------ roster
    def _plate(self, rto: str, used: set[str]) -> str:
        while True:
            p = f"{rto}-{self.rng.choice(LETTERS)}{self.rng.choice(LETTERS)}-{self.rng.randint(1000, 9999)}"
            if p not in used:
                used.add(p)
                return p

    def _build(self) -> None:
        used: set[str] = set()
        r = self.rng
        for route in self.geo.routes.values():
            n = 20 if route.kind == "corridor" else 14
            for _ in range(n):
                ev = route.kind == "city"
                label = self._plate(r.choice(EV_RTO if ev else HCV_RTO), used)
                name, lang = r.choice(DRIVERS)
                cls = ("EV3W" if r.random() < 0.55 else "ELCV") if ev else "HCV"
                v = Vehicle(
                    id=label.replace("-", ""), label=label, cls=cls, route=route,
                    driver={"id": f"D{r.randint(10000, 99999)}", "name": name, "lang": lang},
                    imei=f"86{r.randint(10**12, 10**13 - 1)}", rng=random.Random(r.random()),
                    s=r.random() * route.path.length, dir=1 if r.random() < 0.5 else -1,
                    cruise_kmh=(16 + r.random() * 14) if ev else (48 + r.random() * 20),
                    risk_profile=0.3 + r.random() * 0.7,
                )
                v.odometer_km = r.uniform(20000, 380000)
                if ev:
                    v.capacity_ah = 160 if cls == "EV3W" else 320
                    v.soc = r.uniform(0.35, 0.95)
                    v.module_r = [0.008 * (1 + r.uniform(-0.08, 0.08)) for _ in range(16)]
                    v.cell_off = [r.uniform(-4, 4) for _ in range(16)]
                    v.cell_sag = [0.0] * 16
                    v.module_bias = [0.0] * 16
                    amb = ambient_c(self.t_ms)
                    v.module_c = [amb + 3 + r.uniform(-0.4, 0.4) for _ in range(16)]
                else:
                    v.tank_l = r.choice([300.0, 350.0, 400.0])
                    v.fuel_l = v.tank_l * r.uniform(0.38, 0.9)
                    v.permit_gvw_kg = r.choice([35000.0, 42000.0, 49000.0])
                    desc, value = r.choice(CARGO)
                    v.cargo = {"desc": desc, "value_inr": value}
                    v.cargo_kg = (v.permit_gvw_kg - HCV_TARE_KG) * r.uniform(0.7, 0.95)
                    v.coolant_c = 80 + r.uniform(0, 6)
                v.v = v.cruise_kmh / 3.6 * r.uniform(0.7, 1.0)
                v.drive_s = r.uniform(0, 3 * 3600) if not ev else r.uniform(0, 3600)
                self.vehicles.append(v)
                self.by_id[v.id] = v

    def dispatches(self) -> list[dict]:
        return [self.dispatch(v) for v in self.vehicles]

    def dispatch(self, v: Vehicle) -> dict:
        coords = list(v.path.coords) if v.dir == 1 else list(reversed(v.path.coords))
        o, d = (v.route.origin, v.route.destination) if v.dir == 1 else (v.route.destination, v.route.origin)
        stops = [
            {"name": o, "lat": coords[0][1], "lon": coords[0][0], "radius_m": 700, "kind": "pickup"},
            {"name": d, "lat": coords[-1][1], "lon": coords[-1][0], "radius_m": 700, "kind": "drop"},
        ]
        v.trip_no += 1
        return {
            "schema": "dispatch.v1",
            "ts": self.t_ms,
            "trip_id": f"T{v.id[-6:]}-{v.trip_no:03d}",
            "vehicle_id": v.id,
            "label": v.label,
            "cls": v.cls,
            "route_id": v.route.id,
            "dir": v.dir,
            "polyline": [[round(c[0], 5), round(c[1], 5)] for c in coords],
            "stops": stops,
            "cargo": v.cargo or None,
            "permit_gvw_kg": v.permit_gvw_kg or None,
            "tank_l": v.tank_l or None,
            "driver": v.driver,
        }

    # ------------------------------------------------------------------ physics
    def step(self, dt_s: float) -> list[tuple[str, str, dict]]:
        """Advance the sim by dt_s and return frames as (logical_topic, key, value)."""
        out: list[tuple[str, str, dict]] = []
        sub = max(1, math.ceil(dt_s / 5.0))
        h = dt_s / sub
        for _ in range(sub):
            self.t_ms += int(h * 1000)
            for v in self.vehicles:
                self._integrate(v, h)
        for v in self.vehicles:
            out.extend(self._frames(v, dt_s))
        return out

    def _road_factor(self, v: Vehicle) -> float:
        p, _ = v.position()
        for z in self.geo.zones:
            if z.kind == "rough" and z.contains(p):
                return 0.55
        return 1.0

    def _integrate(self, v: Vehicle, h: float) -> None:
        r = v.rng
        now = self.t_ms / 1000
        if v.mode in ("stop", "charging", "crashed"):
            v.a = (0 - v.v) / max(h, 1)
            v.v = 0.0
            if v.mode in ("stop", "charging") and now >= v.stop_until and not v.charging:
                self._resume(v)
            if v.mode == "charging":
                self._charge(v, h)
        elif v.mode == "detour":
            pass  # scenario drives position directly
        else:
            # Ornstein-Uhlenbeck pace noise, Euler-Maruyama: stationary sd 0.6 (7% of cruise), tau 60 s
            v.ou += -v.ou / 60 * h + r.gauss(0, 0.11 * v.speed_noise_mult * math.sqrt(h))
            target = v.cruise_kmh / 3.6 * self._road_factor(v) * (1 + 0.12 * v.ou)
            a = max(-1.5, min(0.8, (target - v.v) / 8))
            v.a = a
            v.v = max(0.0, v.v + a * h)
            v.s += v.dir * v.v * h
            v.lat_g = r.gauss(0, 0.04)
            if v.s >= v.path.length or v.s <= 0:
                v.s = max(0.0, min(v.path.length, v.s))
                self._arrive(v)
            elif v.is_ev and v.soc < 0.18 and r.random() < 0.02:
                self._stop(v, 3600 * 3, "charging")
                v.mode = "charging"
                v.charging = True
            elif self._break_due(v, now):
                self._stop(v, v.rng.uniform(35, 45) * 60, "driver-break", ign_off=True)
            elif not v.is_ev and v.fuel_l < 0.28 * v.tank_l:
                pump = self._pump_here(v)
                if pump:
                    self._refuel_stop(v, min(v.tank_l * 0.92 - v.fuel_l, 240.0), card_delta=0.0, pump=pump)
            elif now > v.no_pauses_until and r.random() < 0.00012 * h:
                # Traffic halt or tea break; a few become long unscheduled rests (no fuel loss).
                self._stop(v, r.choice([90, 150, 240, 1500, 2400]), "halt")
        moving = v.v > 0.8
        v.ign = v.ign if v.mode in ("stop", "crashed") else True
        if moving:
            v.drive_s += h
            v.rest_s = 0.0
            v.odometer_km += v.v * h / 1000
        else:
            v.rest_s += h
            if v.rest_s >= 1800:
                v.drive_s = 0.0
        if v.is_ev:
            self._ev(v, h, moving)
        else:
            self._diesel(v, h, moving)

    def _break_due(self, v: Vehicle, now: float) -> bool:
        # Stagger breaks across vehicles over 3.5–4.25 hours of continuous driving.
        threshold = (210 + int(v.imei[-2:]) % 46) * 60
        return not v.is_ev and v.scenario is None and now > v.no_pauses_until and v.drive_s >= threshold

    def _diesel(self, v: Vehicle, h: float, moving: bool) -> None:
        r = v.rng
        load = v.cargo_kg / max(1.0, v.permit_gvw_kg - HCV_TARE_KG)
        kmh = v.v * 3.6
        if moving:
            l_per_km = 0.26 + 0.12 * load + 0.00004 * (kmh - 50) ** 2
            v.fuel_l -= l_per_km * v.v * h / 1000
        elif v.ign:
            v.fuel_l -= 2.5 * h / 3600
        v.fuel_l = max(5.0, v.fuel_l)
        rough = self._road_factor(v) < 1
        sigma = 0.25 + 1.6 * abs(v.a) + (2.4 if rough else 0) + v.slosh_boost
        v.slosh = 0.85 * v.slosh + r.gauss(0, sigma)
        target = 82 + 6 * load + 0.05 * kmh + v.coolant_bias
        v.coolant_c += (target - v.coolant_c) * min(1.0, h / 150) + r.gauss(0, 0.05)
        if moving and r.random() < 0.0009 * h * v.risk_profile * v.harsh_mult:
            kind = r.choice(["harsh_brake", "harsh_brake", "harsh_accel", "harsh_corner"])
            g = {"harsh_brake": -r.uniform(0.42, 0.65), "harsh_accel": r.uniform(0.36, 0.5), "harsh_corner": r.uniform(0.41, 0.55)}[kind]
            v.event(kind, self.t_ms, g=round(g, 2), speed_kmh=round(kmh, 1))
        if r.random() < 0.0000015 * h:
            spn, fmi, label = r.choice([(100, 1, "Oil pressure low"), (110, 15, "Coolant temperature high, least severe"), (168, 4, "Battery voltage low")])
            v.event("dtc", self.t_ms, spn=spn, fmi=fmi, label=label)

    def _ev(self, v: Vehicle, h: float, moving: bool) -> None:
        r = v.rng
        if v.mode == "charging":
            return
        kmh = v.v * 3.6
        power_w = (900 + 4.5 * kmh * kmh + 300 * max(0.0, v.a)) if moving else (60 if v.ign else 0)
        v.pack_a = power_w / 51.2
        v.soc = max(0.03, v.soc - v.pack_a * h / 3600 / v.capacity_ah)
        self._thermal(v, h)
        if moving and r.random() < 0.0006 * h * v.risk_profile * v.harsh_mult:
            kind = r.choice(["harsh_brake", "harsh_accel"])
            v.event(kind, self.t_ms, g=round(-r.uniform(0.42, 0.6) if kind == "harsh_brake" else r.uniform(0.36, 0.48), 2), speed_kmh=round(kmh, 1))

    def _thermal(self, v: Vehicle, h: float) -> None:
        amb = ambient_c(self.t_ms)
        for i in range(16):
            heat = (v.pack_a ** 2) * v.module_r[i] * 0.45
            dT = (heat - (v.module_c[i] - amb - 1.0) * 3.2) / 1500 * h
            v.module_c[i] += dT + v.module_bias[i] * h / 60 + v.rng.gauss(0, 0.02)

    def _charge(self, v: Vehicle, h: float) -> None:
        v.pack_a = -60.0 if v.cls == "EV3W" else -110.0
        v.soc = min(0.95, v.soc - v.pack_a * h / 3600 / v.capacity_ah)
        self._thermal(v, h)
        if v.soc >= 0.9:
            v.charging = False
            v.stop_until = 0
            self._resume(v)

    # ------------------------------------------------------------------ stops
    def _stop(self, v: Vehicle, dur_s: float, kind: str, ign_off: bool | None = None) -> None:
        v.mode = "stop"
        v.stop_until = self.t_ms / 1000 + dur_s
        v.stop_kind = kind
        v.v = 0.0
        v.ign = not (ign_off if ign_off is not None else dur_s > 600)

    def _resume(self, v: Vehicle) -> None:
        if v.mode == "crashed":
            return
        v.mode = "drive"
        v.ign = True
        v.stop_kind = ""
        if v.door_open:
            v.door_open = False
            v.event("door_close", self.t_ms)

    def _arrive(self, v: Vehicle) -> None:
        """Route end: unload/load at depot or customer, then turn around on a new trip."""
        dwell = v.rng.uniform(180, 480) if v.is_ev else v.rng.uniform(420, 900)
        if self._break_due(v, self.t_ms / 1000):
            dwell = v.rng.uniform(35, 45) * 60
        self._stop(v, dwell, "terminal", ign_off=True)
        if not v.is_ev:
            v.event("door_open", self.t_ms)
            v.door_open = True
            v.cargo_kg = (v.permit_gvw_kg - HCV_TARE_KG) * v.rng.uniform(0.7, 0.95)
        v.dir = -v.dir
        self.outbox_http.append(("dispatch", self.dispatch(v)))

    def _pump_here(self, v: Vehicle):
        p, _ = v.position()
        for z in self.geo.zones_of_kind("pump"):
            if z.contains(p):
                return z
        return None

    def _refuel_stop(self, v: Vehicle, litres: float, card_delta: float, pump, dur_s: float = 420) -> None:
        """Stop at a pump; fuel rises over the stop; the card transaction posts at the end."""
        self._stop(v, dur_s, "refuel", ign_off=True)
        litres = max(20.0, round(litres))
        v.pending_refuel = {"litres": litres, "card": litres + card_delta, "pump": pump, "t_end": self.t_ms / 1000 + dur_s, "t0": self.t_ms / 1000 + 60, "done": 0.0}

    def _apply_refuel(self, v: Vehicle) -> None:
        pr = v.pending_refuel
        if not pr:
            return
        now = self.t_ms / 1000
        if now >= pr["t0"]:
            target = min(1.0, (now - pr["t0"]) / max(60.0, pr["t_end"] - pr["t0"] - 60)) * pr["litres"]
            add = target - pr["done"]
            if add > 0:
                v.fuel_l = min(v.tank_l, v.fuel_l + add)
                pr["done"] = target
        if now >= pr["t_end"]:
            self.txn_seq += 1
            self.outbox_http.append(("fuelcard", {
                "schema": "fuelcard.v1", "ts": self.t_ms, "txn_id": f"FC{self.txn_seq:07d}", "vehicle_id": v.id,
                "pump_id": pr["pump"].id, "pump_name": pr["pump"].name, "litres": round(pr["card"], 1),
                "amount_inr": round(pr["card"] * DIESEL_INR),
            }))
            v.pending_refuel = None

    # ------------------------------------------------------------------ frames
    def _frames(self, v: Vehicle, dt_s: float) -> list[tuple[str, str, dict]]:
        r = v.rng
        if not v.is_ev:
            self._apply_refuel(v)
        v.seq += 1
        p, heading = v.position()
        on_route = v.pos_override is None and v.gps_jump is None
        if v.gps_jump is not None:
            p, v.gps_jump = v.gps_jump, None
        p = offset(p, r.gauss(0, 4), r.gauss(0, 4))
        kmh = v.v * 3.6
        tele: dict = {
            "schema": "telemetry.v1", "ts": self.t_ms, "vehicle_id": v.id, "label": v.label, "cls": v.cls,
            "imei": v.imei, "seq": v.seq, "lat": round(p[1], 6), "lon": round(p[0], 6), "heading": round(heading),
            "speed_kmh": round(kmh, 1), "gnss_fix": True, "hdop": round(0.8 + abs(r.gauss(0, 0.2)), 2),
            "ign": v.ign, "main_power": v.main_power, "sos": self.t_ms / 1000 < v.sos_until, "tamper": not v.main_power,
            "odometer_km": round(v.odometer_km, 2), "drive_s": round(v.drive_s),
            "accel_g": {"lon": round(v.a / 9.81, 3), "lat": round(v.lat_g, 3), "vert": 1.0},
            "route_id": v.route.id,
        }
        if on_route:
            tele["route_progress_m"] = round(v.s, 1)
        if not v.is_ev:
            sensor = v.fuel_l + v.slosh
            tele.update({
                "rpm": round(650 + kmh * 22 + r.gauss(0, 15)) if v.ign else 0,
                "coolant_c": round(v.coolant_c, 1),
                "fuel_l": round(max(0.0, min(v.tank_l, sensor)) * 2) / 2,
                "axle_load_kg": [round(v.gross_kg * f * (1 + r.gauss(0, 0.004))) for f in AXLE_SPLIT],
                "door_open": v.door_open,
            })
        frames: list[tuple[str, str, dict]] = [("raw.telemetry", v.id, tele)]
        if v.is_ev:
            ocv = 3.0 + 0.62 * v.soc + 0.12 * v.soc ** 2
            frames.append(("raw.bms", v.id, {
                "schema": "bms.v1", "ts": self.t_ms, "vehicle_id": v.id, "label": v.label,
                "soc": round(v.soc, 4), "pack_v": round(16 * (ocv - v.pack_a * 0.0018), 2), "pack_a": round(v.pack_a, 1),
                "charging": v.mode == "charging", "ambient_c": round(ambient_c(self.t_ms), 1),
                "module_temp_c": [round(t, 2) for t in v.module_c],
                "cell_group_mv": [round(1000 * (ocv - v.pack_a * 0.0018) + v.cell_off[i] - v.cell_sag[i] + r.gauss(0, 0.8)) for i in range(16)],
            }))
        for e in v.pending_events:
            frames.append(("raw.events", v.id, {"schema": "event.v1", "ts": e["ts"], "vehicle_id": v.id, "label": v.label,
                                                "kind": e["kind"], "detail": e["detail"], "lat": tele["lat"], "lon": tele["lon"]}))
        if v.pending_events:
            # Kafka puts these frames in the same vehicle partition. Older physics
            # substeps must arrive before the latest position advances its watermark.
            frames.sort(key=lambda frame: frame[2]["ts"])
            v.pending_events.clear()
        return frames

    # ------------------------------------------------------------------ helpers for scenarios
    def distance_ahead(self, v: Vehicle, p: LonLat) -> float:
        s_target, xt, _ = v.path.project(p)
        return (s_target - v.s) * v.dir if xt < 2500 else float("inf")

    def free(self, v: Vehicle) -> bool:
        return v.scenario is None and v.mode == "drive"

    def approaching(self, zone_kind: str, cls: str = "HCV", route_id: str | None = None, max_m: float = 25000):
        """The free vehicle closest to (but before) a zone of this kind, along its own route."""
        best = None
        for z in self.geo.zones_of_kind(zone_kind):
            for v in self.vehicles:
                if (v.cls == "HCV") != (cls == "HCV") or not self.free(v) or (route_id and v.route.id != route_id):
                    continue
                d = self.distance_ahead(v, z.center)
                if 600 < d < max_m and (best is None or d < best[2]):
                    best = (v, z, d)
        return best

    def haversine(self, a: LonLat, b: LonLat) -> float:
        return haversine(a, b)

"""Scripted adversarial and benign scenarios, acted out by real simulated vehicles.

A scenario picks a suitable vehicle (for example the truck closest to a theft hotspot on
its own route), then changes that vehicle's behaviour over simulated time. The pipeline
only ever sees the resulting telemetry; nothing here talks to the detectors.
"""
from __future__ import annotations

import math

from ..geo import Path, offset
from .model import HCV_TARE_KG, Fleet, Vehicle


class NoCandidate(Exception):
    pass


class Scenario:
    id = "base"
    expected_sim_s = 600.0

    def __init__(self, fleet: Fleet, vehicle_id: str | None = None) -> None:
        self.f = fleet
        self.t0 = fleet.t_ms / 1000
        self.phase = "start"
        self.request_id: str | None = None
        self.v: Vehicle = self.pick(vehicle_id)
        self.v.scenario = self.id

    @property
    def now(self) -> float:
        return self.f.t_ms / 1000

    def pick(self, vehicle_id: str | None) -> Vehicle:
        raise NotImplementedError

    def update(self) -> bool:
        """Advance; return True when finished."""
        raise NotImplementedError

    def finish(self) -> None:
        v = self.v
        v.scenario = None
        v.harsh_mult = 1.0
        v.speed_noise_mult = 1.0
        v.no_pauses_until = 0.0
        v.slosh_boost = 0.0

    def _free(self, cls: str = "HCV", pred=lambda v: True) -> Vehicle:
        pool = [v for v in self.f.vehicles if (v.cls == "HCV") == (cls == "HCV") and self.f.free(v) and pred(v)]
        if not pool:
            raise NoCandidate(self.id)
        return self.f.rng.choice(pool)


class Siphon(Scenario):
    """Unscheduled stop inside a hotspot, ignition off, fuel drained mid-stop."""

    id = "siphon-dhaba"
    expected_sim_s = 1200
    litres = 38.0
    tamper = False

    def pick(self, vehicle_id):
        hit = self.f.approaching("hotspot", max_m=30000)
        if not hit:
            raise NoCandidate(self.id)
        v, self.zone, _ = hit
        v.no_pauses_until = math.inf
        return v

    def update(self) -> bool:
        v, f = self.v, self.f
        if self.phase == "start":
            if f.distance_ahead(v, self.zone.center) <= self.zone.radius_m * 0.35:
                f._stop(v, 720, "scenario", ign_off=True)
                self.t_stop = self.now
                self.drained = 0.0
                self.phase = "stop"
                if self.tamper:
                    v.main_power = False
                    v.event("main_power_cut", f.t_ms)
                    p, _ = v.position()
                    v.gps_jump = offset(p, 1600, 1500)
            elif self.now - self.t0 > 3600:
                return True
        elif self.phase == "stop":
            el = self.now - self.t_stop
            if el >= 100:
                want = self.litres * min(1.0, (el - 100) / 360)
                v.fuel_l -= want - self.drained
                self.drained = want
            if v.mode == "drive":
                v.main_power = True
                return True
        return False


class GpsTamper(Siphon):
    id = "gps-tamper"
    litres = 26.0
    tamper = True


class MicroSiphon(Scenario):
    """Three small drains at three unscheduled stops, each under the 20 L sensor-alert floor."""

    id = "micro-siphon"
    expected_sim_s = 2700
    plan = [(0, 12.0), (900, 11.5), (1800, 12.5)]

    def pick(self, vehicle_id):
        v = self.f.by_id.get(vehicle_id or "") or self._free("HCV", lambda v: v.fuel_l > 140 and v.route.kind == "corridor")
        v.no_pauses_until = math.inf
        self.k = 0
        return v

    def update(self) -> bool:
        v, f = self.v, self.f
        el = self.now - self.t0
        if self.phase in ("start", "drive"):
            if self.k < len(self.plan) and el >= self.plan[self.k][0] and v.mode == "drive":
                f._stop(v, 380, "scenario", ign_off=True)
                self.t_stop, self.drained, self.phase = self.now, 0.0, "stop"
            elif self.k >= len(self.plan):
                return True
        elif self.phase == "stop":
            se = self.now - self.t_stop
            litres = self.plan[self.k][1]
            if se >= 50:
                want = litres * min(1.0, (se - 50) / 180)
                v.fuel_l -= want - self.drained
                self.drained = want
            if v.mode == "drive":
                self.k += 1
                self.phase = "drive"
        return False


class Slosh(Scenario):
    """Road works shake the fuel sensor hard. Nothing is actually lost."""

    id = "slosh-rough-road"
    expected_sim_s = 900

    def pick(self, vehicle_id):
        hit = self.f.approaching("rough", max_m=40000) or self.f.approaching("rough", max_m=80000)
        if not hit:
            raise NoCandidate(self.id)
        v, self.zone, distance = hit
        self.expected_sim_s = min(3600, max(900, distance / max(6.0, v.cruise_kmh / 3.6) + 450))
        v.no_pauses_until = math.inf
        return v

    def update(self) -> bool:
        v, f = self.v, self.f
        p, _ = v.position()
        inside = self.zone.contains(p) or (self.phase == "inside" and self.now - self.t_in < 360)
        if inside:
            if self.phase != "inside":
                self.t_in = self.now
            self.phase = "inside"
            v.slosh_boost = 4.2
        elif self.phase == "inside":
            v.slosh_boost = 0.0
            return True
        return self.now - self.t0 > 3600


class Refuel(Scenario):
    """Stop at an approved pump; the fuel card posts a transaction at the end of the stop."""

    id = "legit-refuel"
    expected_sim_s = 900
    card_delta = 0.0
    want_litres = 220.0

    def pick(self, vehicle_id):
        best = None
        for z in self.f.geo.zones_of_kind("pump"):
            for v in self.f.vehicles:
                if v.cls != "HCV" or not self.f.free(v) or v.tank_l - v.fuel_l < 120:
                    continue
                d = self.f.distance_ahead(v, z.center)
                if 500 < d < 30000 and (best is None or d < best[2]):
                    best = (v, z, d)
        if not best:
            raise NoCandidate(self.id)
        v, self.zone, _ = best
        v.no_pauses_until = math.inf
        return v

    def update(self) -> bool:
        v, f = self.v, self.f
        if self.phase == "start":
            if f.distance_ahead(v, self.zone.center) <= self.zone.radius_m * 0.5:
                room = v.tank_l - v.fuel_l - 8
                litres = min(self.want_litres, room)
                f._refuel_stop(v, litres, self.card_delta, self.zone)
                self.phase = "pump"
            elif self.now - self.t0 > 3600:
                return True
        elif self.phase == "pump" and v.mode == "drive":
            return True
        return False


class ShortFill(Refuel):
    id = "short-fill"
    card_delta = 32.0
    want_litres = 168.0


class CargoTamper(Scenario):
    """Detour 3.2 km off route, long stop, load removed with the rear door open."""

    id = "cargo-tamper"
    expected_sim_s = 1500

    def pick(self, vehicle_id):
        v = self.f.by_id.get(vehicle_id or "") or self._free("HCV", lambda v: v.route.kind == "corridor" and 8000 < v.s < v.path.length - 8000)
        p, h = v.position()
        side = 1 if self.f.rng.random() < 0.5 else -1
        ang = math.radians(h + 90 * side)
        p1 = offset(p, 3200 * math.sin(ang), 3200 * math.cos(ang))
        self.out = Path([p, p1])
        self.back = Path([p1, p])
        self.d = 0.0
        v.no_pauses_until = math.inf
        return v

    def _move(self, path: Path, dt: float) -> bool:
        v = self.v
        v.mode = "detour"
        v.v = 30 / 3.6
        self.d += v.v * dt
        p, h = path.at(self.d)
        v.pos_override, v.heading_override = p, h
        return self.d >= path.length

    def update(self) -> bool:
        v, f = self.v, self.f
        dt = getattr(self, "_last", self.now)
        dt, self._last = self.now - dt, self.now
        if self.phase == "start":
            if self._move(self.out, dt):
                f._stop(v, 900, "scenario", ign_off=True)
                self.t_stop, self.unloaded, self.phase = self.now, 0.0, "stop"
        elif self.phase == "stop":
            se = self.now - self.t_stop
            if se >= 60 and not v.door_open and se < 600:
                v.door_open = True
                v.event("door_open", f.t_ms)
            if se >= 120:
                want = 1400 * min(1.0, (se - 120) / 480)
                v.cargo_kg -= want - self.unloaded
                self.unloaded = want
            if se >= 660 and v.door_open:
                v.door_open = False
                v.event("door_close", f.t_ms)
            if v.mode == "drive":
                self.d, self.phase = 0.0, "back"
        elif self.phase == "back":
            if self._move(self.back, dt):
                v.pos_override = v.heading_override = None
                v.mode = "drive"
                return True
        return False


class Fatigue(Scenario):
    id = "fatigue"
    # A terminal stop can interrupt the run. Leave time to observe driving on both sides.
    expected_sim_s = 45 * 60
    braking_interval_s = 120

    def pick(self, vehicle_id):
        v = self.f.by_id.get(vehicle_id or "") or self._free("HCV", lambda v: v.drive_s < 3 * 3600 and v.route.id in ("nh275-mysuru", "nh44-krishnagiri", "nh48-sira", "nh48-tumakuru"))
        v.drive_s = max(v.drive_s, 5 * 3600 + 300)
        v.harsh_mult, v.speed_noise_mult = 9.0, 2.3
        v.no_pauses_until = math.inf
        self.next_brake = self.t0 + self.braking_interval_s
        return v

    def update(self) -> bool:
        v = self.v
        due = getattr(self, "next_brake", self.t0 + self.braking_interval_s)
        if due <= self.now and v.mode == "drive" and v.v >= 8:
            v.v -= 4.9
            v.a = -4.9
            v.event("harsh_brake", self.f.t_ms, g=-0.5, speed_kmh=round(v.v * 3.6, 1))
            self.next_brake = self.now + self.braking_interval_s
        return self.now - self.t0 >= self.expected_sim_s

    def finish(self) -> None:
        super().finish()
        # Keep the simulated shift running long enough for supporting driving evidence to arrive.
        self.v.no_pauses_until = self.now + 2 * 3600


class Crash(Scenario):
    id = "crash"
    expected_sim_s = 120

    def pick(self, vehicle_id):
        v = self.f.by_id.get(vehicle_id or "") or self._free("HCV", lambda v: v.v > 11)
        f = self.f
        v.event("crash", f.t_ms, g=6.1, speed_kmh=round(v.v * 3.6, 1))
        v.mode, v.v, v.a = "crashed", 0.0, -60.0
        self.phase = "crashed"
        return v

    def update(self) -> bool:
        v, f = self.v, self.f
        el = self.now - self.t0
        if self.phase == "crashed" and el >= 20:
            v.event("sos", f.t_ms)
            v.sos_until = self.now + 120
            self.phase = "sos"
        if el > 1800:
            v.mode = "drive"
            return True
        return False


class ThermalPrecursor(Scenario):
    id = "thermal-precursor"
    expected_sim_s = 600

    def pick(self, vehicle_id):
        v = self.f.by_id.get(vehicle_id or "") or self._free("EV")
        self.f._stop(v, 2400, "parked", ign_off=True)
        v.module_bias[6] = 1.8
        v.module_bias[5] = v.module_bias[7] = 0.45
        return v

    def update(self) -> bool:
        v = self.v
        el = self.now - self.t0
        v.cell_sag[6] = min(72.0, el / 60 * 4.0)
        # internal short: self-heating accelerates with temperature (Arrhenius-like)
        if v.module_c[6] < 58:
            v.module_bias[6] = 1.8 + 0.35 * el / 60
        if v.module_c[6] >= 58:
            v.module_bias[5] = v.module_bias[6] = v.module_bias[7] = 0.0
        if el > 1800:
            v.module_bias[5] = v.module_bias[6] = v.module_bias[7] = 0.0
            v.cell_sag[6] = 0.0
            return True
        return False


class OverheatForecast(Scenario):
    id = "overheat-forecast"
    expected_sim_s = 900

    def pick(self, vehicle_id):
        v = self.f.by_id.get(vehicle_id or "") or self._free("HCV", lambda v: v.v > 8)
        v.event("dtc", self.f.t_ms, spn=977, fmi=7, label="Fan clutch not responding")
        v.no_pauses_until = math.inf
        self._last = self.now
        return v

    def update(self) -> bool:
        v = self.v
        dt, self._last = self.now - self._last, self.now
        if self.phase == "start":
            if v.coolant_c < 103.0:
                v.coolant_bias += 0.62 / 60 * dt
            else:
                self.phase, self.t_hold = "hold", self.now
        elif self.phase == "hold" and self.now - self.t_hold > 300:
            v.coolant_bias = 0.0
            return True
        return self.now - self.t0 > 3600


class Overload(Scenario):
    id = "overload"
    expected_sim_s = 1500

    def pick(self, vehicle_id):
        at_terminal = [v for v in self.f.vehicles if v.cls == "HCV" and v.scenario is None and v.mode == "stop" and v.stop_kind == "terminal"]
        if at_terminal:
            v = max(at_terminal, key=lambda v: -(v.stop_until))
            self._load(v)
            self.phase = "loaded"
            return v
        v = min((v for v in self.f.vehicles if v.cls == "HCV" and self.f.free(v)), key=lambda v: (v.path.length - v.s) if v.dir == 1 else v.s)
        self.phase = "wait_terminal"
        return v

    def _load(self, v: Vehicle) -> None:
        v.cargo_kg = v.permit_gvw_kg - HCV_TARE_KG + 3000 + self.f.rng.uniform(-200, 400)

    def update(self) -> bool:
        v = self.v
        if self.phase == "wait_terminal" and v.mode == "stop" and v.stop_kind == "terminal":
            self._load(v)
            self.phase = "loaded"
        elif self.phase == "loaded" and v.mode == "drive":
            self.phase, self.t_dep = "departed", self.now
        elif self.phase == "departed" and self.now - self.t_dep > 600:
            return True
        return self.now - self.t0 > 5400


SCENARIOS: dict[str, type[Scenario]] = {
    c.id: c for c in (Siphon, GpsTamper, MicroSiphon, Slosh, Refuel, ShortFill, CargoTamper, Fatigue, Crash, ThermalPrecursor, OverheatForecast, Overload)
}

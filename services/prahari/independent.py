"""Independent sensor-trace validation: no Fleet, Scenario or bench imports.

Analytic trajectories with separately sampled noise exercise every playbook and benign
confounders through normalizer -> all detectors -> fusion -> narrator. Labels are never
passed to stages. This is independent of our fleet model, not third-party field evidence.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import defaultdict, deque
import json
import logging
import math
from pathlib import Path
import random
import statistics
import time

from . import config
from .bus import Record, dumps
from .geo import load_geo, offset
from .registry import stage_class
from .runtime import Ctx

ROLES = ["normalizer", "geofence", "split", "alert-safety", "alert-baseline", "merge", "trip-state",
         "fuel-forensics", "driver-risk", "battery-guardian", "health-prognostics", "load-watch", "fusion-engine", "narrator", "data-utility"]
CASES = {
    "stationary-drain": "FUEL_THEFT", "repeated-small-drains": "MICRO_SIPHON", "invoice-mismatch": "SHORT_FILL",
    "off-route-unloading": "CARGO_TAMPER", "night-driver": "DRIVER_FATIGUE", "impact-sos": "CRASH",
    "local-cell-heating": "EV_THERMAL_PRECURSOR", "cooling-failure": "BREAKDOWN_RISK", "heavy-departure": "OVERLOAD",
    "oscillating-sensor": None, "matched-invoice": None, "common-pack-heating": None,
    "normal-warmup": None, "planned-unloading": None, "normal-driving": None,
    "load-step-warmup": None,
    "phantom-invoice": "SHORT_FILL",
    "parked-start-refuel": None, "parked-start-loss": "MICRO_SIPHON", "fuel-observation-gap": None,
    "late-fuel-reading": None, "variable-speed-burn": None, "slosh-then-moving-loss": "FUEL_THEFT",
    "night-driver-rest": "DRIVER_FATIGUE",
    "coarse-matched-invoice": None, "coarse-short-fill": "SHORT_FILL", "refuel-observation-gap": None,
}
FUEL_CASES = ("stationary-drain", "repeated-small-drains", "oscillating-sensor", "matched-invoice",
              "parked-start-refuel", "parked-start-loss", "fuel-observation-gap", "late-fuel-reading",
              "variable-speed-burn", "slosh-then-moving-loss")
# 2026-11-29 01:00 IST. Night context is explicit, never borrowed from the host clock.
START = 1795894200000


class NullBus:
    async def fetch_range(self, *args, **kwargs):
        return []


class TracePipeline:
    def __init__(self):
        self.cfg = config.load("independent")
        self.cfg.sim_speed = 1  # this harness's clock is already in event-time seconds
        self.now = START / 1000
        self.ctx = Ctx(self.cfg, NullBus(), load_geo(self.cfg.geo_path), logging.getLogger("independent"), clock=lambda: self.now)
        self.stages = [stage_class(r)(self.ctx) for r in ROLES]
        self.subs = defaultdict(list)
        for s in self.stages:
            for t in s.inputs:
                self.subs[t].append(s)
        self.incidents, self.suppressions, self.baseline, self.fuel_signals = {}, [], [], []
        self.offset = 0

    async def setup(self):
        for st in self.stages:
            await st.setup()

    async def pump(self, items):
        q = deque((t, k, dumps(v)) for t, k, v in items)
        while q:
            topic, key, raw = q.popleft()
            self.offset += 1
            v = json.loads(raw)
            if topic == "incidents.ui":
                self.incidents[v["id"]] = v
            elif topic == "incidents.suppressed":
                self.suppressions.append(v)
            elif topic == "baseline.alerts":
                self.baseline.append(v)
            elif topic == "signals" and v["source"] == "fuel-forensics":
                self.fuel_signals.append(v)
            for st in self.subs[topic]:
                obj = json.loads(raw)
                rec = Record(topic, self.offset, key, obj, obj.get("ts", int(self.now * 1000)))
                for ot, ok, ov in (await st.handle(topic, rec)) or ():
                    q.append((ot, ok, dumps(ov)))

    async def tick(self):
        for st in self.stages:
            if st.tick_s:
                await self.pump((await st.tick(int(self.now * 1000))) or [])


def trace(case: str, seed: int, frame_s: int = 20):
    """Yield time-indexed RAW sensor batches; analytic events start at t=360 s."""
    rng = random.Random(seed)
    cfg = config.load("independent")
    geo = load_geo(cfg.geo_path)
    hotspot = next(z for z in geo.zones if z.kind == "hotspot")
    route = next(r for r in geo.routes.values() if r.kind == "corridor")
    p = hotspot.center if case == "stationary-drain" else offset(hotspot.center, 3500, 2000)
    vid = f"TRACE{seed:04d}"
    ev = case in ("local-cell-heating", "common-pack-heating")
    permit = 42000
    start, end = offset(p, -12000, 0), offset(p, 12000, 0)
    stop = offset(p, 0, 3000) if case == "planned-unloading" else end
    dispatch = {"schema": "dispatch.v1", "vehicle_id": vid, "label": vid, "cls": "ELCV" if ev else "HCV", "ts": START,
                "trip_id": f"T{seed}", "route_id": route.id, "polyline": [start, end],
                "stops": [{"name": "customer", "lon": stop[0], "lat": stop[1], "radius_m": 500, "kind": "drop"}],
                "cargo": {"desc": "test cargo", "value_inr": 2000000}, "permit_gvw_kg": permit, "tank_l": 400,
                "driver": {"name": "Trace driver", "lang": "kn"}}
    yield 0, [("raw.dispatch", vid, dispatch)]
    loss_scale = rng.uniform(0.94, 1.06)
    normal_burn = 0.0
    for seq, t in enumerate(range(frame_s, 3001, frame_s), 1):
        elapsed = t - 360
        speed, ign, fuel, gross, coolant, loc = 50., True, 260 - t * 0.004, 39000., 88., p
        events, extra = [], []
        if case == "stationary-drain" and elapsed >= 0:
            speed, ign = 0., False
            fuel = 258.56 - 44 * loss_scale * min(1., max(0., elapsed - 100) / 300)
        elif case == "parked-start-loss" or (case == "repeated-small-drains" and elapsed >= 0):
            age = t if case == "parked-start-loss" else elapsed
            fuel = 260.0 if case == "parked-start-loss" else 258.56
            for begin in (0, 800, 1600):
                fuel -= 14 * loss_scale * min(1., max(0., age - begin - 80) / 180)
                if begin <= age < begin + 400:
                    speed, ign = 0., False
        elif case == "parked-start-refuel" or (case in ("invoice-mismatch", "matched-invoice") and elapsed >= 0):
            age = t if case == "parked-start-refuel" else elapsed
            fuel = 258.56 + 115 * min(1., max(0., age - 60) / 240)
            if age < 440:
                speed, ign = 0., False
            if age == 440:
                extra.append(("raw.fuelcard", vid, {"schema": "fuelcard.v1", "vehicle_id": vid, "ts": START + t * 1000,
                             "txn_id": f"invoice-{seed}", "litres": 147 if case == "invoice-mismatch" else 115, "pump_name": "Trace pump"}))
        elif case in ("coarse-matched-invoice", "coarse-short-fill", "refuel-observation-gap") and elapsed >= 0:
            gapped = case == "refuel-observation-gap"
            departure = 480 if gapped else 420
            observed = (0, 80, 160, 420, 460) if gapped else (0, 80, 160, 240, 320)
            if elapsed < departure and elapsed not in observed:
                yield t, []
                continue
            loc = next(z.center for z in geo.zones if z.kind == "pump")
            volume = 155. if case == "coarse-short-fill" else 200.
            fuel = 258.56 + volume * min(1., max(0., elapsed - 60) / 340)
            if elapsed < departure:
                speed, ign = 0., False
            if elapsed == departure:
                extra.append(("raw.fuelcard", vid, {"schema": "fuelcard.v1", "vehicle_id": vid, "ts": START + t * 1000,
                             "txn_id": f"invoice-{seed}", "litres": 200, "pump_name": "Trace pump"}))
        elif case == "fuel-observation-gap":
            if 360 <= t < 660:
                yield t, []
                continue
            speed, ign = (0., False) if t < 1_000 else (35., True)
            fuel = 260. if t < 660 else 233. - max(t - 1_000, 0) * .003
        elif case in ("variable-speed-burn", "slosh-then-moving-loss"):
            speed = 30. if t % 520 < 260 else 75.
            normal_burn += (0.29 + 0.00003 * (speed - 48) ** 2) * speed * frame_s / 3600
            fuel = 260. - normal_burn
            if case == "slosh-then-moving-loss":
                if 360 <= t < 610:
                    fuel += 15 * math.sin((t - 360) / 25)
                fuel -= 58 * loss_scale * min(1., max(0., t - 620) / 210)
        elif case in ("off-route-unloading", "planned-unloading") and elapsed >= 0:
            loc = offset(p, 0, 3000)
            if elapsed >= 240:
                speed, ign = 0., False
                fuel = 260 - 600 * .004  # no diesel burn after the engine is switched off
                gross -= 2200 * min(1., max(0., elapsed - 320) / 300)
            if elapsed == 280:
                events.append(("door_open", {}))
        elif case in ("night-driver", "night-driver-rest") and elapsed >= 0:
            if case == "night-driver-rest" and 860 <= t < 2800:
                speed, ign = 0., False
                fuel = 260 - 860 * .004
            if speed > 3 and elapsed % 120 == 0:
                events.append(("harsh_brake", {"g": -.5}))
        elif case == "impact-sos" and elapsed >= 0:
            speed, ign = 0., False
            fuel = 260 - 360 * .004
            if elapsed == 0:
                events.extend([("crash", {"g": 6.2}), ("sos", {})])
        elif case == "cooling-failure" and elapsed >= 0:
            coolant += min(25., elapsed / 60 * .65)
            if elapsed == 0:
                events.append(("dtc", {"spn": 977, "fmi": 7}))
        elif case == "heavy-departure":
            gross = 46000.
        elif case == "oscillating-sensor":
            fuel += 14 * math.sin(t / 30)
        elif case == "normal-warmup":
            coolant = 40 + 53 * (1 - math.exp(-t / 180))
        elif case == "load-step-warmup":
            coolant = 88 + 8 * (1 - math.exp(-max(0, elapsed) / 150))
            if elapsed == 0:
                events.append(("dtc", {"spn": 100, "fmi": 1}))
        tele = {"schema": "telemetry.v1", "vehicle_id": vid, "label": vid, "cls": "ELCV" if ev else "HCV", "ts": START + t * 1000,
                "seq": seq, "lat": loc[1], "lon": loc[0], "speed_kmh": speed, "ign": ign, "route_id": route.id,
                "fuel_l": round(fuel + rng.gauss(0, .12), 2), "coolant_c": round(coolant + rng.gauss(0, .04), 2),
                "axle_load_kg": [gross * f + rng.gauss(0, 8) for f in (.17, .28, .275, .275)],
                "drive_s": 6 * 3600 + t if case in ("night-driver", "night-driver-rest") and elapsed >= 0 else t,
                "accel_g": {"lon": 0., "lat": 0., "vert": 1.}}
        batch = [("raw.telemetry", vid, tele)]
        if case == "late-fuel-reading" and t == 520:
            batch.append(("raw.telemetry", vid, {**tele, "seq": seq + 1_000, "ts": tele["ts"] - 20_000, "fuel_l": 229.0}))
        if case == "phantom-invoice" and elapsed == 0:
            batch.append(("raw.fuelcard", vid, {"schema": "fuelcard.v1", "vehicle_id": vid, "ts": tele["ts"],
                          "txn_id": f"phantom-{seed}", "litres": 147, "pump_name": "Trace pump"}))
        if ev:
            # Twenty distinct peer vehicles, each with its own noise; no fleet model or detector feature reuse.
            for peer in range(21):
                pvid = vid if peer == 0 else f"PEER{peer}"
                temps = [26 + rng.gauss(0, .025) for _ in range(16)]
                mv = [3250 + rng.randint(-3, 3) for _ in range(16)]
                if elapsed >= 0:
                    if case == "local-cell-heating" and peer == 0:
                        temps[3] += min(30., elapsed * .035 * loss_scale)
                        mv[3] -= min(80, int(elapsed * .12))
                    elif case == "common-pack-heating":
                        temps = [x + min(16., elapsed * .025) for x in temps]
                batch.append(("raw.bms", pvid, {"schema": "bms.v1", "vehicle_id": pvid, "ts": tele["ts"], "seq": seq,
                              "soc": .65, "pack_a": 0, "charging": False, "ambient_c": 25., "module_temp_c": temps, "cell_group_mv": mv}))
        for kind, detail in events:
            batch.append(("raw.events", vid, {"schema": "event.v1", "vehicle_id": vid, "ts": tele["ts"], "kind": kind,
                          "detail": detail, "lat": loc[1], "lon": loc[0]}))
        batch.extend(extra)
        yield t, batch


class MedianFuelReference:
    """Causal reference alert with smoothing, persistence and re-arm after an episode."""

    def __init__(self):
        self.readings = deque(maxlen=3)
        self.history = deque()
        self.streak = 0
        self.armed = True
        self.last = 0
        self.alerts = []

    def observe(self, frame):
        ts = frame["ts"]
        if ts <= self.last:
            return
        if self.last and ts - self.last > 180_000:
            self.readings.clear()
            self.history.clear()
            self.streak = 0
            self.armed = True
        self.last = ts
        self.readings.append(frame["fuel_l"])
        if len(self.readings) < 3:
            return
        level = statistics.median(self.readings)
        while self.history and ts - self.history[0][0] > 300_000:
            self.history.popleft()
        previous = max((fuel for t, fuel in self.history if ts - t >= 60_000), default=level)
        self.history.append((ts, level))
        drop = previous - level
        self.streak = self.streak + 1 if drop >= 12 else 0
        if drop < 8:
            self.armed = True
        if self.armed and self.streak >= 2:
            self.alerts.append({"ts": ts, "drop_l": round(drop, 1)})
            self.armed = False


async def evaluate(seeds, cases=None, compare_fuel=False):
    rows, started = [], time.perf_counter()
    for seed in seeds:
        for case, expected in (cases or CASES).items():
            pipe = TracePipeline()
            await pipe.setup()
            reference = MedianFuelReference() if compare_fuel else None
            frames = 0
            for t, batch in trace(case, seed):
                if reference:
                    for stream, _, frame in batch:
                        if stream == "raw.telemetry":
                            reference.observe(frame)
                pipe.now = (START + t * 1000) / 1000
                await pipe.pump(batch)
                await pipe.tick()
                frames += len(batch)
            incs = list(pipe.incidents.values())
            hits = [i for i in incs if i["playbook"] == expected and i["opened_at"] >= START + (0 if case == "heavy-departure" else 360000)]
            wrong = [i for i in incs if i["playbook"] != expected]
            ok = bool(hits) and not wrong if expected else not incs
            if case in FUEL_CASES and expected:
                ok = ok and len(hits) == 1
            if case in ("parked-start-refuel", "coarse-matched-invoice"):
                ok = ok and any(s.get("veto_type") == "fuel.card_match" for s in pipe.suppressions)
            elif case == "refuel-observation-gap":
                ok = ok and any(s.get("veto_type") == "fuel.observation_gap" for s in pipe.suppressions)
            elif case == "parked-start-loss":
                ok = ok and any(i.get("fuel_audit") and i["fuel_audit"]["stops"][0]["ended_at"] <= START + 420_000 for i in hits)
            elif case in ("fuel-observation-gap", "late-fuel-reading", "variable-speed-burn"):
                ok = ok and not pipe.fuel_signals
            elif case == "slosh-then-moving-loss":
                moving = [s for s in pipe.fuel_signals if s["type"] == "fuel.drop_unexplained" and not s["attrs"].get("at_stop")]
                vetoes = [s for s in pipe.suppressions if s.get("veto_type") == "fuel.slosh_likely"]
                ok = ok and bool(moving and vetoes and vetoes[0]["ts"] < moving[0]["ts"])
            elif case == "night-driver-rest":
                ok = ok and len(hits) == 1 and hits[0]["status"] == "RESOLVED" and hits[0]["updated_at"] <= START + 2_700_000
            rows.append({"case": case, "seed": seed, "expected": expected, "ok": ok, "frames": frames,
                         "detected": sorted({i["playbook"] for i in incs}), "unexpected": sorted({i["playbook"] for i in wrong}),
                         "suppressions": len(pipe.suppressions), "baseline_alerts": len(pipe.baseline)})
            if reference:
                rows[-1]["median_reference_alerts"] = reference.alerts
                rows[-1]["fuel_decisions"] = [{"playbook": i["playbook"], "event_ms": i["opened_at"], "estimated_inr": i["impact_inr"],
                                               **({"stop_ledger": i["fuel_audit"]} if i.get("fuel_audit") else {})} for i in incs]
                rows[-1]["fuel_signals"] = [{"type": s["type"], "event_ms": s["ts"], "value_l": s["value"]} for s in pipe.fuel_signals]
    return {"method": "separately authored analytic RAW traces; no Fleet/Scenario/bench imports; 50 min per case",
            "field_validated": False, "seeds": seeds, "passed": sum(r["ok"] for r in rows), "total": len(rows),
            "wall_s": round(time.perf_counter() - started, 2), "rows": rows}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", default="113,509,919")
    ap.add_argument("--out", type=Path, default=Path("../docs/independent-evaluation.json"))
    ap.add_argument("--cases", help="comma-separated trace names (default: every trace)")
    ap.add_argument("--fuel-reference", action="store_true", help="compare fuel traces with a causal median-and-persistence threshold")
    args = ap.parse_args()
    names = args.cases.split(",") if args.cases else FUEL_CASES if args.fuel_reference else CASES
    selected = {k: CASES[k] for k in names}
    report = asyncio.run(evaluate([int(x) for x in args.seeds.split(",")], selected, args.fuel_reference))
    args.out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Independent RAW traces: {report['passed']}/{report['total']} in {report['wall_s']}s")
    for row in report["rows"]:
        if not row["ok"]:
            print("FAIL", row)
    raise SystemExit(0 if report["passed"] == report["total"] else 1)


if __name__ == "__main__":
    main()

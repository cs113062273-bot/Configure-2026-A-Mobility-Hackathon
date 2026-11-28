"""Offline evaluation harness: the whole pipeline in virtual time, scored against ground truth.

The fleet model and every stage (PRAHARI apps and the Condense built-in stand-ins) run
synchronously in one process. Records flow through the same `handle()`/`tick()` code the
live runtime uses, with JSON round-trips between stages, but time is virtual: hours of
fleet operation take seconds to minutes. Scenarios are injected on a schedule; their ids,
vehicles and start times are the ground truth.

Each run scores two systems on the same telemetry:
  * PRAHARI: incidents from the fusion engine (and suppressions for benign scenarios)
  * Baseline: the conventional threshold rules in the Alert utility (`baseline.alerts`)

    python -m prahari.bench --hours 3 --seeds 2026,7,42 --out ../docs/evaluation.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import statistics
import time
import sys
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from . import config
from .bus import Record, dumps
from .fleetsim.model import Fleet
from .fleetsim.scenarios import SCENARIOS, NoCandidate, Scenario
from .geo import load_geo
from .registry import stage_class
from .runtime import Ctx, MAX_LINEAGE

IST = timezone(timedelta(hours=5, minutes=30))
DEFAULT_START = datetime(2026, 11, 28, 21, 30, tzinfo=IST)

PIPELINE_ROLES = ["normalizer", "geofence", "split", "alert-safety", "alert-baseline", "merge", "trip-state", "fuel-forensics",
                  "driver-risk", "battery-guardian", "health-prognostics", "load-watch", "fusion-engine", "narrator", "data-utility"]

# scenario -> (expected PRAHARI outcome, baseline rules that would count as catching it)
EXPECT: dict[str, tuple[str, tuple[str, ...]]] = {
    "siphon-dhaba": ("FUEL_THEFT", ("fuel_drop",)),
    "gps-tamper": ("FUEL_THEFT", ("fuel_drop", "tamper")),
    "micro-siphon": ("MICRO_SIPHON", ("fuel_drop",)),
    "short-fill": ("SHORT_FILL", ()),
    "cargo-tamper": ("CARGO_TAMPER", ()),
    "fatigue": ("DRIVER_FATIGUE", ("overspeed",)),
    "crash": ("CRASH", ("crash",)),
    "thermal-precursor": ("EV_THERMAL_PRECURSOR", ("pack_temp",)),
    "overheat-forecast": ("BREAKDOWN_RISK", ("coolant",)),
    "overload": ("OVERLOAD", ()),
    "slosh-rough-road": ("SUPPRESS", ("fuel_drop",)),
    "legit-refuel": ("SUPPRESS", ("fuel_drop",)),
}
ORDER = ["siphon-dhaba", "slosh-rough-road", "short-fill", "fatigue", "thermal-precursor", "cargo-tamper", "overheat-forecast",
         "legit-refuel", "micro-siphon", "overload", "crash", "gps-tamper"]


class NullBus:
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def produce(self, *a, **k) -> None: ...
    async def produce_many(self, *a, **k) -> None: ...
    async def fetch_range(self, *a, **k) -> list:
        return []


@dataclass
class Injected:
    scenario: str
    vehicle_id: str
    label: str
    start_ts: int
    expected_sim_s: float
    end_ts: int | None = None


@dataclass
class RunResult:
    seed: int
    hours: float
    vehicles: int
    frames: int
    wall_s: float
    injected: list[Injected] = field(default_factory=list)
    incidents: dict = field(default_factory=dict)  # id -> latest revision
    first_rev: dict = field(default_factory=dict)  # id -> first revision
    suppressed: list = field(default_factory=list)
    baseline: list = field(default_factory=list)
    signals: int = 0
    signal_log: list = field(default_factory=list)
    truth: dict = field(default_factory=dict)  # incident id -> simulator ground truth at open time
    nudges: list = field(default_factory=list)
    stage_ms: dict = field(default_factory=dict)


class Harness:
    def __init__(self, seed: int = 2026, start: datetime = DEFAULT_START, frame_s: float = 20.0, quiet: bool = True) -> None:
        self.cfg = config.load("bench")
        self.cfg.bus = "null"
        self.frame_s = frame_s
        self.vwall = start.timestamp()  # virtual wall clock (s): one frame per virtual second
        self.geo = load_geo(self.cfg.geo_path)
        self.fleet = Fleet(self.geo, seed=seed, start_ms=int(start.timestamp() * 1000))
        self.cfg.sim_speed = frame_s
        log = logging.getLogger("prahari.bench")
        if quiet:
            logging.getLogger("prahari").setLevel(logging.ERROR)
        self.ctx = Ctx(cfg=self.cfg, bus=NullBus(), geo=self.geo, log=log, clock=lambda: self.vwall)  # type: ignore[arg-type]
        self.stages = [stage_class(r)(self.ctx) for r in PIPELINE_ROLES]
        self.subs: dict[str, list] = defaultdict(list)
        for st in self.stages:
            for t in st.inputs:
                self.subs[t].append(st)
        self.next_tick = {id(st): 0.0 for st in self.stages if st.tick_s}
        self.active: list[Scenario] = []
        self.offsets: dict[str, int] = defaultdict(int)
        self.res = RunResult(seed, 0, len(self.fleet.vehicles), 0, 0)
        self.stage_ms: dict[str, float] = defaultdict(float)

    async def setup(self) -> None:
        for st in self.stages:
            await st.setup()
        self.fleet.outbox_http.extend(("dispatch", d) for d in self.fleet.dispatches())

    def wall_ms(self) -> int:
        return int(self.vwall * 1000)

    def _observe(self, topic: str, value: dict) -> None:
        r = self.res
        if topic == "incidents.narrated":
            r.incidents[value["id"]] = value
            if value["id"] not in r.first_rev:
                r.first_rev[value["id"]] = value
                v = self.fleet.by_id.get(value["vehicle_id"])
                if v is not None:
                    r.truth[value["id"]] = {"drive_s": v.drive_s, "scenario": v.scenario}
        elif topic == "incidents.suppressed":
            r.suppressed.append(value)
        elif topic == "baseline.alerts":
            r.baseline.append(value)
        elif topic == "signals":
            r.signals += 1
            if len(r.signal_log) < 300_000:
                r.signal_log.append(value)
        elif topic == "nudges":
            r.nudges.append(value)

    async def pump(self, items: list[tuple[str, str | None, dict]], parent_ln: list | None = None) -> None:
        q: deque = deque()
        for t, k, v in items:
            v["_ln"] = (v.get("_ln") or (parent_ln or []))[-(MAX_LINEAGE - 1):] + [["fleetsim" if parent_ln is None else "?", self.wall_ms()]]
            q.append((t, k, dumps(v)))
        while q:
            topic, key, raw = q.popleft()
            self.offsets[topic] += 1
            subs = self.subs.get(topic, ())
            if topic in ("incidents.narrated", "incidents.suppressed", "baseline.alerts", "signals", "nudges"):
                self._observe(topic, json.loads(raw))
            for st in subs:
                value = json.loads(raw)
                rec = Record(topic, self.offsets[topic], key, value, value.get("ts", 0))
                t0 = time.perf_counter()
                outs = await st.handle(topic, rec)
                self.stage_ms[st.name] += (time.perf_counter() - t0) * 1000
                if outs:
                    for ot, ok, ov in outs:
                        ln = ov.get("_ln")
                        if ln is None:
                            ln = list(value.get("_ln", []))
                        ov["_ln"] = ln[-(MAX_LINEAGE - 1):] + [[st.name, self.wall_ms()]]
                        q.append((ot, ok, dumps(ov)))

    async def ticks(self) -> None:
        for st in self.stages:
            if not st.tick_s:
                continue
            if self.vwall >= self.next_tick[id(st)]:
                self.next_tick[id(st)] = self.vwall + st.tick_s
                outs = await st.tick(self.wall_ms())
                if outs:
                    items = []
                    for ot, ok, ov in outs:
                        ov["_ln"] = (ov.get("_ln") or [])[-(MAX_LINEAGE - 1):] + [[st.name, self.wall_ms()]]
                        items.append((ot, ok, dumps(ov)))
                    q = [(t, k, json.loads(v)) for t, k, v in items]
                    await self.pump_raw(q)

    async def pump_raw(self, items: list[tuple[str, str | None, dict]]) -> None:
        # records that already carry lineage (tick outputs)
        q: deque = deque((t, k, dumps(v)) for t, k, v in items)
        while q:
            topic, key, raw = q.popleft()
            self.offsets[topic] += 1
            if topic in ("incidents.narrated", "incidents.suppressed", "baseline.alerts", "signals", "nudges"):
                self._observe(topic, json.loads(raw))
            for st in self.subs.get(topic, ()):
                value = json.loads(raw)
                rec = Record(topic, self.offsets[topic], key, value, value.get("ts", 0))
                t0 = time.perf_counter()
                outs = await st.handle(topic, rec)
                self.stage_ms[st.name] += (time.perf_counter() - t0) * 1000
                for ot, ok, ov in outs or ():
                    ln = ov.get("_ln") or list(value.get("_ln", []))
                    ov["_ln"] = ln[-(MAX_LINEAGE - 1):] + [[st.name, self.wall_ms()]]
                    q.append((ot, ok, dumps(ov)))

    def inject(self, sid: str, vehicle_id: str | None = None) -> Injected | None:
        try:
            sc = SCENARIOS[sid](self.fleet, vehicle_id)
        except NoCandidate:
            return None
        self.active.append(sc)
        inj = Injected(sid, sc.v.id, sc.v.label, self.fleet.t_ms, sc.expected_sim_s)
        self.res.injected.append(inj)
        return inj

    async def step(self) -> None:
        self.vwall += 1.0
        frames = self.fleet.step(self.frame_s)
        for sc in list(self.active):
            if sc.update():
                sc.finish()
                self.active.remove(sc)
                for inj in self.res.injected:
                    if inj.vehicle_id == sc.v.id and inj.scenario == sc.id and inj.end_ts is None:
                        inj.end_ts = self.fleet.t_ms
        for kind, payload in self.fleet.outbox_http:
            frames.append(("raw.fuelcard" if kind == "fuelcard" else "raw.dispatch", payload["vehicle_id"], payload))
        self.fleet.outbox_http.clear()
        self.res.frames += sum(1 for t, _, _ in frames if t == "raw.telemetry")
        await self.pump(frames)
        await self.ticks()

    async def run(self, hours: float, schedule: list[tuple[float, str]]) -> RunResult:
        t0 = time.perf_counter()
        await self.setup()
        steps = int(hours * 3600 / self.frame_s)
        sched = sorted(schedule)
        pending: list[tuple[float, str]] = []
        for i in range(steps):
            sim_min = i * self.frame_s / 60
            while sched and sched[0][0] <= sim_min:
                pending.append(sched.pop(0))
            for item in list(pending):
                if self.inject(item[1]) is not None:
                    pending.remove(item)
            await self.step()
        self.res.hours = hours
        self.res.wall_s = round(time.perf_counter() - t0, 1)
        self.res.stage_ms = {k: round(v) for k, v in sorted(self.stage_ms.items(), key=lambda kv: -kv[1])}
        return self.res


def default_schedule(gap_min: float = 6.0, first_min: float = 12.0, rounds: int = 1) -> list[tuple[float, str]]:
    out = []
    t = first_min
    for _ in range(rounds):
        for sid in ORDER:
            out.append((t, sid))
            t += gap_min
    return out


# ---------------------------------------------------------------------- scoring
def score(r: RunResult) -> dict:
    by_vehicle: dict[str, list[dict]] = defaultdict(list)
    for inc_id, first in r.first_rev.items():
        by_vehicle[first["vehicle_id"]].append(first)
    base_by_vehicle: dict[str, list[dict]] = defaultdict(list)
    for a in r.baseline:
        base_by_vehicle[a["vehicle_id"]].append(a)
    sup_by_vehicle: dict[str, list[dict]] = defaultdict(list)
    for s in r.suppressed:
        sup_by_vehicle[s["vehicle_id"]].append(s)

    rows = []
    claimed_inc: set[str] = set()
    claimed_base: set[str] = set()
    for inj in r.injected:
        expect, base_rules = EXPECT[inj.scenario]
        lo = inj.start_ts
        hi = inj.start_ts + int(inj.expected_sim_s * 1000 * 2.0) + 30 * 60_000
        incs = [i for i in by_vehicle[inj.vehicle_id] if lo <= i["opened_at"] <= hi and i["id"] not in claimed_inc]
        bases = [a for a in base_by_vehicle[inj.vehicle_id] if lo <= a["ts"] <= hi]
        row = {"scenario": inj.scenario, "vehicle": inj.label, "expect": expect}
        if expect == "SUPPRESS":
            sups = [s for s in sup_by_vehicle[inj.vehicle_id] if lo <= s["ts"] <= hi]
            wrong = [i for i in incs if i["playbook"] in ("FUEL_THEFT", "MICRO_SIPHON", "SHORT_FILL")]
            claimed_inc.update(i["id"] for i in wrong)
            fuel_alerts = [a for a in bases if a.get("rule") in base_rules]
            claimed_base.update(a["id"] for a in fuel_alerts)
            row.update({"prahari_ok": not wrong, "prahari": f"suppressed: {sups[0]['reason']}" if sups else ("no incident" if not wrong else wrong[0]["title"]),
                        "baseline_false_alarm": bool(fuel_alerts), "baseline": fuel_alerts[0]["rule"] if fuel_alerts else "silent"})
        else:
            hit = [i for i in incs if i["playbook"] == expect]
            claimed_inc.update(i["id"] for i in hit)
            bhit = [a for a in bases if a.get("rule") in base_rules]
            claimed_base.update(a["id"] for a in bhit)
            row.update({
                "prahari_ok": bool(hit),
                "prahari": hit[0]["title"] if hit else "missed",
                "detect_s": round((hit[0]["opened_at"] - inj.start_ts) / 1000) if hit else None,
                "belief": max((r.incidents[i["id"]]["belief"] for i in hit), default=None),
                "latency_ms": hit[0].get("latency_ms") if hit else None,
                "baseline_ok": bool(bhit),
                "baseline": bhit[0]["rule"] if bhit else "silent",
                "baseline_detect_s": round((bhit[0]["ts"] - inj.start_ts) / 1000) if bhit else None,
            })
        rows.append(row)

    positives = [x for x in rows if x["expect"] != "SUPPRESS"]
    negatives = [x for x in rows if x["expect"] == "SUPPRESS"]
    def justified(i: dict) -> bool:
        # The simulated world can produce real incidents on its own: a driver who has truly
        # driven 4.5 h without a break is fatigued whether or not a scenario was injected.
        t = r.truth.get(i["id"], {})
        return i["playbook"] == "DRIVER_FATIGUE" and t.get("drive_s", 0) >= 4.5 * 3600

    unclaimed_all = [i for i in r.first_rev.values() if i["id"] not in claimed_inc]
    natural = [i for i in unclaimed_all if justified(i)]
    unclaimed = [i for i in unclaimed_all if not justified(i)]
    base_unclaimed_all = [a for a in r.baseline if a["id"] not in claimed_base]
    # overspeed alerts state a fact (speed > 80) rather than an anomaly claim: out of scope, not false
    base_unclaimed = [a for a in base_unclaimed_all if a.get("rule") != "overspeed"]
    vh = r.vehicles * r.hours
    leads = [x["baseline_detect_s"] - x["detect_s"] for x in positives if x.get("detect_s") is not None and x.get("baseline_detect_s") is not None]
    tp = sum(1 for x in positives if x["prahari_ok"])
    fp = len(unclaimed) + sum(1 for x in negatives if not x["prahari_ok"])
    btp = sum(1 for x in positives if x["baseline_ok"])
    bfp = len(base_unclaimed) + sum(1 for x in negatives if x["baseline_false_alarm"])
    return {
        "seed": r.seed, "hours": r.hours, "vehicles": r.vehicles, "vehicle_hours": round(vh), "frames": r.frames, "signals": r.signals,
        "wall_s": r.wall_s, "rows": rows,
        "prahari": {"detected": tp, "of": len(positives), "recall": round(tp / max(1, len(positives)), 3),
                    "benign_correct": sum(1 for x in negatives if x["prahari_ok"]), "benign_of": len(negatives),
                    "unexplained_incidents": len(unclaimed), "natural_true_incidents": len(natural), "false_alarms": fp,
                    "precision": round(tp / max(1, tp + fp), 3),
                    "false_alarms_per_1000_vh": round(fp / max(1e-9, vh) * 1000, 2),
                    "median_detect_s": statistics.median([x["detect_s"] for x in positives if x.get("detect_s") is not None] or [0]),
                    "unexplained": [{"playbook": i["playbook"], "vehicle": i["vehicle_label"], "title": i["title"], "belief": i["belief"]} for i in unclaimed][:20]},
        "baseline": {"detected": btp, "of": len(positives), "recall": round(btp / max(1, len(positives)), 3),
                     "alerts": len(r.baseline), "out_of_scope_overspeed": sum(1 for a in base_unclaimed_all if a.get("rule") == "overspeed"), "false_alarms": bfp, "precision": round(btp / max(1, btp + bfp), 3),
                     "false_alarms_per_1000_vh": round(bfp / max(1e-9, vh) * 1000, 2),
                     "by_rule": dict(sorted(_count(a["rule"] for a in r.baseline).items(), key=lambda kv: -kv[1]))},
        "lead_over_baseline_s": {"n": len(leads), "median": statistics.median(leads) if leads else None},
        "suppressed": len(r.suppressed), "nudges": len(r.nudges), "stage_ms": r.stage_ms,
    }


def _count(it) -> dict:
    d: dict = defaultdict(int)
    for x in it:
        d[x] += 1
    return d


async def run_seed(seed: int, hours: float, rounds: int, gap: float) -> tuple[dict, RunResult]:
    h = Harness(seed=seed)
    res = await h.run(hours, default_schedule(gap_min=gap, rounds=rounds))
    return score(res), res


def main(argv: list[str] | None = None) -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(prog="prahari.bench")
    ap.add_argument("--hours", type=float, default=3.0)
    ap.add_argument("--seeds", default="2026")
    ap.add_argument("--rounds", type=int, default=1, help="times the 12-scenario schedule is repeated")
    ap.add_argument("--gap", type=float, default=6.0, help="sim minutes between injections")
    ap.add_argument("--out")
    args = ap.parse_args(argv)
    reports = []
    for seed in [int(s) for s in args.seeds.split(",")]:
        rep, _ = asyncio.run(run_seed(seed, args.hours, args.rounds, args.gap))
        reports.append(rep)
        if args.out:
            with open(args.out, "w", encoding="utf-8") as f:
                json.dump({"scoring_version": 2, "generated": datetime.now(IST).isoformat(timespec="seconds"), "runs": reports}, f, ensure_ascii=False, indent=1)
        p, b = rep["prahari"], rep["baseline"]
        print(f"seed {seed}: {rep['vehicle_hours']} vehicle-h, {rep['frames']} frames in {rep['wall_s']} s")
        for row in rep["rows"]:
            mark = "OK " if row["prahari_ok"] else "XX "
            extra = f"detect {row.get('detect_s')} s, Bel {row.get('belief')}" if row["expect"] != "SUPPRESS" else ""
            print(f"  {mark}{row['scenario']:<18} {row['vehicle']:<14} {row['prahari'][:70]:<72} {extra} | baseline: {row['baseline']}")
        print(f"  PRAHARI  recall {p['recall']:.0%} precision {p['precision']:.0%} false alarms {p['false_alarms']} ({p['false_alarms_per_1000_vh']}/1000 vh)")
        print(f"  Baseline recall {b['recall']:.0%} precision {b['precision']:.0%} false alarms {b['false_alarms']} ({b['false_alarms_per_1000_vh']}/1000 vh) by rule {b['by_rule']}")
        if p["unexplained"]:
            print("  unexplained incidents:", p["unexplained"])
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump({"scoring_version": 2, "generated": datetime.now(IST).isoformat(timespec="seconds"), "runs": reports}, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()

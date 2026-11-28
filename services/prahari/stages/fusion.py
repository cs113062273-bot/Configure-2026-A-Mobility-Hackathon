"""fusion-engine: turns detector signals into a few explained, priced, actionable incidents.

For every playbook a signal can support, the engine finds or opens a *hypothesis* scoped to a
stop episode (fuel theft, cargo tamper, short fill) or to a rolling per-vehicle window
(micro-siphon, fatigue, crash, EV thermal, breakdown, overload). Each evaluation:

  1. gathers the evidence in scope: one vote per evidence type, its strongest instance;
  2. converts each into a mass: base mass x signal strength x learned reliability alpha;
     vetoes (matching fuel card, slosh) put their mass on "not H";
  3. combines them with Dempster's rule -> belief, plausibility, conflict;
  4. runs the lifecycle: OPEN at Bel >= 0.60, ESCALATED at >= 0.85 for life-safety or critical
     playbooks, UPDATED as evidence grows, RESOLVED when a veto collapses belief or a
     self-clearing condition goes quiet.

Hypotheses that never reach the bar but came close (Bel >= 0.40) or were overturned by a veto are published to `incidents.suppressed` with the reason, so judges and operators can
see what the system chose *not* to say, and whether the conventional Alert-utility baseline
would have fired a false alarm there.

Operator feedback (`ops.feedback`) updates a Beta(a, b) reliability per (evidence type, zone):
confirmations raise alpha, dismissals lower it, and the next hypothesis at that zone weighs
that evidence differently. The table is snapshotted to `fusion.reliability` and restored on
restart.
"""
from __future__ import annotations

import statistics
from collections import OrderedDict, deque
from dataclasses import dataclass, field

from ..bus import Record
from ..ds import Mass, combine
from ..playbooks import (DEFAULT_PRIOR, DIESEL_INR, ESCALATE_AT, HOUR, MIN, NEAR_MISS, OPEN_AT, PLAYBOOKS, PRIORS, ROUTES, SUPPRESS_FLOOR, needs_attention,
                         Playbook, fmt_inr, overload_fine)
from ..runtime import Out, Stage

MEMORY_MS = 9 * HOUR
FINE_KEEP = 240  # snapshots per vehicle at full rate (~80 min of event time at 20 s/frame)
COARSE_STEP_MS = 2 * MIN
COARSE_KEEP = 300  # ~10 h at 2-min resolution
SERIES_POINTS = 90
CHANNELS = ("speed_kmh", "fuel_l", "ign", "load_t", "deviation_km", "risk", "accel_g", "module_max_c", "dv_mv", "coolant_c", "permit_t", "cohort_c")
CH = {c: i + 1 for i, c in enumerate(CHANNELS)}
SERIES = {
    "FUEL_THEFT": (("fuel_l", "speed_kmh", "ign"), 25 * MIN),
    "MICRO_SIPHON": (("fuel_l", "speed_kmh"), 30 * MIN),
    "SHORT_FILL": (("fuel_l", "speed_kmh"), 15 * MIN),
    "CARGO_TAMPER": (("load_t", "deviation_km", "speed_kmh"), 45 * MIN),
    "DRIVER_FATIGUE": (("risk", "speed_kmh"), 4 * HOUR),
    "CRASH": (("accel_g", "speed_kmh"), 12 * MIN),
    "EV_THERMAL_PRECURSOR": (("module_max_c", "cohort_c", "dv_mv"), 20 * MIN),
    "BREAKDOWN_RISK": (("coolant_c", "speed_kmh"), 25 * MIN),
    "OVERLOAD": (("load_t", "permit_t", "speed_kmh"), 30 * MIN),
}


@dataclass
class Vehicle:
    vid: str
    label: str = ""
    cls: str = "HCV"
    driver: dict = field(default_factory=lambda: {"name": "", "lang": "en"})
    cargo: dict | None = None
    permit_kg: float | None = None
    route_id: str | None = None
    snap: dict = field(default_factory=dict)
    fine: deque = field(default_factory=lambda: deque(maxlen=FINE_KEEP))
    coarse: deque = field(default_factory=lambda: deque(maxlen=COARSE_KEEP))
    mem: OrderedDict = field(default_factory=OrderedDict)  # signal uid -> signal (latest version)
    baseline: deque = field(default_factory=lambda: deque(maxlen=200))  # (ts, rule, alert id)


@dataclass
class Hyp:
    key: tuple
    vid: str
    pb: Playbook
    scope: str
    start_ts: int
    last_ts: int
    lat: float | None
    lon: float | None
    zone: str | None
    ln: list = field(default_factory=list)
    belief: float = 0.0
    max_bel: float = 0.0
    incident: dict | None = None
    suppressed: bool = False
    finalized: bool = False
    evidence: list = field(default_factory=list)
    emitted_types: frozenset = frozenset()
    emitted_bel: float = -1.0
    baseline_seen: set = field(default_factory=set)


def episode_start(scope: str, fallback: int) -> int:
    if scope.startswith(("stop_", "move_")):
        try:
            return int(scope.rsplit("_", 1)[1])
        except ValueError:
            pass
    return fallback


class Fusion(Stage):
    name = "fusion-engine"
    inputs = ["signals", "sig.fuelrecon", "alerts.safety", "baseline.alerts", "ops.feedback", "state.vehicles", "raw.dispatch"]
    tick_s = 1.0

    async def setup(self) -> None:
        self.veh: dict[str, Vehicle] = {}
        self.hyps: dict[tuple, Hyp] = {}
        self.by_vp: dict[tuple[str, str], list[tuple]] = {}
        self.by_incident: dict[str, Hyp] = {}
        self.closed_eps: dict[str, int] = {}
        self.rel: dict[tuple[str, str], list[float]] = {}
        self.sim_now = 0
        self.rolling_n = 0
        self.last_rel_snapshot = 0
        self.pending_baseline: deque = deque(maxlen=5000)  # (ts, vid, rule)
        self.cohort_max: dict[str, tuple[str, float]] = {}
        self.k = {"evaluations": 0, "opened": 0, "suppressed": 0, "resolved": 0, "feedback": 0, "baseline_alerts": 0,
                  "baseline_noise": 0, "incidents_baseline_fired": 0, "baseline_vetoed_by_prahari": 0}
        self.leads: deque = deque(maxlen=200)
        await self._restore_reliability()

    # ------------------------------------------------------------------ plumbing
    def v(self, vid: str) -> Vehicle:
        if vid not in self.veh:
            self.veh[vid] = Vehicle(vid, label=vid)
        return self.veh[vid]

    async def _restore_reliability(self) -> None:
        try:
            if hasattr(self.ctx.bus, "latest"):
                snap = await self.ctx.bus.latest(self.t("fusion.reliability"), "all")
                recs = [Record("", 0, "all", snap, 0)] if snap else []
            else:
                recs = await self.ctx.bus.fetch_range(self.t("fusion.reliability"), 0, 2**62, limit=20000)
        except Exception:
            if self.cfg.bus == "kafka":
                raise
            return
        if recs:
            for e in recs[-1].value.get("entries", []):
                self.rel[(e["type"], e["zone"])] = [e["a"], e["b"]]
            self.log.info("restored %d reliability entries", len(self.rel))

    def alpha(self, etype: str, zone: str | None) -> float:
        for key in ((etype, zone or "*"), (etype, "*")):
            if key in self.rel:
                a, b = self.rel[key]
                return a / (a + b)
        a, b = PRIORS.get(etype, DEFAULT_PRIOR)
        return a / (a + b)

    def _learn(self, etype: str, zone: str | None, good: bool) -> None:
        for key, w in (((etype, zone or "*"), 1.0), ((etype, "*"), 0.5)):
            if key not in self.rel:
                base = self.rel.get((etype, "*")) or list(PRIORS.get(etype, DEFAULT_PRIOR))
                self.rel[key] = [float(base[0]), float(base[1])]
            self.rel[key][0 if good else 1] += w
            if zone is None:
                break

    def _rel_snapshot(self) -> Out:
        entries = [{"type": t, "zone": z, "a": round(a, 2), "b": round(b, 2), "alpha": round(a / (a + b), 3),
                    "prior": round(PRIORS.get(t, DEFAULT_PRIOR)[0] / sum(PRIORS.get(t, DEFAULT_PRIOR)), 3)}
                   for (t, z), (a, b) in sorted(self.rel.items())]
        return ("fusion.reliability", "all", {"schema": "reliability.v1", "ts": self.sim_now, "entries": entries})

    # ------------------------------------------------------------------ inputs
    async def handle(self, topic: str, rec: Record):
        v = rec.value
        if topic == "state.vehicles":
            self._snapshot(v)
            return None
        if topic == "raw.dispatch":
            veh = self.v(v["vehicle_id"])
            veh.label, veh.cls = v.get("label", veh.label), v.get("cls", veh.cls)
            veh.driver = v.get("driver") or veh.driver
            veh.cargo, veh.permit_kg, veh.route_id = v.get("cargo"), v.get("permit_gvw_kg"), v.get("route_id")
            return None
        ln = list(v.get("_ln") or [])
        if topic == "signals":
            return self._signal(v, ln)
        if topic == "sig.fuelrecon":
            return self._fuelrecon(v, ln)
        if topic == "alerts.safety":
            return self._safety(v, ln)
        if topic == "baseline.alerts":
            return self._baseline_alert(v)
        if topic == "ops.feedback":
            return self._feedback(v)
        return None

    def _snapshot(self, s: dict) -> None:
        veh = self.v(s["vehicle_id"])
        veh.label, veh.cls = s.get("label", veh.label), s.get("cls", veh.cls)
        if s.get("driver", {}).get("name"):
            veh.driver = {**veh.driver, **s["driver"]}
        veh.snap = s
        ts = s["ts"]
        self.sim_now = max(self.sim_now, ts)
        cohort = None
        if s.get("module_max_c") is not None:
            self.cohort_max[veh.vid] = (s.get("state", ""), s["module_max_c"])
            peers = [m for vid, (st, m) in self.cohort_max.items() if st == s.get("state") and vid != veh.vid]
            cohort = round(statistics.median(peers), 2) if len(peers) >= 3 else None
        load_t = s.get("load_t")
        row = (ts, s.get("speed_kmh"), s.get("fuel_l"), 1.0 if s.get("ign") else 0.0, load_t, s.get("deviation_km"), s.get("risk"),
               s.get("accel_g"), s.get("module_max_c"), s.get("dv_mv"), s.get("coolant_c"), s.get("permit_t"), cohort)
        veh.fine.append(row)
        if not veh.coarse or ts - veh.coarse[-1][0] >= COARSE_STEP_MS:
            veh.coarse.append(row)

    def _remember(self, sig: dict) -> None:
        veh = self.v(sig["vehicle_id"])
        uid = sig["id"]
        if uid in veh.mem:
            veh.mem.move_to_end(uid)
        veh.mem[uid] = sig
        while veh.mem:
            first = next(iter(veh.mem.values()))
            if sig["ts"] - first["ts"] <= MEMORY_MS:
                break
            veh.mem.popitem(last=False)

    def _signal(self, sig: dict, ln: list) -> list[Out]:
        vid, ts, typ = sig["vehicle_id"], sig["ts"], sig["type"]
        self.sim_now = max(self.sim_now, ts)
        self._remember(sig)
        if typ == "trip.stop_closed" and sig.get("episode_id"):
            self.closed_eps[sig["episode_id"]] = ts
            return []
        if typ == "driver.rest":
            return self._fatigue_after_rest(vid, ts, ln)
        outs: list[Out] = []
        for pid in ROUTES.get(typ, []):
            pb = PLAYBOOKS[pid]
            h = self._find(vid, pb, sig)
            if h is None and typ in pb.anchors:
                h = self._create(vid, pb, sig)
            if h is None or h.finalized:
                continue
            h.last_ts = max(h.last_ts, ts)
            if ln:
                h.ln = ln
            outs.extend(self._evaluate(h))
        return outs

    def _fatigue_after_rest(self, vid: str, ts: int, lineage: list) -> list[Out]:
        outs = []
        for key in self.by_vp.get((vid, "DRIVER_FATIGUE"), []):
            h = self.hyps[key]
            if h.finalized or h.start_ts >= ts:
                continue
            h.finalized = True
            h.last_ts = ts
            h.ln = lineage
            if h.incident and needs_attention(h.incident):
                best, evidence, vetoes, comb = self._gather(h)
                self.k["resolved"] += 1
                outs.append(self._emit_incident(h, best, evidence, vetoes, comb, "RESOLVED", note="Rest observed for 30 minutes"))
        return outs

    def _find(self, vid: str, pb: Playbook, sig: dict) -> Hyp | None:
        ep = sig.get("episode_id")
        if pb.scope == "episode" and ep:
            h = self.hyps.get((vid, pb.id, ep))
            return h if h and not h.finalized else None
        for key in reversed(self.by_vp.get((vid, pb.id), [])):
            h = self.hyps.get(key)
            if h and not h.finalized and sig["ts"] - h.last_ts <= max(pb.context_ms, pb.idle_ms):
                return h
        return None

    def _create(self, vid: str, pb: Playbook, sig: dict) -> Hyp:
        ts = sig["ts"]
        if pb.scope == "episode" and sig.get("episode_id"):
            scope = sig["episode_id"]
        else:
            self.rolling_n += 1
            scope = f"{pb.id.lower()}_{vid}_{ts}"
        key = (vid, pb.id, scope)
        zone = sig.get("zone")
        if zone is None:
            zone = next((z for z in self.v(vid).snap.get("zones", []) if z.startswith("HOTSPOT")), None)
        h = Hyp(key, vid, pb, scope, episode_start(scope, ts), ts, sig.get("lat"), sig.get("lon"), zone)
        self.hyps[key] = h
        self.by_vp.setdefault((vid, pb.id), []).append(key)
        return h

    # ------------------------------------------------------------------ evaluation
    def _gather(self, h: Hyp) -> tuple[dict[str, dict], list[dict], list[dict], object]:
        pb = h.pb
        veh = self.v(h.vid)
        end = self.closed_eps.get(h.scope, self.sim_now) + 2 * MIN
        best: dict[str, dict] = {}
        ledger = None
        if pb.id == "MICRO_SIPHON":
            ledger = max((s for s in veh.mem.values() if s["type"] == "fuel.cumulative_loss" and s["ts"] >= h.start_ts),
                         key=lambda s: s["ts"], default=None)
        stop_ids = set(ledger.get("attrs", {}).get("episodes", [])) if ledger else set()
        rest_cutoff = None
        if pb.id == "DRIVER_FATIGUE":
            rest_cutoff = max((s["ts"] for s in veh.mem.values() if s["type"] == "driver.rest" and s["ts"] < h.start_ts), default=None)
        for s in veh.mem.values():
            t = s["type"]
            if t not in pb.masses and t not in pb.vetoes:
                continue
            if rest_cutoff is not None and s["ts"] <= rest_cutoff:
                continue
            if ledger:
                if t == "fuel.cumulative_loss" and s is not ledger:
                    continue
                if t != "fuel.cumulative_loss" and s.get("episode_id") not in stop_ids:
                    continue
            if pb.scope == "episode":
                ep = s.get("episode_id")
                if ep != h.scope and not (ep is None and h.start_ts - pb.context_ms <= s["ts"] <= end):
                    continue
            elif s["ts"] < h.start_ts - pb.context_ms:
                continue
            strength = pb.fixed_strength.get(t, s.get("strength", 0.0))
            cur = best.get(t)
            if cur is None or strength > cur["_strength"] or (strength == cur["_strength"] and s["ts"] >= cur["ts"]):
                best[t] = {**s, "_strength": strength}
        masses: list[Mass] = []
        evidence: list[dict] = []
        vetoes: list[dict] = []
        for t, s in best.items():
            a = self.alpha(t, h.zone)
            if t in pb.masses:
                m = pb.masses[t] * s["_strength"] * a
                if m <= 0:
                    continue
                masses.append(Mass(m, 0.0))
                evidence.append({"type": t, "label": s.get("label") or t, "mass": round(m, 2), "alpha": round(a, 2), "ts": s["ts"],
                                 "source": s.get("source", ""), "value": s.get("value"), "unit": s.get("unit", "")})
            else:
                m = pb.vetoes[t] * max(s["_strength"], 0.5) * a
                masses.append(Mass(0.0, m))
                vetoes.append({"type": t, "label": s.get("label") or t, "applied": True, "mass": round(m, 2)})
        for t, idle in pb.veto_idle.items():
            if t not in best:
                vetoes.append({"type": t, "label": idle, "applied": False})
        evidence.sort(key=lambda e: -e["mass"])
        self._relabel(h, best, evidence)
        return best, evidence, vetoes, combine(masses)

    def _relabel(self, h: Hyp, best: dict, evidence: list[dict]) -> None:
        if h.pb.id == "MICRO_SIPHON" and "fuel.cumulative_loss" in best:
            drops = best["fuel.cumulative_loss"].get("attrs", {}).get("drops", [])
            for e in evidence:
                if e["type"] == "fuel.drop_unexplained" and drops:
                    e["label"] = f"Measured stop losses: {', '.join(f'{d:g}' for d in drops)} L"
        if h.pb.id == "CARGO_TAMPER" and "trip.route_deviation" in best:
            for e in evidence:
                if e["type"] == "trip.route_deviation":
                    e["label"] = f"{best['trip.route_deviation'].get('value', 0):g} km off the planned route before the stop"

    def _evaluate(self, h: Hyp) -> list[Out]:
        self.k["evaluations"] += 1
        best, evidence, vetoes, comb = self._gather(h)
        h.belief = comb.belief
        h.max_bel = max(h.max_bel, comb.belief)
        h.evidence = evidence
        outs: list[Out] = []
        veto_applied = any(x["applied"] for x in vetoes)
        if h.incident is None:
            if comb.belief >= OPEN_AT:
                status = self._status(h, comb.belief, None)
                outs.append(self._emit_incident(h, best, evidence, vetoes, comb, status))
                self.k["opened"] += 1
            elif veto_applied and not h.suppressed and evidence:
                v = next(x for x in vetoes if x["applied"])
                suppressed = self._suppress(h, f"{v['label']}. Veto applied, belief held at {comb.belief:.2f}.",
                                            comb.belief, veto_type=v["type"])
                candidate = best.get("fuel.drop_candidate")
                slosh = best[v["type"]].get("attrs", {})
                if v["type"] == "fuel.slosh_likely" and candidate and "kalman_drop" in slosh:
                    suppressed[2]["fuel_slosh"] = {
                        "raw_drop_l": candidate["value"], "filtered_drop_l": slosh["kalman_drop"],
                        "rough_road": slosh.get("rough", False),
                    }
                outs.append(suppressed)
            return outs
        inc = h.incident
        if not needs_attention(inc):
            return outs
        if comb.belief < SUPPRESS_FLOOR and veto_applied:
            v = next(x for x in vetoes if x["applied"])
            self.k["resolved"] += 1
            outs.append(self._emit_incident(h, best, evidence, vetoes, comb, "RESOLVED", note=f"Resolved by veto: {v['label']}"))
            return outs
        status = self._status(h, comb.belief, inc["status"])
        types = frozenset(e["type"] for e in evidence)
        if status != inc["status"] or types != h.emitted_types or abs(comb.belief - h.emitted_bel) >= 0.02:
            outs.append(self._emit_incident(h, best, evidence, vetoes, comb, status))
        return outs

    def _status(self, h: Hyp, bel: float, current: str | None) -> str:
        sev = self._severity(h)
        if bel >= ESCALATE_AT and (h.pb.life_safety or sev == "critical"):
            return "ESCALATED"
        if current is None:
            return "OPEN"
        if current == "ACKED":
            return current
        return "ESCALATED" if current == "ESCALATED" else "UPDATED"

    def _severity(self, h: Hyp) -> str:
        pb = h.pb
        top = {e["type"]: e for e in h.evidence}
        if pb.id == "FUEL_THEFT" and (top.get("fuel.drop_unexplained", {}).get("value") or 0) >= 60:
            return "critical"
        if pb.id == "BREAKDOWN_RISK" and (top.get("health.overheat_forecast", {}).get("value") or 99) < 10:
            return "high"
        if pb.id == "CARGO_TAMPER" and (self.v(h.vid).cargo or {}).get("value_inr", 0) >= 3_000_000:
            return "critical"
        return pb.severity

    # ------------------------------------------------------------------ outputs
    def _emit_incident(self, h: Hyp, best: dict, evidence: list, vetoes: list, comb, status: str, note: str | None = None) -> Out:
        veh = self.v(h.vid)
        d = self._describe(h, best)
        now = max(self.sim_now, h.last_ts)
        if h.lat is None:
            h.lat, h.lon = veh.snap.get("lat"), veh.snap.get("lon")
        place = self.geo.place((h.lon, h.lat), veh.route_id or veh.snap.get("route_id")) if h.lat is not None else ""
        first = h.incident is None
        inc_id = h.incident["id"] if h.incident else f"inc_{h.pb.id.lower()[:4]}_{h.vid}_{h.start_ts}"
        inc = {
            "schema": "incident.v1", "id": inc_id, "rev": 1 if first else h.incident["rev"] + 1,
            "vehicle_id": h.vid, "vehicle_label": veh.label, "playbook": h.pb.id, "title": d["title"], "status": status,
            "severity": self._severity(h), "life_safety": h.pb.life_safety, "belief": comb.belief, "plausibility": comb.plausibility,
            "conflict": comb.conflict, "opened_at": h.incident["opened_at"] if h.incident else now, "updated_at": now,
            "location": {"lat": h.lat, "lon": h.lon, "place": place}, "impact_inr": round(d["impact"]), "impact_basis": d["basis"],
            "evidence": [{k: e[k] for k in ("type", "label", "mass", "alpha", "ts", "source")} for e in evidence],
            "vetoes": [{k: x[k] for k in ("type", "label", "applied")} for x in vetoes],
            "action": d["action"], "narrative": {}, "series": self._series(h, best),
            "baseline": self._baseline_for(h, now if first else h.incident["opened_at"]), "latency_ms": 0,
            "_internal": {"facts": {**d["facts"], "place": place, "label": veh.label, "driver": veh.driver.get("name", ""),
                                    "lang": veh.driver.get("lang", "en"), "cls": veh.cls},
                          "note": note, "scope": h.scope, "zone": h.zone, "evaluations": self.k["evaluations"]},
            "_ln": list(h.ln),
        }
        if h.incident and h.incident.get("feedback"):
            inc["feedback"] = h.incident["feedback"]
        if h.incident and h.incident.get("fuel_audit"):
            inc["fuel_audit"] = h.incident["fuel_audit"]
        if h.pb.id == "SHORT_FILL":
            supporting = best.get("fuel.short_fill") or best.get("fuel.phantom_txn") or {}
            observation = supporting.get("attrs", {}).get("sensor_observation") or (h.incident or {}).get("fuel_observation")
            if observation:
                inc["fuel_observation"] = observation
        cumulative = best.get("fuel.cumulative_loss")
        if h.pb.id == "MICRO_SIPHON" and cumulative:
            stops = cumulative.get("attrs", {}).get("stops")
            if stops:
                inc["fuel_audit"] = {"stops": stops, "total_l": cumulative["value"]}
        if first:
            self.by_incident[inc_id] = h
            if inc["baseline"]["fired"]:
                self.k["incidents_baseline_fired"] += 1
        elif inc["baseline"]["fired"] and not h.incident["baseline"]["fired"]:
            self.k["incidents_baseline_fired"] += 1
        h.incident = inc
        h.emitted_types = frozenset(e["type"] for e in evidence)
        h.emitted_bel = comb.belief
        return ("incidents", h.vid, inc)

    def _suppress(self, h: Hyp, reason: str, bel: float, *, veto_type: str | None = None) -> Out:
        h.suppressed = True
        self.k["suppressed"] += 1
        veh = self.v(h.vid)
        base = self._baseline_for(h, None)
        if base["fired"]:
            self.k["baseline_vetoed_by_prahari"] += 1
        return ("incidents.suppressed", h.vid, {
            "schema": "suppression.v1", "id": f"sup_{h.pb.id.lower()[:4]}_{h.vid}_{h.start_ts}",
            "vehicle_id": h.vid, "vehicle_label": veh.label, "playbook": h.pb.id, "reason": reason, "belief": round(bel, 3),
            "veto_type": veto_type,
            "baseline_fired": base["fired"], "baseline_rule": base["rule"], "ts": max(self.sim_now, h.last_ts),
            "evidence": [{k: e[k] for k in ("type", "label", "mass")} for e in h.evidence[:4]], "_ln": list(h.ln),
        })

    def _baseline_for(self, h: Hyp, opened_at: int | None) -> dict:
        pb = h.pb
        if not pb.baseline_rules:
            return {"fired": False, "rule": pb.baseline_label}
        lo = h.start_ts - 10 * MIN
        hits = [(ts, rule) for ts, rule, _ in self.v(h.vid).baseline if rule in pb.baseline_rules and ts >= lo]
        if not hits:
            return {"fired": False, "rule": pb.baseline_label}
        ts, rule = hits[0]
        out = {"fired": True, "rule": pb.baseline_label if rule == pb.baseline_rules[0] else rule, "fired_at": ts}
        if opened_at is not None:
            out["lead_s"] = round((ts - opened_at) / 1000)
        return out

    # ------------------------------------------------------------------ playbook details
    def _near(self, h: Hyp, kind: str) -> tuple[str, float]:
        if h.lat is None:
            return "", 0.0
        try:
            z, m = self.geo.nearest((h.lon, h.lat), kind)
            return z.name, round(m / 1000, 1)
        except ValueError:
            return "", 0.0

    def _describe(self, h: Hyp, best: dict) -> dict:
        pid = h.pb.id
        veh = self.v(h.vid)
        val = lambda t, default=0.0: (best.get(t) or {}).get("value") if (best.get(t) or {}).get("value") is not None else default  # noqa: E731
        attrs = lambda t: (best.get(t) or {}).get("attrs") or {}  # noqa: E731
        facts: dict = {}
        if pid == "FUEL_THEFT":
            litres = float(val("fuel.drop_unexplained", val("fuel.drop_candidate")))
            dwell = round((min(self.closed_eps.get(h.scope, self.sim_now), self.sim_now) - h.start_ts) / MIN)
            ign_off = "trip.ignition_off_dwell" in best
            tamper = "device.tamper" in best or "gps.jump" in best
            moving = h.scope.startswith("move_")
            facts = {"litres": round(litres, 1), "dwell_min": max(dwell, 1), "ign_off": ign_off, "tamper": tamper, "moving": moving,
                     "hotspot": "zone.hotspot" in best}
            title = ("Fuel theft with the tracker's power cut" if tamper else "Fuel loss while moving" if moving
                     else "Fuel siphoning at an unscheduled stop")
            action = {"code": "CALL_DRIVER", "label": "Call the driver, hold the truck at the next checkpoint and request CCTV from the site."
                      if not tamper else "Treat as organised theft: call the driver, alert the highway patrol and preserve the device log."}
            return {"title": title, "impact": litres * DIESEL_INR, "basis": f"{litres:.1f} L × ₹{DIESEL_INR}/L", "action": action, "facts": facts}
        if pid == "MICRO_SIPHON":
            a = attrs("fuel.cumulative_loss")
            total = float(val("fuel.cumulative_loss"))
            facts = {"total": round(total, 1), "n": a.get("n", 0), "hours": a.get("hours", 0), "drops": a.get("drops", [])}
            return {"title": "Repeated small fuel losses across stops", "impact": total * DIESEL_INR,
                    "basis": f"{total:.1f} L × ₹{DIESEL_INR}/L",
                    "action": {"code": "AUDIT_STOPS", "label": f"Review the {facts['n']} stops with the driver and book a tank-seal inspection at the destination."},
                    "facts": facts}
        if pid == "SHORT_FILL":
            a = attrs("fuel.short_fill") or attrs("fuel.phantom_txn")
            card, sensor = float(a.get("card_l", 0)), float(a.get("sensor_l", 0))
            diff = card - sensor
            phantom = "fuel.phantom_txn" in best
            facts = {"card": round(card), "sensor": round(sensor), "diff": round(diff), "pump": a.get("pump", ""), "phantom": phantom,
                     "txn": a.get("txn_id", "")}
            title = "Fuel-card transaction with no refuel in the tank" if phantom else "Pump billed more fuel than the tank received"
            return {"title": title, "impact": diff * DIESEL_INR, "basis": f"{diff:.0f} L × ₹{DIESEL_INR}/L",
                    "action": {"code": "DISPUTE_PUMP", "label": "Dispute with the pump now, while the truck is still on site. Flag this pump for the fuel-card program."},
                    "facts": facts}
        if pid == "CARGO_TAMPER":
            km = float(val("trip.route_deviation"))
            t = float(val("load.drop_unscheduled")) / 1000
            dwell = round((min(self.closed_eps.get(h.scope, self.sim_now), self.sim_now) - h.start_ts) / MIN)
            cargo = veh.cargo or {"desc": "Cargo", "value_inr": 1_800_000}
            facts = {"km": round(km, 1), "t": round(t, 1), "dwell_min": max(dwell, 1), "door": "event.door" in best, "cargo": cargo.get("desc", "Cargo")}
            value = float(cargo.get("value_inr", 0))
            title = "Load removed during an off-route stop" if t > 0 else "Cargo door opened away from planned stops"
            return {"title": title, "impact": value * 0.25, "basis": f"{cargo.get('desc', 'Cargo')} ₹{value / 1e5:.1f} L × 25% exposure",
                    "action": {"code": "CALL_CONSIGNEE", "label": "Call the driver and the consignee, send the nearest patrol partner and do a seal check on delivery."},
                    "facts": facts}
        if pid == "DRIVER_FATIGUE":
            hrs = float(val("driver.fatigue_clock"))
            night = "driver.night" in best
            park, park_km = self._near(h, "pump")
            facts = {"h": int(hrs), "m": round((hrs % 1) * 60), "night": night, "harsh": "driver.harsh_density" in best,
                     "ratio": attrs("driver.harsh_density").get("ratio"), "park": park, "park_km": park_km}
            return {"title": "Driver past safe continuous-driving limit" + (" at night" if night else ""), "impact": 0, "basis": "Life safety",
                    "action": {"code": "NUDGE_THEN_CALL", "label": "Rest nudge sent in the driver's language. Call if the truck has not stopped within 15 min."},
                    "facts": facts}
        if pid == "CRASH":
            g = float(attrs("safety.crash").get("g") or val("safety.crash", 0))
            hosp, km = self._near(h, "hospital")
            facts = {"g": round(g, 1), "sos": "safety.sos" in best, "hospital": hosp, "hospital_km": km}
            return {"title": "Collision detected, vehicle not moving" if g else "SOS raised by the driver", "impact": 0, "basis": "Life safety",
                    "action": {"code": "EMERGENCY", "label": f"Call the driver and 112, send responders to {hosp} ({km} km), notify the insurer."},
                    "facts": facts}
        if pid == "EV_THERMAL_PRECURSOR":
            a = attrs("ev.thermal_rate")
            rate = float(val("ev.thermal_rate"))
            dv = float(val("ev.voltage_spread", veh.snap.get("dv_mv") or 0))
            state = a.get("cohort_state") or ("charging" if veh.snap.get("state") == "CHARGING" else "parked")
            facts = {"rate": round(rate, 1), "module": a.get("module", 0), "z": a.get("z"), "cohort_n": a.get("cohort_n"), "dv": round(dv),
                     "state": state, "tmax": veh.snap.get("module_max_c")}
            elcv = veh.cls == "ELCV"
            return {"title": f"Battery module heating abnormally while {state}", "impact": 920000 if elcv else 380000,
                    "basis": f"Vehicle value ({'e-LCV' if elcv else 'e-3W'}) plus life safety",
                    "action": {"code": "ISOLATE_EV", "label": "Tell the driver to move the vehicle away from people and other vehicles. Keep it off the charger and send the hub team."},
                    "facts": facts}
        if pid == "BREAKDOWN_RISK":
            a = attrs("health.overheat_forecast")
            eta = float(val("health.overheat_forecast", 20))
            svc, km = self._near(h, "service")
            dtc = attrs("health.dtc")
            facts = {"rate": a.get("slope", 0), "eta": round(eta), "spn": dtc.get("spn"), "dtc": (best.get("health.dtc") or {}).get("label", ""),
                     "service": svc, "service_km": km}
            return {"title": f"Engine heading for overheat in ~{round(eta)} min", "impact": 2500 * 8 + 6500,
                    "basis": "8 h downtime × ₹2,500/h + tow ₹6,500",
                    "action": {"code": "SERVICE_AHEAD", "label": f"Ease off and stop at a lay-by to cool. Service slot requested at {svc}, {km} km away."},
                    "facts": facts}
        if pid == "OVERLOAD":
            a = attrs("load.overload")
            gross, permit = float(a.get("gross_t", 0)), float(a.get("permit_t", 0))
            over = gross - permit
            fine = overload_fine(over)
            facts = {"gross": gross, "permit": permit, "over": round(over, 1), "fine": fine, "fine_txt": fmt_inr(fine)}
            return {"title": "Departed above permitted gross weight", "impact": fine,
                    "basis": f"₹20,000 + ₹2,000 × {max(1, -(-over // 1)):.0f} t (MV Act s.194(1))",
                    "action": {"code": "HOLD_GATE", "label": f"Stop at the nearest weighbridge and offload {over:.1f} t before continuing."},
                    "facts": facts}
        return {"title": pid, "impact": 0, "basis": "", "action": {"code": "REVIEW", "label": "Review"}, "facts": facts}

    def _series(self, h: Hyp, best: dict) -> dict:
        chans, before = SERIES[h.pb.id]
        veh = self.v(h.vid)
        t0 = h.start_ts - before
        if h.pb.id == "MICRO_SIPHON":
            hours = ((best.get("fuel.cumulative_loss") or {}).get("attrs") or {}).get("hours", 3)
            t0 = h.last_ts - int(hours * HOUR) - 40 * MIN
        if h.pb.id == "DRIVER_FATIGUE":
            t0 = self.sim_now - before
        t1 = max(self.sim_now, h.last_ts)
        rows = [r for r in veh.coarse if t0 <= r[0] < (veh.fine[0][0] if veh.fine else t1 + 1)] + [r for r in veh.fine if t0 <= r[0] <= t1]
        if len(rows) > SERIES_POINTS:
            step = len(rows) / SERIES_POINTS
            rows = [rows[int(i * step)] for i in range(SERIES_POINTS - 1)] + [rows[-1]]
        out: dict = {"t": [r[0] for r in rows]}
        for c in chans:
            vals = [r[CH[c]] for r in rows]
            last = next((x for x in vals if x is not None), 0.0)
            filled = []
            for x in vals:
                last = x if x is not None else last
                filled.append(round(float(last), 2))
            out[c] = filled
        if h.pb.id == "SHORT_FILL":
            a = (best.get("fuel.short_fill") or best.get("fuel.phantom_txn") or {}).get("attrs") or {}
            start, end, card = a.get("start_ts") or h.start_ts, a.get("end_ts") or h.last_ts, float(a.get("card_l", 0))
            fuel = out.get("fuel_l", [])
            base = next((f for t, f in zip(out["t"], fuel) if t >= start), fuel[0] if fuel else 0.0)
            out["card_l"] = [round(base if t < end else base + card, 1) for t in out["t"]]
        return out

    # ------------------------------------------------------------------ other inputs
    def _fuelrecon(self, r: dict, ln: list) -> list[Out]:
        vid, ts = r.get("vehicle_id"), r.get("ts", self.sim_now)
        if not vid:
            return []
        self.sim_now = max(self.sim_now, ts)
        match = r.get("match")
        sensor = r.get("litres_source_a")
        card = r.get("litres_source_b")
        ep = r.get("episode_id_source_a")
        pump = r.get("pump_name_source_b") or ""
        lat, lon = r.get("lat_source_a"), r.get("lon_source_a")
        common = {"pump": pump, "card_l": card, "sensor_l": sensor, "txn_id": r.get("txn_id_source_b"), "start_ts": r.get("start_ts_source_a"),
                  "end_ts": r.get("end_ts_source_a")}
        sigs: list[dict] = []
        if match == "full" and sensor is not None and card is not None:
            if not r.get("observation_complete_source_a"):
                return self._unverified_invoice(vid, ts, ep, lat, lon, ln)
            diff = card - sensor
            if diff > max(8.0, 0.05 * card):
                sigs.append(self._mk(vid, ts, "fuel.short_fill", min(1.0, (diff / card) / 0.12), ep, lat, lon,
                                     f"Card {card:.0f} L vs tank +{sensor:.0f} L (−{diff / card * 100:.0f}%)", "merge", diff, "L",
                                     sensor_observation="complete-stop", **common))
            else:
                # Reconciled: evaluate the refuel as a fuel-anomaly hypothesis and show why it was dropped.
                card_sig = self._mk(vid, ts, "fuel.card_match", 1.0, ep, lat, lon, f"Refuel of {sensor:.0f} L matched a {card:.0f} L fuel-card transaction at {pump}",
                                    "merge", card, "L", **common)
                self._remember(card_sig)
                pb = PLAYBOOKS["FUEL_THEFT"]
                refuel_mass = Mass(0.15 * self.alpha("fuel.refuel", None), 0.0)
                veto = Mass(0.0, pb.vetoes["fuel.card_match"] * self.alpha("fuel.card_match", None))
                bel = combine([refuel_mass, veto]).belief
                h = Hyp((vid, "FUEL_THEFT", f"recon_{ep or ts}"), vid, pb, f"recon_{ep or ts}", r.get("start_ts_source_a") or ts, ts, lat, lon, None, ln)
                h.evidence = [{"type": "fuel.refuel", "label": f"Refuel measured: +{sensor:.0f} L", "mass": round(refuel_mass.h, 2)}]
                return [self._suppress(h, f"Refuel of {sensor:.0f} L matched a {card:.0f} L fuel-card transaction at {pump}. Reconciled, no incident.",
                                       bel, veto_type="fuel.card_match")]
        elif match == "b_only" and card:
            measured = {row[0]: row[2] for row in self.v(vid).fine if ts - 4 * MIN <= row[0] <= ts + 4 * MIN and row[2] is not None}
            seen = sorted(measured)
            if not seen or seen[0] > ts - MIN or seen[-1] < ts + MIN or any(b - a > 3 * MIN for a, b in zip(seen, seen[1:])):
                return self._unverified_invoice(vid, ts, ep, lat, lon, ln)
            if statistics.median(measured[t] for t in seen[-3:]) - statistics.median(measured[t] for t in seen[:3]) > 8:
                return self._unverified_invoice(vid, ts, ep, lat, lon, ln)
            sigs.append(self._mk(vid, ts, "fuel.phantom_txn", min(1.0, card / 60), None, None, None,
                                 f"Card billed {card:.0f} L at {pump}, no refuel measured within 15 min", "merge", card, "L",
                                 sensor_observation="continuous-telemetry", **{**common, "sensor_l": 0.0}))
        outs: list[Out] = []
        for s in sigs:
            outs.extend(self._signal(s, ln))
        return outs

    def _unverified_invoice(self, vid, ts, ep, lat, lon, ln) -> list[Out]:
        pb = PLAYBOOKS["SHORT_FILL"]
        scope = f"invoice_{ep or ts}"
        h = Hyp((vid, pb.id, scope), vid, pb, scope, ts, ts, lat, lon, None, ln)
        return [self._suppress(h, "Tank readings do not cover the full fuel transaction. The billed volume could not be verified.",
                               0.0, veto_type="fuel.observation_gap")]

    def _mk(self, vid, ts, typ, strength, ep, lat, lon, label, source, value=None, unit="", **attrs) -> dict:
        return {"schema": "signal.v1", "id": f"sig_{vid}_{typ}_{ts}", "vehicle_id": vid, "ts": ts, "type": typ, "value": value, "unit": unit,
                "strength": round(max(0.0, min(1.0, strength)), 3), "episode_id": ep, "zone": None, "lat": lat, "lon": lon, "label": label,
                "attrs": attrs, "source": source}

    def _safety(self, a: dict, ln: list) -> list[Out]:
        vid, ts, rule = a["vehicle_id"], a["ts"], a.get("rule")
        obs = a.get("observed") or {}
        if rule == "crash":
            g = float(obs.get("detail.g") or 0)
            s = self._mk(vid, ts, "safety.crash", min(1.0, g / 6), None, a.get("lat"), a.get("lon"), f"{g:.1f} g impact", "alert-safety", g, "g", g=g)
        elif rule == "sos":
            s = self._mk(vid, ts, "safety.sos", 1.0, None, a.get("lat"), a.get("lon"), "SOS button pressed", "alert-safety")
        else:
            return []
        return self._signal(s, ln)

    def _baseline_alert(self, a: dict) -> list[Out]:
        vid, ts, rule = a["vehicle_id"], a["ts"], a.get("rule", "")
        self.k["baseline_alerts"] += 1
        self.sim_now = max(self.sim_now, ts)
        self.v(vid).baseline.append((ts, rule, a.get("id")))
        self.pending_baseline.append((ts, vid, rule))
        outs: list[Out] = []
        for key in self.by_vp_keys(vid):
            h = self.hyps.get(key)
            if not h or rule not in h.pb.baseline_rules:
                continue
            if h.incident and needs_attention(h.incident) and not h.incident["baseline"]["fired"]:
                h.ln = list(a.get("_ln") or [])
                best, evidence, vetoes, comb = self._gather(h)
                outs.append(self._emit_incident(h, best, evidence, vetoes, comb, h.incident["status"]))
                if "lead_s" in h.incident["baseline"]:
                    self.leads.append(h.incident["baseline"]["lead_s"])
        return outs

    def by_vp_keys(self, vid: str) -> list[tuple]:
        return [k for pid in PLAYBOOKS for k in self.by_vp.get((vid, pid), [])]

    def _feedback(self, f: dict) -> list[Out]:
        h = self.by_incident.get(f.get("incident_id", ""))
        if h is None or h.incident is None:
            return []
        verdict = f.get("verdict")
        if verdict not in ("confirm", "dismiss", "ack"):
            raise ValueError("feedback verdict must be confirm, dismiss or ack")
        # HTTP retries and Kafka redelivery must never train twice for the same verdict.
        prev = h.incident.get("feedback") or {}
        if prev.get("verdict") == verdict:
            return []
        if prev.get("verdict") in ("confirm", "dismiss"):
            return []
        h.ln = list(f.get("_ln") or [["ops.feedback", int(self.ctx.clock() * 1000)]])
        self.k["feedback"] += 1
        if verdict in ("confirm", "dismiss"):
            for e in h.evidence:
                self._learn(e["type"], h.zone, verdict == "confirm")
        status = {"confirm": "ACKED", "ack": "ACKED", "dismiss": "DISMISSED"}.get(verdict, h.incident["status"])
        h.incident["feedback"] = {"verdict": verdict, "operator": f.get("operator", ""), "reason": f.get("reason"), "ts": f.get("ts")}
        best, evidence, vetoes, comb = self._gather(h)
        outs = [self._emit_incident(h, best, evidence, vetoes, comb, status, note=f"Operator {verdict}")]
        outs.append(self._rel_snapshot())
        return outs

    # ------------------------------------------------------------------ housekeeping
    async def tick(self, now_ms: int):
        outs: list[Out] = []
        now = self.sim_now
        if not now:
            return None
        for key, h in list(self.hyps.items()):
            pb = h.pb
            closed = self.closed_eps.get(h.scope)
            idle = now - h.last_ts
            done = idle > pb.idle_ms or (closed is not None and now - closed > 2 * MIN)
            if h.finalized:
                if idle > 3 * HOUR:
                    self._drop(key, h)
                continue
            if not done:
                continue
            h.ln = [["fusion-engine.timer", now_ms]]
            inc = h.incident
            if inc is None:
                if not h.suppressed and h.max_bel >= NEAR_MISS and h.evidence:
                    top = ", ".join(e["label"].rstrip(".") for e in h.evidence[:3])
                    outs.append(self._suppress(h, f"Peaked at belief {h.max_bel:.2f}, under the {OPEN_AT:.2f} bar. Evidence: {top}.", h.max_bel))
                h.finalized = True
            elif needs_attention(inc) and pb.auto_resolve:
                best, evidence, vetoes, comb = self._gather(h)
                self.k["resolved"] += 1
                outs.append(self._emit_incident(h, best, evidence, vetoes, comb, "RESOLVED", note="Condition cleared"))
                h.finalized = True
            elif not needs_attention(inc) or idle > 3 * HOUR:
                h.finalized = True
        # Baseline alerts that no PRAHARI hypothesis explained within 30 min are baseline noise.
        while self.pending_baseline and now - self.pending_baseline[0][0] > 30 * MIN:
            ts, vid, rule = self.pending_baseline.popleft()
            explained = any(
                (h := self.hyps.get(k)) is not None and rule in h.pb.baseline_rules and h.start_ts - 15 * MIN <= ts <= h.last_ts + 30 * MIN
                for k in self.by_vp_keys(vid))
            if not explained:
                self.k["baseline_noise"] += 1
        if now_ms - self.last_rel_snapshot > 30_000 and self.rel:
            self.last_rel_snapshot = now_ms
            outs.append(self._rel_snapshot())
        self.closed_eps = {ep: ts for ep, ts in self.closed_eps.items() if now - ts <= MEMORY_MS}
        return outs

    def _drop(self, key: tuple, h: Hyp) -> None:
        self.hyps.pop(key, None)
        lst = self.by_vp.get((h.vid, h.pb.id))
        if lst and key in lst:
            lst.remove(key)
        if h.incident:
            self.by_incident.pop(h.incident["id"], None)
        self.closed_eps.pop(h.scope, None)

    def extra_metrics(self) -> dict:
        live = [h for h in self.hyps.values() if not h.finalized]
        open_inc = [h.incident for h in self.hyps.values() if h.incident and needs_attention(h.incident)]
        leads = sorted(self.leads)
        return {**self.k, "hypotheses_live": len(live), "open": len(open_inc),
                "lead_median_s": leads[len(leads) // 2] if leads else None, "reliability_entries": len(self.rel)}

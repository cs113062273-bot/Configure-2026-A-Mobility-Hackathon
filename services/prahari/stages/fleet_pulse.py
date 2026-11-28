"""fleet-pulse: one `pulse.v1` record per second for the console header and Pipeline X-ray.

Joins every stage's `stage_metrics.v1` with the business streams: the signal -> incident
funnel, open incidents by severity, rupees at risk, end-to-end latency from the first lineage
stamp to the narrated incident, and the head-to-head with the conventional Alert-utility
baseline (alerts raised, incidents the baseline also caught, baseline noise).
"""
from __future__ import annotations

import time
import os
from collections import deque

from ..bus import Record
from ..playbooks import needs_attention
from ..runtime import Out, Stage
from ..stats import Reservoir

# runtime stage name -> console node id
NODE_OF = {"alert-safety": "alert", "alert-baseline": "alert"}
HTTP_NODES = ("http-fuelcard", "http-dispatch", "http-feedback", "http-scenario")
NATIVE_TOPICS = {"geo.telemetry": "geofence", "ice.telemetry": "split", "ev.telemetry": "split", "ev.bms": "split", "evt.stream": "split",
                 "sig.fuelrecon": "merge", "incidents.ui": "data-utility", "alerts.safety": "alert", "baseline.alerts": "alert",
                 "raw.fuelcard": "http-fuelcard", "raw.dispatch": "http-dispatch", "ops.feedback": "http-feedback", "ctl.scenario": "http-scenario"}


class FleetPulse(Stage):
    name = "fleet-pulse"
    inputs = ["metrics", "signals", "incidents.narrated", "incidents.suppressed", "baseline.alerts", "sim.clock", "state.vehicles"]
    tick_s = 1.0

    def __init__(self, ctx):
        super().__init__(ctx)
        self.native_observer = os.getenv("PRAHARI_NATIVE_OBSERVER") == "1"
        if self.native_observer:
            self.inputs = list(dict.fromkeys(self.inputs + list(NATIVE_TOPICS)))

    async def setup(self) -> None:
        self.metrics: dict[str, dict] = {}
        self.rates: dict[str, deque] = {}
        self.http_prev: dict[str, int] = {}
        self.http_rate: dict[str, int] = {}
        self.signals = 0
        self.baseline = 0
        self.suppressed = 0
        self.suppressed_baseline = 0
        self.incidents: dict[str, dict] = {}
        self.e2e = Reservoir(256)
        self.sim: dict = {}
        self.seen: dict[str, int] = {}
        self.by_type: dict[str, int] = {}
        self.native_counts: dict[str, int] = {}
        self.native_prev: dict[str, int] = {}

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        if self.native_observer and topic in NATIVE_TOPICS:
            name = NATIVE_TOPICS[topic]
            self.native_counts[name] = self.native_counts.get(name, 0) + 1
        if topic == "metrics":
            st = v.get("stage", "")
            self.metrics[st] = v
            # consumers drain the log in batches, so per-second counts jitter; smooth over 3 s
            self.rates.setdefault(st, deque(maxlen=3)).append(v["out_rate"] if st == "fleetsim" else v["in_rate"])
            if st == "http-in":
                for node in HTTP_NODES:
                    total = int(v.get("extra", {}).get(node, 0))
                    self.http_rate[node] = max(0, total - self.http_prev.get(node, total))
                    self.http_prev[node] = total
        elif topic == "signals":
            self.signals += 1
            self.by_type[v.get("type", "")] = self.by_type.get(v.get("type", ""), 0) + 1
        elif topic == "incidents.narrated":
            self.incidents[v["id"]] = {"status": v["status"], "severity": v["severity"], "impact": v.get("impact_inr", 0),
                                       "baseline": bool(v.get("baseline", {}).get("fired")), "playbook": v["playbook"],
                                       "feedback": v.get("feedback"), "fuel_observation": v.get("fuel_observation")}
            if v.get("rev") == 1 and v.get("latency_ms"):
                self.e2e.add(v["latency_ms"])
        elif topic == "incidents.suppressed":
            self.suppressed += 1
            self.suppressed_baseline += 1 if v.get("baseline_fired") else 0
        elif topic == "baseline.alerts":
            self.baseline += 1
        elif topic == "sim.clock":
            self.sim = {"ts": v["ts"], "wall": v.get("wall"), "speed": v.get("speed")}
        elif topic == "state.vehicles":
            self.seen[v["vehicle_id"]] = int(time.time() * 1000)
        return None

    def _stages(self) -> list[dict]:
        agg: dict[str, dict] = {}
        now = int(time.time() * 1000)
        for name, m in self.metrics.items():
            if now - m.get("ts", 0) > 10_000:
                continue
            if name == "http-in":
                for node in HTTP_NODES:
                    agg[node] = {"id": node, "msgs_per_s": self.http_rate.get(node, 0), "p50_ms": m["p50_ms"], "p99_ms": m["p99_ms"],
                                 "lag": 0, "errors": m["errors"]}
                continue
            nid = NODE_OF.get(name, name)
            r = self.rates.get(name) or [0]
            rate = round(sum(r) / len(r))
            a = agg.get(nid)
            if a is None:
                agg[nid] = {"id": nid, "msgs_per_s": rate, "p50_ms": m["p50_ms"], "p99_ms": m["p99_ms"], "lag": m["lag_ms"], "errors": m["errors"]}
            else:
                a["msgs_per_s"] += rate
                a["p50_ms"] = max(a["p50_ms"], m["p50_ms"])
                a["p99_ms"] = max(a["p99_ms"], m["p99_ms"])
                a["lag"] = max(a["lag"], m["lag_ms"])
                a["errors"] += m["errors"]
        if self.native_observer:
            for nid, total in self.native_counts.items():
                rate = max(0, total - self.native_prev.get(nid, 0))
                self.native_prev[nid] = total
                if nid not in agg:
                    agg[nid] = {"id": nid, "msgs_per_s": rate, "p50_ms": None, "p99_ms": None, "lag": None, "errors": None,
                                "source": "observed Kafka output; processing/error counters unavailable"}
        return list(agg.values())

    async def tick(self, now_ms: int):
        norm = self.metrics.get("normalizer", {})
        raw = int(norm.get("in_total", 0)) or int(self.metrics.get("fleetsim", {}).get("out_total", 0))
        open_inc = [i for i in self.incidents.values() if needs_attention(i) and (i["playbook"] != "SHORT_FILL" or i.get("fuel_observation"))]
        sev = {"critical": 0, "high": 0, "medium": 0, "low": 0}
        for i in open_inc:
            sev[i["severity"]] = sev.get(i["severity"], 0) + 1
        fusion = self.metrics.get("fusion-engine", {}).get("extra", {})
        total = len(self.incidents)
        caught = sum(1 for i in self.incidents.values() if i["baseline"])
        active = sum(1 for t in self.seen.values() if now_ms - t < 30_000)
        pulse = {
            "schema": "pulse.v1", "ts": self.sim.get("ts") or now_ms, "wall": now_ms, "stages": self._stages(),
            "funnel": {"raw": raw, "signals": self.signals, "incidents": total, "baseline_alerts": self.baseline},
            "active_vehicles": active, "inr_at_risk": round(sum(i["impact"] for i in open_inc)), "open_by_severity": sev,
            "e2e_ms": {"p50": round(self.e2e.pct(0.5)), "p99": round(self.e2e.pct(0.99))},
            "sim_clock": self.sim or None,
            "vs_baseline": {
                "prahari_incidents": total, "baseline_also_fired": caught, "baseline_missed": total - caught,
                "baseline_alerts": self.baseline, "baseline_noise": fusion.get("baseline_noise", 0),
                "false_alarms_suppressed": self.suppressed_baseline, "suppressed": self.suppressed,
                "median_lead_s": fusion.get("lead_median_s"),
            },
            "signals_by_type": dict(sorted(self.by_type.items(), key=lambda kv: -kv[1])[:24]),
        }
        return [("pulse", "fleet", pulse)]

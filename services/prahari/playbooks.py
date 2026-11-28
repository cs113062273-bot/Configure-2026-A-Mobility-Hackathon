"""Incident playbooks: which evidence supports which hypothesis, how strongly, what vetoes it,
how the incident is titled, priced and acted on.

Base masses are the playbook author's prior for "this evidence, at full strength, from a
perfectly reliable detector". At run time each mass is scaled by the signal's strength and by
the learned reliability alpha of (evidence type, zone), so operator feedback reshapes fusion
without touching code.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field

DIESEL_INR = 89
MIN = 60_000
HOUR = 3_600_000

OPEN_AT = 0.60
ESCALATE_AT = 0.85
SUPPRESS_FLOOR = 0.25  # an open incident whose belief collapses below this (by a veto) is resolved
NEAR_MISS = 0.40  # hypotheses that peaked here without reaching OPEN_AT are published as suppressions


def needs_attention(incident: dict) -> bool:
    return incident["status"] in ("OPEN", "UPDATED", "ESCALATED") or (
        incident["status"] == "ACKED" and (incident.get("feedback") or {}).get("verdict") == "ack"
    )


@dataclass(frozen=True)
class Playbook:
    id: str
    scope: str  # "episode": one hypothesis per stop/moving episode; "rolling": one per vehicle window
    anchors: frozenset[str]
    masses: dict[str, float]
    vetoes: dict[str, float] = field(default_factory=dict)
    veto_idle: dict[str, str] = field(default_factory=dict)  # label shown when the veto is not applied
    context_ms: int = 15 * MIN  # look-back for evidence without an episode id
    idle_ms: int = 20 * MIN  # finalise a hypothesis after this much event time without evidence
    severity: str = "high"
    life_safety: bool = False
    baseline_rules: tuple[str, ...] = ()
    baseline_label: str = ""
    auto_resolve: bool = False
    fixed_strength: dict[str, float] = field(default_factory=dict)


PLAYBOOKS: dict[str, Playbook] = {p.id: p for p in [
    Playbook(
        "FUEL_THEFT", "episode",
        anchors=frozenset({"fuel.drop_unexplained", "fuel.drop_candidate"}),
        masses={"fuel.drop_unexplained": 0.75, "fuel.drop_candidate": 0.35, "trip.unscheduled_stop": 0.30, "zone.hotspot": 0.35,
                "trip.ignition_off_dwell": 0.25, "device.tamper": 0.40, "gps.jump": 0.30},
        vetoes={"fuel.card_match": 0.90, "fuel.slosh_likely": 0.80},
        veto_idle={"fuel.card_match": "No fuel-card transaction within ±15 min", "fuel.slosh_likely": "Filtered level confirms the loss, not slosh"},
        context_ms=15 * MIN, idle_ms=20 * MIN,
        baseline_rules=("fuel_drop", "tamper"), baseline_label="fuel_drop > 20 L in 300 s",
    ),
    Playbook(
        "MICRO_SIPHON", "rolling",
        anchors=frozenset({"fuel.cumulative_loss"}),
        masses={"fuel.cumulative_loss": 0.80, "fuel.drop_unexplained": 0.25, "trip.unscheduled_stop": 0.20, "zone.hotspot": 0.25},
        vetoes={"fuel.card_match": 0.5},
        veto_idle={"fuel.card_match": "No fuel-card transactions explain the losses"},
        context_ms=8 * HOUR, idle_ms=90 * MIN,
        baseline_rules=("fuel_drop",), baseline_label="fuel_drop > 20 L in 300 s",
    ),
    Playbook(
        "SHORT_FILL", "episode",
        anchors=frozenset({"fuel.short_fill", "fuel.phantom_txn"}),
        masses={"fuel.short_fill": 0.85, "fuel.phantom_txn": 0.85, "fuel.refuel": 0.15},
        vetoes={"fuel.sensor_fault": 0.8},
        veto_idle={"fuel.sensor_fault": "Sensor residuals normal while driving, no calibration fault"},
        context_ms=20 * MIN, idle_ms=20 * MIN, severity="medium",
        baseline_label="no fuel-card data in baseline", fixed_strength={"fuel.refuel": 1.0},
    ),
    Playbook(
        "CARGO_TAMPER", "episode",
        anchors=frozenset({"load.drop_unscheduled", "event.door"}),
        masses={"load.drop_unscheduled": 0.65, "trip.route_deviation": 0.35, "event.door": 0.30, "trip.unscheduled_stop": 0.20,
                "zone.hotspot": 0.15},
        vetoes={"zone.customer": 0.9},
        veto_idle={"zone.customer": "Stop is not inside any customer, depot or drop geofence"},
        context_ms=45 * MIN, idle_ms=25 * MIN,
        baseline_label="no load or door rule in baseline",
    ),
    Playbook(
        "DRIVER_FATIGUE", "rolling",
        anchors=frozenset({"driver.fatigue_clock"}),
        masses={"driver.fatigue_clock": 0.55, "driver.night": 0.25, "driver.harsh_density": 0.40, "driver.speed_variance": 0.30,
                "driver.overspeed": 0.15},
        vetoes={"driver.rest": 0.9},
        veto_idle={"driver.rest": "No stop of 30 min or more since the shift started"},
        context_ms=2 * HOUR, idle_ms=40 * MIN, life_safety=True,
        baseline_rules=("overspeed",), baseline_label="speed > 80 km/h", auto_resolve=True,
    ),
    Playbook(
        "CRASH", "rolling",
        anchors=frozenset({"safety.crash", "safety.sos"}),
        masses={"safety.crash": 0.95, "safety.sos": 0.90, "trip.no_motion": 0.40},
        context_ms=10 * MIN, idle_ms=60 * MIN, severity="critical", life_safety=True,
        baseline_rules=("crash",), baseline_label="crash_g > 4",
    ),
    Playbook(
        "EV_THERMAL_PRECURSOR", "rolling",
        anchors=frozenset({"ev.thermal_rate", "ev.temp_abs"}),
        masses={"ev.thermal_rate": 0.75, "ev.voltage_spread": 0.40, "ev.temp_abs": 0.40},
        vetoes={"ev.fast_charge": 0.5},
        veto_idle={"ev.fast_charge": "Cohort-relative: charging and ambient heat already cancel out"},
        context_ms=20 * MIN, idle_ms=30 * MIN, severity="critical", life_safety=True,
        baseline_rules=("pack_temp",), baseline_label="pack_temp > 60 °C", auto_resolve=True,
    ),
    Playbook(
        "BREAKDOWN_RISK", "rolling",
        anchors=frozenset({"health.overheat_forecast"}),
        masses={"health.overheat_forecast": 0.60, "health.dtc": 0.50},
        context_ms=30 * MIN, idle_ms=30 * MIN, severity="medium",
        baseline_rules=("coolant",), baseline_label="coolant > 105 °C", auto_resolve=True,
    ),
    Playbook(
        "OVERLOAD", "rolling",
        anchors=frozenset({"load.overload"}),
        masses={"load.overload": 0.90},
        context_ms=5 * MIN, idle_ms=60 * MIN, severity="medium",
        baseline_label="no load rule in baseline",
    ),
]}

# Which playbooks each signal type can contribute to (anchors and context alike).
ROUTES: dict[str, list[str]] = {}
for _pb in PLAYBOOKS.values():
    for _t in list(_pb.masses) + list(_pb.vetoes):
        ROUTES.setdefault(_t, []).append(_pb.id)

# Reliability priors Beta(a, b): alpha = a / (a + b). Default Beta(8, 2) = 0.80.
PRIORS: dict[str, tuple[float, float]] = {
    "safety.crash": (39, 1), "safety.sos": (19, 1), "load.overload": (19, 1), "fuel.short_fill": (15, 2), "fuel.phantom_txn": (15, 2),
    "fuel.drop_unexplained": (17, 3), "fuel.cumulative_loss": (13, 3), "trip.unscheduled_stop": (6, 1), "zone.hotspot": (7, 2),
    "trip.ignition_off_dwell": (9, 1), "ev.temp_abs": (11, 1), "fuel.card_match": (19, 1), "fuel.slosh_likely": (9, 1),
    "trip.no_motion": (9, 1), "event.door": (7, 1), "driver.fatigue_clock": (7, 1), "driver.night": (9, 1), "health.dtc": (6, 1),
    "fuel.refuel": (12, 1),
}
DEFAULT_PRIOR = (8.0, 2.0)

SEVERITY_RANK = {"critical": 0, "high": 1, "medium": 2, "low": 3}


def fmt_inr(x: float) -> str:
    """Indian digit grouping: 1234567 -> 12,34,567."""
    s = str(int(round(x)))
    if len(s) <= 3:
        return s
    head, tail = s[:-3], s[-3:]
    parts = []
    while len(head) > 2:
        parts.insert(0, head[-2:])
        head = head[:-2]
    if head:
        parts.insert(0, head)
    return ",".join(parts + [tail])


def overload_fine(over_t: float) -> int:
    """MV Act s.194(1) as amended 2019: Rs 20,000 plus Rs 2,000 per extra tonne."""
    return 20000 + 2000 * max(1, math.ceil(over_t - 1e-9))

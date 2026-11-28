"""role name -> Stage class. One container image serves every role (PRAHARI_ROLE / --role)."""
from __future__ import annotations

import importlib

ROLES: dict[str, str] = {
    # PRAHARI custom applications (deployed as Condense apps)
    "fleetsim": "prahari.fleetsim.main:FleetSim",
    "normalizer": "prahari.stages.normalizer:Normalizer",
    "trip-state": "prahari.stages.trip_state:TripState",
    "fuel-forensics": "prahari.stages.fuel_forensics:FuelForensics",
    "driver-risk": "prahari.stages.driver_risk:DriverRisk",
    "battery-guardian": "prahari.stages.battery_guardian:BatteryGuardian",
    "health-prognostics": "prahari.stages.health_prognostics:HealthPrognostics",
    "load-watch": "prahari.stages.load_watch:LoadWatch",
    "fusion-engine": "prahari.stages.fusion:Fusion",
    "narrator": "prahari.stages.narrator:Narrator",
    "fleet-pulse": "prahari.stages.fleet_pulse:FleetPulse",
    # Pipeline utilities used locally and in the bundled Condense application
    "http-in": "prahari.stages.shims:HttpIn",
    "geofence": "prahari.stages.shims:Geofence",
    "split": "prahari.stages.shims:Split",
    "alert-safety": "prahari.stages.shims:AlertSafety",
    "alert-baseline": "prahari.stages.shims:AlertBaseline",
    "merge": "prahari.stages.shims:Merge",
    "data-utility": "prahari.stages.shims:DataUtility",
    "logger": "prahari.stages.shims:Logger",
    "http-out": "prahari.stages.shims:HttpOut",
    "mqtt-out": "prahari.stages.shims:MqttOut",
}

CUSTOM_APPS = ["fleetsim", "normalizer", "trip-state", "fuel-forensics", "driver-risk", "battery-guardian", "health-prognostics",
               "load-watch", "fusion-engine", "narrator", "fleet-pulse"]
SHIMS = [r for r in ROLES if r not in CUSTOM_APPS]


def stage_class(role: str):
    mod, cls = ROLES[role].split(":")
    return getattr(importlib.import_module(mod), cls)

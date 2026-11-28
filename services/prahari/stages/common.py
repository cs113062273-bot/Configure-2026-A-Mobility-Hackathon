"""Helpers shared by detector stages."""
from __future__ import annotations

from dataclasses import dataclass, field

from ..geo import Path

STOP_SPEED_KMH = 3.0
MOVE_SPEED_KMH = 6.0


@dataclass
class StopEpisode:
    id: str
    start_ts: int
    lat: float
    lon: float
    zones: list[str]
    last_ts: int = 0


class StopTracker:
    """Deterministic stop episodes. Every detector that uses one derives the same episode id
    from the same frames (first stationary frame), so evidence from different stages lands
    in the same fusion hypothesis without any coordination."""

    def __init__(self, vehicle_id: str) -> None:
        self.vid = vehicle_id
        self.current: StopEpisode | None = None
        self._moving_frames = 0

    def update(self, tele: dict) -> tuple[str, StopEpisode | None]:
        """Return (event, episode): event in {'start','in','end','moving'}."""
        speed = tele.get("speed_kmh", 0.0)
        ts = tele["ts"]
        if self.current is None:
            if speed < STOP_SPEED_KMH:
                self.current = StopEpisode(f"stop_{self.vid}_{ts}", ts, tele["lat"], tele["lon"], list(tele.get("zones", [])), ts)
                self._moving_frames = 0
                return "start", self.current
            return "moving", None
        if speed >= MOVE_SPEED_KMH:
            self._moving_frames += 1
            if self._moving_frames >= 1:
                ep, self.current = self.current, None
                return "end", ep
        else:
            self._moving_frames = 0
        self.current.last_ts = ts
        return "in", self.current


def signal(vehicle_id: str, ts: int, type_: str, source: str, *, value: float | None = None, unit: str = "", strength: float = 1.0,
           episode_id: str | None = None, zone: str | None = None, lat: float | None = None, lon: float | None = None,
           label: str = "", uid: str | None = None, **attrs) -> tuple[str, str, dict]:
    sid = uid or f"sig_{vehicle_id}_{type_}_{ts}"
    return ("signals", vehicle_id, {
        "schema": "signal.v1", "id": sid, "vehicle_id": vehicle_id, "ts": ts, "type": type_, "value": value, "unit": unit,
        "strength": round(max(0.0, min(1.0, strength)), 3), "episode_id": episode_id, "zone": zone, "lat": lat, "lon": lon,
        "label": label, "attrs": attrs, "source": source,
    })


@dataclass
class Dispatch:
    trip_id: str
    route_id: str
    path: Path
    stops: list[dict]
    cargo: dict | None
    permit_gvw_kg: float | None
    tank_l: float | None
    driver: dict
    cls: str
    label: str
    hint: int | None = None
    extra: dict = field(default_factory=dict)

    @classmethod
    def from_record(cls, d: dict) -> "Dispatch":
        return cls(d["trip_id"], d["route_id"], Path([tuple(c) for c in d["polyline"]]), d.get("stops") or [], d.get("cargo"),
                   d.get("permit_gvw_kg"), d.get("tank_l"), d.get("driver") or {}, d.get("cls", "HCV"), d.get("label", d["vehicle_id"]))

    def at_planned_stop(self, lat: float, lon: float) -> dict | None:
        from ..geo import haversine

        for s in self.stops:
            if haversine((lon, lat), (s["lon"], s["lat"])) <= s.get("radius_m", 500):
                return s
        return None

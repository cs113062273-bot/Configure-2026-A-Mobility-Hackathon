"""Road geometry, geofences and place labels shared by the simulator and the detectors."""
from __future__ import annotations

import json
import math
from dataclasses import dataclass
from functools import lru_cache

R = 6371000.0
LonLat = tuple[float, float]


def haversine(a: LonLat, b: LonLat) -> float:
    la1, la2 = math.radians(a[1]), math.radians(b[1])
    dla = la2 - la1
    dlo = math.radians(b[0] - a[0])
    h = math.sin(dla / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin(dlo / 2) ** 2
    return 2 * R * math.asin(min(1.0, math.sqrt(h)))


def bearing(a: LonLat, b: LonLat) -> float:
    la1, la2 = math.radians(a[1]), math.radians(b[1])
    dlo = math.radians(b[0] - a[0])
    y = math.sin(dlo) * math.cos(la2)
    x = math.cos(la1) * math.sin(la2) - math.sin(la1) * math.cos(la2) * math.cos(dlo)
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def offset(p: LonLat, east_m: float, north_m: float) -> LonLat:
    return (p[0] + east_m / (111320 * math.cos(math.radians(p[1]))), p[1] + north_m / 111320)


class Path:
    """Polyline with cumulative distance; position lookup and projection (cross-track)."""

    def __init__(self, coords: list[LonLat]) -> None:
        self.coords = [tuple(c) for c in coords]
        self.cum = [0.0]
        for i in range(1, len(self.coords)):
            self.cum.append(self.cum[-1] + haversine(self.coords[i - 1], self.coords[i]))
        self.length = self.cum[-1]

    def at(self, s: float) -> tuple[LonLat, float]:
        d = max(0.0, min(self.length, s))
        lo, hi = 0, len(self.cum) - 1
        while hi - lo > 1:
            mid = (lo + hi) >> 1
            if self.cum[mid] <= d:
                lo = mid
            else:
                hi = mid
        a, b = self.coords[lo], self.coords[hi]
        seg = (self.cum[hi] - self.cum[lo]) or 1.0
        t = (d - self.cum[lo]) / seg
        return (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t), bearing(a, b)

    def project(self, p: LonLat, hint: int | None = None, window: int = 25) -> tuple[float, float, int]:
        """Return (distance along path m, cross-track distance m, segment index)."""
        k = math.cos(math.radians(p[1])) * 111320
        n = len(self.coords) - 1
        rng = range(n) if hint is None else range(max(0, hint - window), min(n, hint + window))
        best = (float("inf"), 0.0, 0)
        px, py = p[0] * k, p[1] * 111320
        for i in rng:
            ax, ay = self.coords[i][0] * k, self.coords[i][1] * 111320
            bx, by = self.coords[i + 1][0] * k, self.coords[i + 1][1] * 111320
            dx, dy = bx - ax, by - ay
            L2 = dx * dx + dy * dy or 1.0
            t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / L2))
            cx, cy = ax + t * dx, ay + t * dy
            d = math.hypot(px - cx, py - cy)
            if d < best[0]:
                best = (d, self.cum[i] + t * (self.cum[i + 1] - self.cum[i]), i)
        if hint is not None and best[0] > 3000:
            return self.project(p, None)
        return best[1], best[0], best[2]


@dataclass(frozen=True)
class Zone:
    id: str
    kind: str  # depot | pump | hotspot | rough | customer | hospital | service
    name: str
    center: LonLat
    radius_m: float

    def contains(self, p: LonLat) -> bool:
        return haversine(p, self.center) <= self.radius_m


@dataclass
class Route:
    id: str
    road: str
    name: str
    kind: str
    path: Path

    @property
    def origin(self) -> str:
        return self.name.split(" → ")[0]

    @property
    def destination(self) -> str:
        return self.name.split(" → ")[-1]


class Geo:
    def __init__(self, data: dict) -> None:
        self.attribution = data.get("attribution", "")
        self.routes = {r["id"]: Route(r["id"], r["road"], r["name"], r["kind"], Path(r["coords"])) for r in data["routes"]}
        self.zones = [Zone(z["id"], z["kind"], z["name"], tuple(z["center"]), z["radius_m"]) for z in data["zones"]]
        self.zone_by_id = {z.id: z for z in self.zones}

    def zones_at(self, p: LonLat) -> list[Zone]:
        return [z for z in self.zones if z.contains(p)]

    def zones_of_kind(self, kind: str) -> list[Zone]:
        return [z for z in self.zones if z.kind == kind]

    def nearest(self, p: LonLat, kind: str) -> tuple[Zone, float]:
        best = min(self.zones_of_kind(kind), key=lambda z: haversine(p, z.center))
        return best, haversine(p, best.center)

    def route_of_zone(self, zone: Zone) -> Route:
        return min(self.routes.values(), key=lambda r: r.path.project(zone.center)[1])

    def place(self, p: LonLat, route_id: str | None = None) -> str:
        """Operator-facing place label: a zone name, or an NH milestone, or a city area."""
        inside = self.zones_at(p)
        if inside:
            return inside[0].name
        rt = self.routes.get(route_id or "")
        if rt is None:
            rt = min(self.routes.values(), key=lambda r: r.path.project(p)[1])
        s, xt, _ = rt.path.project(p)
        if rt.kind == "city":
            return f"{rt.origin if s < rt.path.length / 2 else rt.destination} area"
        if xt > 1500:
            return f"{xt / 1000:.1f} km off {rt.road} near km {round(s / 1000)} from {rt.origin}"
        return f"{rt.road} · km {round(s / 1000)} from {rt.origin}"


@lru_cache(maxsize=4)
def load_geo(path: str) -> Geo:
    with open(path, encoding="utf-8") as f:
        return Geo(json.load(f))

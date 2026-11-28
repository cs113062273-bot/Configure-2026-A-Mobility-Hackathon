"""health-prognostics: forecast overheating before it happens; decode J1939 DTCs.

Coolant: least-squares slopes over a 10-min and a 3-min window. Normal warm-up after a stop
is a first-order approach to an asymptote below 105 degC, so its slope decays quickly; a
failing fan or a leak produces a sustained ramp. Evidence needs the recent slope above
0.25 degC/min *and* at least 70% of the long-window slope (not decelerating); the time to
105 degC is then (105 - T) / recent slope. A forecast under 25 min becomes evidence, with
strength growing as the ETA shrinks.
"""
from __future__ import annotations

from ..bus import Record
from ..runtime import Out, Stage
from ..stats import WindowRegression
from .common import signal

LIMIT_C = 105.0
DTC = {
    977: ("Fan clutch not responding", 2),
    100: ("Engine oil pressure low", 3),
    110: ("Coolant temperature high", 2),
    168: ("Battery voltage low", 1),
    190: ("Engine speed sensor erratic", 2),
}


class HealthPrognostics(Stage):
    name = "health-prognostics"
    inputs = ["ice.telemetry", "evt.stream"]

    async def setup(self) -> None:
        self.reg: dict[str, WindowRegression] = {}
        self.recent: dict[str, WindowRegression] = {}
        self.last: dict[str, tuple[int, float]] = {}
        self.forecasts = 0

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        vid, ts = v["vehicle_id"], v["ts"]
        if topic == "evt.stream":
            if v["kind"] != "dtc":
                return None
            d = v.get("detail", {})
            label, sev = DTC.get(d.get("spn"), (d.get("label", "Unknown fault"), 1))
            return [signal(vid, ts, "health.dtc", self.name, value=d.get("spn"), strength=sev / 3, lat=v.get("lat"), lon=v.get("lon"),
                           label=f"J1939 SPN {d.get('spn')} FMI {d.get('fmi')}: {label}", spn=d.get("spn"), fmi=d.get("fmi"), severity=sev)]
        c = v.get("coolant_c")
        if c is None:
            return None
        r = self.reg.setdefault(vid, WindowRegression(600))
        rr = self.recent.setdefault(vid, WindowRegression(180))
        r.add(ts / 1000, c)
        rr.add(ts / 1000, c)
        if r.span() < 360:
            return None
        long_slope = r.slope() * 60  # degC / min
        slope = rr.slope() * 60
        if slope <= 0.25 or slope < 0.7 * long_slope or c >= LIMIT_C:
            return None
        # A flat interval followed by ordinary warm-up can pass the long/recent test.
        # Compare adjacent one-minute slopes as well: exponential warm-up decelerates;
        # a cooling-system failure sustains or accelerates across successive windows.
        now_s = ts / 1000
        windows = [[p for p in rr.pts if now_s - (i + 1) * 60 <= p[0] <= now_s - i * 60] for i in range(3)]
        if any(len(w) < 3 or w[-1][0] - w[0][0] < 35 for w in windows):
            return None
        newest, middle, oldest = [WindowRegression.slope_of(w) * 60 for w in windows]
        if min(newest, middle, oldest) < 0.15 or newest < 0.8 * middle or middle < 0.8 * oldest:
            return None
        eta = (LIMIT_C - c) / slope
        if eta >= 25:
            return None
        s = min(1.0, 0.3 + (25 - eta) / 22)
        last = self.last.get(vid)
        if last and s < last[1] + 0.1 and ts - last[0] < 300_000:
            return None
        self.last[vid] = (ts, s)
        self.forecasts += 1
        out: list[Out] = [signal(vid, ts, "health.overheat_forecast", self.name, value=round(eta, 1), unit="min", strength=s, lat=v["lat"], lon=v["lon"],
                                 label=f"Coolant +{slope:.2f} °C/min → {LIMIT_C:.0f} °C in ~{eta:.0f} min", slope=round(slope, 3), coolant_c=c)]
        return out

    def extra_metrics(self) -> dict:
        return {"forecasts": self.forecasts}

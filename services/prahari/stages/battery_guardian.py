"""battery-guardian: fleet-cohort-relative anomaly detection on EV packs.

Each pack is compared, in real time, with packs in the same operating state right now:
cohort = (charging | driving | parked) x ambient bucket (3 degC). Per cohort and feature we
keep rolling median/MAD and score robust z = (x - median) / (1.4826 * MAD). Ambient and duty
cycle move the whole cohort together, so they cancel out without any per-pack training.

Features over a 3-min window: the hottest module's heating rate *minus the median rate of
the same pack* (least squares), module temperature spread, cell-group voltage spread.
The differential rate matters: warm-up after a stop, a hill or a fast charge heats every
module of a pack together and cancels out; an internal short heats one module ahead of its
neighbours. Evidence needs both a robust z > 4 and an absolute floor, so a quiet cohort
cannot turn noise into an alarm.
"""
from __future__ import annotations

import statistics
from collections import defaultdict, deque

from ..bus import Record
from ..runtime import Out, Stage
from ..stats import RollingRobust
from .common import signal

WINDOW_MS = 180_000


class Pack:
    def __init__(self, vid: str) -> None:
        self.vid = vid
        self.hist: deque = deque()  # (ts, temps)
        self.last_emit: dict[str, tuple[int, float]] = {}
        self.state = ""
        self.state_since = 0


def slope(points: list[tuple[float, float]]) -> float:
    n = len(points)
    if n < 3:
        return 0.0
    mt = sum(p[0] for p in points) / n
    my = sum(p[1] for p in points) / n
    sxx = sum((p[0] - mt) ** 2 for p in points)
    return 0.0 if sxx == 0 else sum((p[0] - mt) * (p[1] - my) for p in points) / sxx


class BatteryGuardian(Stage):
    name = "battery-guardian"
    inputs = ["ev.bms"]

    async def setup(self) -> None:
        self.packs: dict[str, Pack] = {}
        self.cohorts: dict[tuple, dict[str, RollingRobust]] = defaultdict(lambda: {k: RollingRobust(400) for k in ("rate", "spread", "dv")})
        self.members: dict[tuple, dict[str, int]] = defaultdict(dict)
        self.flags = 0

    def _emit(self, pack: Pack, kind: str, ts: int, strength: float) -> bool:
        last = pack.last_emit.get(kind)
        if last is None or strength >= last[1] + 0.1 or ts - last[0] > 120_000:
            pack.last_emit[kind] = (ts, strength)
            return True
        return False

    async def handle(self, topic: str, rec: Record):
        b = rec.value
        vid, ts = b["vehicle_id"], b["ts"]
        temps, mv = b["module_temp_c"], b["cell_group_mv"]
        pack = self.packs.setdefault(vid, Pack(vid))
        pack.hist.append((ts, temps))
        while pack.hist and ts - pack.hist[0][0] > WINDOW_MS:
            pack.hist.popleft()
        if len(pack.hist) < 4:
            return None
        rates = [slope([((t - pack.hist[0][0]) / 60000, tt[i]) for t, tt in pack.hist]) for i in range(16)]
        hot = max(range(16), key=lambda i: rates[i])
        rate = rates[hot] - statistics.median(rates)  # differential: this module vs the rest of its pack
        spread = max(temps) - min(temps)
        dv = max(mv) - min(mv)
        state = "charging" if b.get("charging") else ("driving" if abs(b.get("pack_a", 0)) > 5 else "parked")
        if state != pack.state:
            pack.state, pack.state_since = state, ts
        settled = ts - pack.state_since >= WINDOW_MS  # a state change (e.g. charger plugged in) is not an anomaly
        ckey = (state, int(b.get("ambient_c", 25) // 3))
        cohort = self.cohorts[ckey]
        members = self.members[ckey]
        members[vid] = ts
        n_packs = sum(1 for t in members.values() if ts - t <= 600_000)
        z_rate = cohort["rate"].z(rate, 0.05) if settled and len(cohort["rate"]) >= 15 else 0.0
        z_spread = cohort["spread"].z(spread, 0.3) if settled and len(cohort["spread"]) >= 15 else 0.0
        z_dv = cohort["dv"].z(dv, 3.0) if len(cohort["dv"]) >= 15 else 0.0
        outs: list[Out] = []
        flagged = False
        if z_rate > 4 and rate > 0.4:
            flagged = True
            s = min(1.0, 0.35 + rate / 3 + max(0.0, z_rate - 4) / 20)
            if self._emit(pack, "rate", ts, s):
                med = cohort["rate"].stats()[0]
                outs.append(signal(vid, ts, "ev.thermal_rate", self.name, value=round(rate, 2), unit="°C/min", strength=s,
                                   label=f"Module {hot + 1} heating {rate:.1f} °C/min faster than the rest of its pack (robust z {z_rate:.1f} vs {n_packs} {state} packs)",
                                   module=hot + 1, z=round(z_rate, 1), cohort_median=round(med, 3), cohort_n=n_packs, cohort_state=state, abs_rate=round(rates[hot], 2),
                                   module_c=round(temps[hot], 1)))
        if z_dv > 4 and dv > 40:
            flagged = True
            s = min(1.0, dv / 90)
            if self._emit(pack, "dv", ts, s):
                outs.append(signal(vid, ts, "ev.voltage_spread", self.name, value=dv, unit="mV", strength=s,
                                   label=f"Cell-group spread {dv} mV (z {z_dv:.1f})", z=round(z_dv, 1)))
        tmax = max(temps)
        if tmax > 50:
            flagged = True
            s = min(1.0, (tmax - 45) / 15)
            if self._emit(pack, "abs", ts, s):
                outs.append(signal(vid, ts, "ev.temp_abs", self.name, value=round(tmax, 1), unit="°C", strength=s,
                                   label=f"Module {temps.index(tmax) + 1} at {tmax:.1f} °C", spread_z=round(z_spread, 1)))
        if not flagged and settled:
            # Only healthy, settled packs teach the cohort what normal looks like.
            cohort["rate"].add(rate)
            cohort["spread"].add(spread)
            cohort["dv"].add(dv)
        elif flagged:
            self.flags += 1
        return outs

    def extra_metrics(self) -> dict:
        return {"packs": len(self.packs), "cohorts": len(self.cohorts), "flags": self.flags}

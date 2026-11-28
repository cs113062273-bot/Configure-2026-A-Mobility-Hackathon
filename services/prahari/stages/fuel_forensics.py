"""fuel-forensics: separate real fuel loss from sensor slosh, measure refuels.

Moving: a 1-D Kalman filter tracks true fuel. Prediction uses a burn model (distance and
idle terms); measurement noise R grows with longitudinal acceleration and on rough road
sections, so slosh barely moves the estimate. When the raw sensor shows a large short-term
drop that the filtered level does not confirm, the stage emits `fuel.drop_candidate`
together with the `fuel.slosh_likely` veto; if the filtered level confirms it, the loss is
real (`fuel.drop_unexplained`, at_stop=false).

Stationary: within a stop episode the sensor is calm, so the level is the median of the
last three readings. drop = level at stop start - level now - idle burn while ignition was
on. Rises >= 15 L are refuels (published to `sig.refuel` for the Merge with fuel cards).

Micro-siphoning: per-stop unexplained drops >= 6 L accumulate over 8 h; >= 25 L across at
least two stops raises `fuel.cumulative_loss` even though no single drop crosses the
20-30 L floor of conventional sensor alerts.
"""
from __future__ import annotations

import statistics
from collections import deque

from ..bus import Record
from ..runtime import Out, Stage
from .common import StopTracker, signal

IDLE_LPH = 2.5
DROP_MIN_L = 6.0
REFUEL_MIN_L = 15.0
CUM_WINDOW_MS = 8 * 3600 * 1000
CUM_MIN_L = 25.0
FUEL_WINDOW_MS = 300_000
CANDIDATE_COOLDOWN_MS = 600_000
OBSERVATION_GAP_MS = 180_000


def strength_for_litres(litres: float) -> float:
    return min(1.0, (max(0.0, litres) / 35.0) ** 0.8)


class FuelState:
    def __init__(self, vid: str) -> None:
        self.vid = vid
        self.x: float | None = None
        self.P = 4.0
        self.last_ts = 0
        self.stops = StopTracker(vid)
        self.level0 = 0.0
        self.readings: list[float] = []
        self.ign_on_s = 0.0
        self.emitted_drop = 0.0
        self.max_rise = 0.0
        self.stop_zones: list[str] = []
        self.stop_partial = False
        self.window: deque = deque()  # (ts, raw, filtered, cumulative predicted burn) while moving
        self.last_candidate = 0
        self.moving_drop: tuple[int, float] | None = None
        self.cum: deque = deque()  # (ts, litres, episode)
        self.cum_emitted_n = 0


class FuelForensics(Stage):
    name = "fuel-forensics"
    inputs = ["ice.telemetry"]

    async def setup(self) -> None:
        self.v: dict[str, FuelState] = {}
        self.counts = {"drops": 0, "refuels": 0, "slosh": 0}

    async def handle(self, topic: str, rec: Record):
        t = rec.value
        if "fuel_l" not in t:
            return None
        vid, ts, z = t["vehicle_id"], t["ts"], float(t["fuel_l"])
        st = self.v.get(vid)
        if st is None:
            st = self.v[vid] = FuelState(vid)
        if st.last_ts and ts <= st.last_ts:
            return None
        elapsed_ms = ts - st.last_ts if st.last_ts else 0
        outs: list[Out] = []
        observation_gap = elapsed_ms > OBSERVATION_GAP_MS
        if observation_gap:
            # There is no evidence about fuel entering or leaving while the sensor was offline.
            prior = st.stops.current
            if prior and (st.max_rise >= REFUEL_MIN_L or any(z.startswith("PUMP") for z in st.stop_zones)):
                outs.append(self._refuel_record(vid, ts, prior, st, st.max_rise, complete=False))
            st.stops = StopTracker(vid)
            st.window.clear()
            st.moving_drop = None
            st.x, st.P = None, 4.0
            elapsed_ms = 0
        dt = elapsed_ms / 1000
        st.last_ts = ts
        ev, ep = st.stops.update(t)
        speed = t.get("speed_kmh", 0.0)
        rough = any(zz.startswith("ROUGH") for zz in t.get("zones", []))

        if st.x is None:
            st.x = z

        if ev == "start":
            st.level0 = st.x
            st.readings = [z]
            st.ign_on_s = 0.0
            st.emitted_drop = 0.0
            st.max_rise = 0.0
            st.stop_zones = list(t.get("zones", []))
            st.stop_partial = observation_gap
        elif ev == "in" and ep is not None:
            if st.level0 == 0 and st.x > 0:
                st.level0 = st.x  # Repair the initial parked episode in an older checkpoint.
            st.readings.append(z)
            del st.readings[:-3]
            if t.get("ign"):
                st.ign_on_s += dt
            level = statistics.median(st.readings)
            drop = st.level0 - level - IDLE_LPH * st.ign_on_s / 3600
            st.max_rise = max(st.max_rise, level - st.level0)
            if st.max_rise < REFUEL_MIN_L and drop >= DROP_MIN_L and drop >= st.emitted_drop + 4:
                st.emitted_drop = drop
                self.counts["drops"] += 1
                outs.append(signal(vid, ts, "fuel.drop_unexplained", self.name, value=round(drop, 1), unit="L", strength=strength_for_litres(drop),
                                   episode_id=ep.id, lat=ep.lat, lon=ep.lon, label=f"Fuel fell {drop:.1f} L while stopped" + (" with the engine off" if not t.get("ign") else ""),
                                   uid=f"sig_{ep.id}_drop", at_stop=True, ign=bool(t.get("ign")), level_before=round(st.level0, 1), level_now=round(level, 1)))
        elif ev == "end" and ep is not None:
            level = statistics.median(st.readings[-3:]) if st.readings else z
            pump = next((zz for zz in st.stop_zones if zz.startswith("PUMP")), None)
            # The first departure frame is the last observed level of the fill.
            # A trailing median lags a rising tank when telemetry arrives slowly.
            rise = max(st.max_rise, z - st.level0) if st.max_rise >= REFUEL_MIN_L or pump else st.max_rise
            partial = getattr(st, "stop_partial", False)
            if rise >= REFUEL_MIN_L or (partial and pump):
                self.counts["refuels"] += 1
                outs.append(self._refuel_record(vid, ts, ep, st, rise, complete=not partial))
                if not partial:
                    level = st.level0 + rise
                    outs.append(signal(vid, ts, "fuel.refuel", self.name, value=round(rise, 1), unit="L", strength=0.0, episode_id=ep.id,
                                       lat=ep.lat, lon=ep.lon, label=f"Refuel measured: +{rise:.0f} L", uid=f"sig_{ep.id}_refuel", pump_zone=pump))
            else:
                final = st.level0 - level - IDLE_LPH * st.ign_on_s / 3600
                if final >= DROP_MIN_L:
                    if final > st.emitted_drop + 0.8:
                        outs.append(signal(vid, ts, "fuel.drop_unexplained", self.name, value=round(final, 1), unit="L", strength=strength_for_litres(final),
                                           episode_id=ep.id, lat=ep.lat, lon=ep.lon, label=f"Fuel fell {final:.1f} L during the stop",
                                           uid=f"sig_{ep.id}_drop", at_stop=True, level_before=round(st.level0, 1), level_now=round(level, 1)))
                    st.cum.append((ts, final, ep.id))
                    outs.extend(self._cumulative(st, ts, ep.lat, ep.lon))
            st.x, st.P = level, 1.0
            st.window.clear()
            st.moving_drop = None
        elif ev == "moving":
            # Kalman predict + update
            km = speed * dt / 3600
            burn = (0.31 + 0.00004 * (speed - 50) ** 2) * km if speed > 3 else (IDLE_LPH * dt / 3600 if t.get("ign") else 0.0)
            st.x -= burn
            st.P += 0.0005 * dt + (0.1 * burn) ** 2
            a = abs(t.get("accel_g", {}).get("lon", 0.0)) * 9.81
            sigma = 0.6 + 3.0 * a + (5.0 if rough else 0.0)
            R = sigma * sigma / (1 - 0.85 ** 2)
            K = st.P / (st.P + R)
            st.x += K * (z - st.x)
            st.P *= 1 - K
            if st.window and len(st.window[-1]) == 3:
                # Old checkpoints contain the fuel samples without interval burn.
                st.window.clear()
            burn_total = st.window[-1][3] + burn if st.window else 0.0
            st.window.append((ts, z, st.x, burn_total))
            while st.window and ts - st.window[0][0] > FUEL_WINDOW_MS:
                st.window.popleft()
            outs.extend(self._moving_check(st, t))
        return outs

    def _refuel_record(self, vid, ts, episode, state, rise, *, complete):
        pump = next((zone for zone in state.stop_zones if zone.startswith("PUMP")), None)
        return ("sig.refuel", vid, {"schema": "refuel.v1", "id": f"ref_{episode.id}", "ts": ts,
                "vehicle_id": vid, "episode_id": episode.id, "litres": round(rise, 1), "observation_complete": complete,
                "start_ts": episode.start_ts, "end_ts": ts, "lat": episode.lat, "lon": episode.lon, "pump_zone": pump})

    def _moving_check(self, st: FuelState, t: dict) -> list[Out]:
        ts = t["ts"]
        if len(st.window) < 4:
            return []
        zmax = max(w[1] for w in st.window)
        raw_drop = zmax - t["fuel_l"]
        if raw_drop < 15:
            if raw_drop < 10:
                st.moving_drop = None
            return []
        _, _, x_then, burn_then = st.window[0]
        kalman_drop = x_then - st.x - (st.window[-1][3] - burn_then)
        confirmed = getattr(st, "moving_drop", None)
        if kalman_drop >= 8:
            start = ts
            if confirmed:
                start = confirmed[0]
                if kalman_drop < confirmed[1] + 4:
                    return []
            st.moving_drop = (start, kalman_drop)
            ep = f"move_{st.vid}_{start}"
            self.counts["drops"] += 1
            return [signal(st.vid, ts, "fuel.drop_unexplained", self.name, value=round(kalman_drop, 1), unit="L", strength=strength_for_litres(kalman_drop),
                           episode_id=ep, uid=f"sig_{ep}_drop", lat=t["lat"], lon=t["lon"], label=f"Fuel fell {kalman_drop:.1f} L while moving", at_stop=False)]
        if ts - st.last_candidate < CANDIDATE_COOLDOWN_MS or confirmed:
            return []
        st.last_candidate = ts
        ep = f"move_{st.vid}_{ts}"
        resid = [raw - filtered for _, raw, filtered, _ in st.window]
        sd = statistics.pstdev(resid) if len(resid) > 1 else 0.0
        self.counts["slosh"] += 1
        return [
            signal(st.vid, ts, "fuel.drop_candidate", self.name, value=round(raw_drop, 1), unit="L", strength=min(1.0, raw_drop / 35), episode_id=ep,
                   lat=t["lat"], lon=t["lon"], label=f"Sensor fell {raw_drop:.0f} L in 5 min while moving", uid=f"sig_{ep}_cand"),
            signal(st.vid, ts, "fuel.slosh_likely", self.name, value=round(sd, 1), unit="L", strength=min(1.0, 0.5 + sd / 12), episode_id=ep,
                   lat=t["lat"], lon=t["lon"], label=f"Filtered level steady (−{max(0.0, kalman_drop):.1f} L); sensor swing ±{sd:.0f} L is slosh",
                   uid=f"sig_{ep}_slosh", kalman_drop=round(kalman_drop, 1), rough=any(z.startswith("ROUGH") for z in t.get("zones", []))),
        ]

    def _cumulative(self, st: FuelState, ts: int, lat: float, lon: float) -> list[Out]:
        while st.cum and ts - st.cum[0][0] > CUM_WINDOW_MS:
            st.cum.popleft()
            st.cum_emitted_n = max(0, st.cum_emitted_n - 1)
        total = sum(c[1] for c in st.cum)
        n = len(st.cum)
        if total >= CUM_MIN_L and n >= 2 and n > st.cum_emitted_n:
            st.cum_emitted_n = n
            hours = (ts - st.cum[0][0]) / 3.6e6
            return [signal(st.vid, ts, "fuel.cumulative_loss", self.name, value=round(total, 1), unit="L", strength=min(1.0, total / 40),
                           lat=lat, lon=lon, label=f"{total:.1f} L lost over {n} stops in {max(hours, 0.1):.1f} h",
                           uid=f"sig_{st.vid}_cum_{st.cum[0][0]}_{n}", n=n, drops=[round(c[1], 1) for c in st.cum],
                           episodes=[c[2] for c in st.cum], hours=round(hours, 2),
                           stops=[{"ended_at": ended, "loss_l": round(loss, 1), "episode_id": episode}
                                  for ended, loss, episode in st.cum])]
        return []

    def extra_metrics(self) -> dict:
        return dict(self.counts)

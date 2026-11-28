"""prahari-fleetsim: custom INPUT connector.

Publishes raw.telemetry / raw.bms / raw.events, POSTs fuel-card transactions and trip
dispatches to the Condense HTTP input connectors (or produces them directly when no URL
is configured), consumes ctl.scenario and acknowledges on ctl.acks.

Time: the simulation clock starts at wall time and runs SIM_SPEED times faster. Each
wall tick (1/SIM_HZ s) advances every vehicle by SIM_SPEED/SIM_HZ simulated seconds and
emits one frame per vehicle. Event time (`ts`) is simulation time; lineage stamps are wall.
"""
from __future__ import annotations

import asyncio
import os
import random
import time

from ..bus import Record
from ..config import env, env_float, env_int
from ..runtime import Out, Stage
from .model import Fleet
from .scenarios import SCENARIOS, NoCandidate, Scenario

AUTOPILOT_ORDER = [
    "siphon-dhaba", "overheat-forecast", "fatigue", "short-fill", "thermal-precursor", "slosh-rough-road",
    "cargo-tamper", "micro-siphon", "overload", "legit-refuel", "crash", "gps-tamper",
]


class FleetSim(Stage):
    name = "fleetsim"
    inputs = ["ctl.scenario"]

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        self.speed = env_float("SIM_SPEED", default=20.0)
        self.hz = env_float("SIM_HZ", default=1.0)
        self.tick_s = 1.0 / self.hz
        self.fleet = Fleet(self.geo, seed=env_int("SIM_SEED", default=2026), start_ms=int(time.time() * 1000))
        self.active: list[Scenario] = []
        self.http_urls = {"fuelcard": env("FUELCARD_HTTP_URL"), "dispatch": env("DISPATCH_HTTP_URL")}
        self.autopilot_s = env_float("SIM_AUTOPILOT_S", default=0.0)
        self._next_auto = time.time() + 8
        self._auto_i = 0
        self._session = None
        self._http_tasks = set()
        self._http_semaphore = asyncio.Semaphore(8)
        self._last_wall = time.time()
        self.sent = {"fuelcard": 0, "dispatch": 0}

    async def setup(self) -> None:
        if any(self.http_urls.values()):
            import aiohttp

            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5))
        self.log.info("fleetsim: %d vehicles, speed %.0fx, %.1f Hz, autopilot %ss", len(self.fleet.vehicles), self.speed, self.hz, self.autopilot_s or "off")

    async def after_restore(self, restored: bool) -> None:
        if self.cfg.bus == "kafka":
            clock = await self.ctx.bus.latest(self.t("sim.clock"), "clock")
            latest_ts = clock.get("ts", 0) if clock else 0
            if latest_ts > self.fleet.t_ms:
                previous_ts = self.fleet.t_ms
                if restored:
                    # Independent consumers can have processed frames after the last source checkpoint.
                    while self.fleet.t_ms < latest_ts:
                        dt_s = min(5_000, latest_ts - self.fleet.t_ms) / 1000
                        self.advance(dt_s)
                        self.fleet.outbox_http.clear()
                else:
                    self.fleet = Fleet(self.geo, seed=env_int("SIM_SEED", default=2026), start_ms=latest_ts)
                self.log.info("resumed simulation time at published clock %s (snapshot time %s)", latest_ts, previous_ts)
        if not restored:
            self.fleet.outbox_http.extend(("dispatch", d) for d in self.fleet.dispatches())
        self._last_wall = time.time()

    def start_scenario(self, sid: str, vehicle_id: str | None = None, request_id: str | None = None) -> Out | None:
        cls = SCENARIOS.get(sid)
        if cls is None:
            self.log.warning("unknown scenario %s", sid)
            return None
        try:
            sc = cls(self.fleet, vehicle_id)
        except NoCandidate:
            self.log.warning("no vehicle available for %s", sid)
            return ("ctl.acks", sid, {"schema": "scenario_ack.v1", "ts": self.fleet.t_ms, "scenario": sid, "vehicle_id": None, "ok": False, "request_id": request_id})
        sc.request_id = request_id
        self.active.append(sc)
        return ("ctl.acks", sc.v.id, {
            "schema": "scenario_ack.v1", "ts": self.fleet.t_ms, "scenario": sid, "vehicle_id": sc.v.id, "label": sc.v.label,
            "ok": True, "expected_sim_s": sc.expected_sim_s, "expected_wall_s": round(sc.expected_sim_s / self.speed, 1), "request_id": request_id,
        })

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        if v.get("schema") == "scenario.v1":
            request_id = v.get("request_id")
            out = self.start_scenario(v.get("scenario", ""), v.get("vehicle_id"), request_id if isinstance(request_id, str) else None)
            return [out] if out else None
        return None

    async def _post(self, kind: str, payload: dict) -> None:
        url = self.http_urls.get(kind)
        async with self._http_semaphore:
            for attempt in range(5):
                try:
                    async with self._session.post(url, json=payload) as r:
                        r.raise_for_status()
                        self.sent[kind] += 1
                        return
                except Exception:
                    await asyncio.sleep(.2 * 2**attempt)
            # Durable failure evidence, including the original payload for re-drive.
            await self.ctx.bus.produce(self.t("dlq"), payload["vehicle_id"], {
                "schema": "dlq.v1", "ts": payload["ts"], "origin": self.name, "reason": f"HTTP {kind} exhausted retries", "record": payload})

    def advance(self, dt_s: float) -> list[Out]:
        outs: list[Out] = self.fleet.step(dt_s)
        for sc in list(self.active):
            if sc.update():
                sc.finish()
                self.active.remove(sc)
                if request_id := getattr(sc, "request_id", None):
                    outs.append(("ctl.acks", sc.v.id, {
                        "schema": "scenario_ack.v1", "ts": round(sc.t0 * 1000),
                        "scenario": sc.id, "vehicle_id": sc.v.id, "label": sc.v.label, "ok": True,
                        "request_id": request_id, "finished_at": self.fleet.t_ms,
                        "expected_sim_s": sc.expected_sim_s, "expected_wall_s": round(sc.expected_sim_s / self.speed, 1),
                    }))
        return outs

    async def tick(self, now_ms: int):
        wall = time.time()
        dt_wall = min(5.0, wall - self._last_wall) or self.tick_s
        self._last_wall = wall
        outs = self.advance(dt_wall * self.speed)
        if self.autopilot_s and wall >= self._next_auto:
            self._next_auto = wall + self.autopilot_s * random.uniform(0.8, 1.2)
            sid = AUTOPILOT_ORDER[self._auto_i % len(AUTOPILOT_ORDER)]
            self._auto_i += 1
            ack = self.start_scenario(sid)
            if ack:
                outs.append(ack)
        for kind, payload in self.fleet.outbox_http:
            if self.http_urls.get(kind) and self._session:
                task = asyncio.create_task(self._post(kind, payload))
                self._http_tasks.add(task)
                task.add_done_callback(self._http_tasks.discard)
            else:
                outs.append(("raw.fuelcard" if kind == "fuelcard" else "raw.dispatch", payload["vehicle_id"], payload))
                self.sent[kind] += 1
        self.fleet.outbox_http.clear()
        outs.append(("sim.clock", "clock", {"schema": "sim_clock.v1", "ts": self.fleet.t_ms, "wall": int(wall * 1000), "speed": self.speed}))
        return outs

    async def close(self):
        if self._http_tasks:
            await asyncio.gather(*self._http_tasks, return_exceptions=True)
        if self._session:
            await self._session.close()

    async def before_checkpoint(self):
        if self._http_tasks:
            await asyncio.gather(*self._http_tasks)

    def extra_metrics(self) -> dict:
        return {"vehicles": len(self.fleet.vehicles), "active_scenarios": [s.id for s in self.active], "sim_ts": self.fleet.t_ms, "speed": self.speed, **{f"sent_{k}": n for k, n in self.sent.items()}}


STAGE = FleetSim

"""Stage runtime: the loop every PRAHARI custom app (and local shim) runs.

A stage declares logical input topics and implements `handle()` and optionally `tick()`.
The runtime resolves physical team-prefixed topics, consumes, stamps lineage
(`_ln`: [stage, wall_ms] pairs), produces outputs, routes failures to the DLQ, publishes
per-stage metrics once a second to `metrics`, and optionally serves /healthz and /metrics
for Condense's "Expose HTTP server" toggle.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
import traceback
from dataclasses import dataclass, field
from typing import Callable, Iterable

from .bus import Bus, Record, make_bus
from .config import Config
from .geo import Geo, load_geo
from .stats import Reservoir

Out = tuple[str, "str | None", dict]
MAX_LINEAGE = 16


def wall_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class Ctx:
    cfg: Config
    bus: Bus
    geo: Geo
    log: logging.Logger
    clock: Callable[[], float] = field(default=time.time)  # wall seconds; the offline harness swaps in a virtual clock


class Stage:
    name = "stage"
    inputs: list[str] = []
    start = "earliest"
    tick_s: float | None = None

    def __init__(self, ctx: Ctx) -> None:
        self.ctx = ctx
        self.cfg = ctx.cfg
        self.geo = ctx.geo
        self.log = ctx.log

    def t(self, logical: str) -> str:
        return self.cfg.stream(logical)

    async def setup(self) -> None:
        return None

    async def after_restore(self, restored: bool) -> None:
        return None

    async def close(self) -> None:
        return None

    async def before_checkpoint(self) -> None:
        return None

    async def handle(self, topic: str, rec: Record) -> Iterable[Out] | None:
        return None

    async def tick(self, now_ms: int) -> Iterable[Out] | None:
        return None

    def extra_metrics(self) -> dict:
        return {}


class Runner:
    def __init__(self, stage: Stage) -> None:
        self.stage = stage
        self.bus = stage.ctx.bus
        self.cfg = stage.cfg
        self.in_count = 0
        self.out_count = 0
        self.in_total = 0
        self.out_total = 0
        self.errors = 0
        self.proc = Reservoir(256)
        self.lag_ms = 0.0
        self.started = time.time()
        self.lock = asyncio.Lock()
        self.positions: dict[tuple[str, int], int] = {}
        self.checkpoint_count = 0
        self.checkpoint_bytes = 0
        self.checkpoint_enabled = False
        self.checkpoint_bank = 0
        self.checkpoint_generation = 0
        self.ready = False
        self.tasks: list[asyncio.Task] = []
        self.web_runner = None

    def _stamp(self, value: dict, parent: Record | None) -> dict:
        ln = value.get("_ln")
        if ln is None:
            ln = list(parent.value.get("_ln", [])) if parent is not None else []
        ln = ln[-(MAX_LINEAGE - 1):] + [[self.stage.name, wall_ms()]]
        value["_ln"] = ln
        return value

    async def emit(self, outs: Iterable[Out] | None, parent: Record | None) -> None:
        if not outs:
            return
        items = self._items(outs, parent)
        if items:
            await self.bus.produce_many(items)
            self.out_count += len(items)
            self.out_total += len(items)

    def _items(self, outs, parent):
        return [(self.cfg.stream(t), k, self._stamp(v, parent)) for t, k, v in (outs or ())]

    async def consume(self) -> None:
        st = self.stage
        inputs = {self.cfg.stream(t): t for t in st.inputs}
        kafka = self.cfg.bus == "kafka"
        if not kafka and self.cfg.input_topics and len(st.inputs) == 1:
            inputs = {self.cfg.input_topics[0]: st.inputs[0]}
        group = self.cfg.group(st.name)
        async def batches():
            if hasattr(self.bus, "subscribe_batches"):
                async for batch in self.bus.subscribe_batches(list(inputs), group, st.start):
                    yield batch
            else:
                async for rec in self.bus.subscribe(list(inputs), group, st.start):
                    yield [rec]

        async for batch in batches():
            async with self.lock:
                items = []
                positions = dict(self.positions)
                for rec in batch:
                    positions[(rec.topic, rec.partition)] = rec.offset + 1
                    logical = inputs.get(rec.stream if kafka else rec.topic)
                    if logical is None:
                        continue
                    self.in_count += 1
                    self.in_total += 1
                    ln = rec.value.get("_ln") if isinstance(rec.value, dict) else None
                    if ln:
                        self.lag_ms = max(0.0, wall_ms() - ln[-1][1])
                    t0 = time.perf_counter()
                    try:
                        outs = await st.handle(logical, rec)
                        items.extend(self._items(outs, rec))
                    except (ValueError, TypeError, KeyError, IndexError, AttributeError) as e:
                        self.errors += 1
                        st.log.warning("%s failed on %s@%s: %s", st.name, rec.topic, rec.offset, e)
                        items.append((self.cfg.stream("dlq"), rec.key, {
                            "schema": "dlq.v1", "ts": rec.ts, "origin": st.name, "topic": rec.topic,
                            "stream": logical,
                            "partition": rec.partition, "offset": rec.offset, "record": rec.value,
                            "reason": f"{type(e).__name__}: {e}", "trace": traceback.format_exc(limit=3)[-600:],
                        }))
                    self.proc.add((time.perf_counter() - t0) * 1000)
                # Infrastructure failures propagate: no offset store, process restarts from checkpoint.
                await self.bus.produce_many(items)
                self.positions = positions
                self.out_count += len(items)
                self.out_total += len(items)

    async def ticker(self) -> None:
        st = self.stage
        assert st.tick_s
        while True:
            await asyncio.sleep(st.tick_s)
            async with self.lock:
                await self.emit(await st.tick(wall_ms()), None)

    async def checkpoint(self) -> None:
        from .checkpoint import local_snapshot_path, pack, write_local_snapshot, write_snapshot
        async with self.lock:
            await self.stage.before_checkpoint()
            snap = pack(self.stage, self.positions)
            snap["ts"] = wall_ms()
            bank = 1 - self.checkpoint_bank
            generation = max(wall_ms(), self.checkpoint_generation + 1)
            await write_snapshot(self.bus, self.cfg.stream("state.runtime"), snap, bank, generation)
            path = local_snapshot_path(self.cfg, self.stage.name)
            if path:
                await asyncio.to_thread(write_local_snapshot, path, self.cfg.kafka.bootstrap,
                                        {**snap, "bank": bank, "generation": generation})
            self.checkpoint_bank, self.checkpoint_generation = bank, generation
            self.checkpoint_count += 1
            self.checkpoint_bytes = len(snap["state"])

    async def checkpointer(self) -> None:
        while True:
            await asyncio.sleep(float(os.getenv("PRAHARI_CHECKPOINT_S", "30")))
            await self.checkpoint()

    async def metrics(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            m = {
                "schema": "stage_metrics.v1",
                "ts": wall_ms(),
                "stage": self.stage.name,
                "in_rate": self.in_count,
                "out_rate": self.out_count,
                "p50_ms": round(self.proc.pct(0.5), 2),
                "p99_ms": round(self.proc.pct(0.99), 2),
                "lag_ms": round(self.lag_ms, 1),
                "errors": self.errors,
                "in_total": self.in_total,
                "out_total": self.out_total,
                "extra": self.stage.extra_metrics(),
                "checkpoint_count": self.checkpoint_count,
                "checkpoint_bytes": self.checkpoint_bytes,
                "transport": {"delivered": getattr(self.bus, "delivered", None),
                              "delivery_errors": getattr(self.bus, "delivery_errors", None),
                              "queue_high_water": getattr(self.bus, "queue_high_water", None)},
            }
            self.in_count = self.out_count = 0
            self.proc.reset()
            m["transport"]["unroutable"] = getattr(self.bus, "unroutable", None)
            await self.bus.produce(self.cfg.stream("metrics"), self.stage.name, m)

    async def http(self) -> None:
        from aiohttp import web

        async def healthz(_: web.Request) -> web.Response:
            ok = self.ready and all(not t.done() for t in self.tasks)
            if self.cfg.bus == "kafka" and self.stage.inputs:
                ok = ok and self.bus.assigned.is_set()
            return web.json_response({"ok": ok, "stage": self.stage.name, "uptime_s": round(time.time() - self.started)}, status=200 if ok else 503)

        async def metrics(_: web.Request) -> web.Response:
            return web.json_response({"in_total": self.in_total, "out_total": self.out_total, "errors": self.errors, "p99_ms": self.proc.pct(0.99),
                                      "checkpoints": self.checkpoint_count, "checkpoint_bytes": self.checkpoint_bytes,
                                      "producer_poller": bool(getattr(self.bus, "_poller", None) and self.bus._poller.is_alive()),
                                      "tasks": [{"name": t.get_coro().__qualname__, "done": t.done(),
                                                 "stack": [f"{f.f_code.co_name}:{f.f_lineno}" for f in t.get_stack()]} for t in self.tasks]})

        app = web.Application()
        app.add_routes([web.get("/healthz", healthz), web.get("/metrics", metrics)])
        runner = web.AppRunner(app)
        self.web_runner = runner
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", self.cfg.http_port).start()

    async def run(self) -> None:
        await self.stage.setup()
        from .checkpoint import ROLES, local_snapshot_path, read_local_snapshot, restore, read_snapshot
        self.checkpoint_enabled = self.cfg.bus == "kafka" and self.stage.name in ROLES and os.getenv("PRAHARI_CHECKPOINT", "1") == "1"
        restored = False
        if self.checkpoint_enabled:
            path = local_snapshot_path(self.cfg, self.stage.name)
            local = await asyncio.to_thread(read_local_snapshot, path, self.cfg.kafka.bootstrap) if path else None
            try:
                snap = await read_snapshot(self.bus, self.cfg.stream("state.runtime"), self.stage.name)
            except ValueError:
                if not local:
                    raise
                self.stage.log.warning("incomplete Kafka checkpoint, using stored local snapshot")
                snap = None
            if local and (not snap or local["generation"] > snap.get("generation", 0)):
                snap = local
            if snap:
                self.positions = restore(self.stage, snap)
                expected = {self.cfg.topic(stream) for stream in self.stage.inputs}
                if any(topic not in expected or partition < 0 or offset < 0
                       for (topic, partition), offset in self.positions.items()):
                    raise ValueError(f"checkpoint offsets do not match the input layout for {self.stage.name}")
                self.bus.resume = dict(self.positions)
                self.bus.has_checkpoint = True
                self.checkpoint_bank = snap.get("bank", 0)
                self.checkpoint_generation = snap.get("generation", 0)
                restored = True
                self.stage.log.info("restored checkpoint: %d input partitions", len(self.positions))
            else:
                # A new stage must rebuild all retained inputs, regardless of old group commits.
                self.bus.has_checkpoint = True
        await self.stage.after_restore(restored)
        tasks = [asyncio.create_task(self.metrics())]
        if self.stage.inputs:
            tasks.append(asyncio.create_task(self.consume()))
        if self.stage.tick_s:
            tasks.append(asyncio.create_task(self.ticker()))
        if self.cfg.http_port:
            await self.http()
        if self.checkpoint_enabled:
            tasks.append(asyncio.create_task(self.checkpointer()))
        self.tasks = tasks
        self.ready = True
        try:
            await asyncio.gather(*tasks)
        finally:
            self.ready = False
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.stage.close()
            if self.web_runner:
                await self.web_runner.cleanup()


def build_ctx(cfg: Config, bus: Bus | None = None, name: str = "prahari") -> Ctx:
    return Ctx(cfg=cfg, bus=bus or make_bus(cfg, name), geo=load_geo(cfg.geo_path), log=logging.getLogger(f"prahari.{name}"))

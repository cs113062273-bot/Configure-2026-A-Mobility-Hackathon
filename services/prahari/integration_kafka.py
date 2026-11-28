"""Real Apache Kafka integration: ordering, replay, unacknowledged work, restart, burst.

Requires a local KAFKA_BOOTSTRAP_SERVERS; allocates a fresh ten-topic namespace.
"""
from __future__ import annotations
import argparse
import asyncio
import json
from pathlib import Path
import time

from . import config
from .bus.kafka import KafkaBus
from .runtime import Runner, build_ctx
from .stages.normalizer import Normalizer
from .topics import create


async def until(predicate, tasks=(), timeout=30):
    deadline = time.monotonic() + timeout
    while not predicate():
        for task in tasks:
            if task.done():
                task.result()
                raise RuntimeError("runner exited before completion")
        if time.monotonic() > deadline:
            raise TimeoutError("Kafka integration did not make expected progress")
        await asyncio.sleep(.02)


async def run(cfg):
    from confluent_kafka import Consumer, TopicPartition
    if cfg.kafka.bootstrap not in ("localhost:9092", "127.0.0.1:9092"):
        raise ValueError("Kafka integration is restricted to a local broker on port 9092")
    cfg.prefix += f"-it-{time.time_ns() % 1000000000}"
    cfg.bus, cfg.http_port = "kafka", None
    cfg.input_topics, cfg.output_topics = [], []
    create(cfg, partitions=3)
    await asyncio.sleep(1)
    bus = KafkaBus(cfg, "integration")
    await bus.start()
    checks, metrics = {}, {}
    runner = task = stage_bus = None
    try:
        t0 = time.perf_counter()
        event_start = int(time.time() * 1000) + 24 * 3600000
        probe = "sim.clock"
        await bus.produce_many([(probe, f"k{i % 11}", {"n": i, "ts": event_start + (i % 100) * 1000}) for i in range(2000)])
        metrics["producer_acked_records_per_s"] = round(2000 / (time.perf_counter() - t0))
        records = await bus.fetch_range(probe, event_start, event_start + 99000, limit=2500)
        checks["all_2000_future_event_time_records_delivered"] = len(records) == 2000
        keyed = await bus.fetch_range(probe, event_start, event_start + 99000, key="k3", limit=2500)
        checks["keyed_replay_uses_actual_partition"] = len(keyed) == sum(i % 11 == 3 for i in range(2000)) and len({r.partition for r in keyed}) == 1
        for key in {r.key for r in records}:
            ordered = sorted((r for r in records if r.key == key), key=lambda r: r.offset)
            assert [r.value["n"] for r in ordered] == sorted(r.value["n"] for r in ordered)
        checks["per_key_order"] = True
        checks["unordered_event_time_replay_does_not_stop_early"] = len(await bus.fetch_range(probe, event_start + 20000, event_start + 40000, limit=2500)) == 420
        group = cfg.group("unacknowledged")
        stream = bus.subscribe([probe], group, "earliest")
        await asyncio.wait_for(anext(stream), 10)
        await stream.aclose()
        observer = Consumer({**cfg.kafka.client_config(), "group.id": group, "enable.auto.commit": False})
        try:
            committed = observer.committed([TopicPartition(cfg.topic(probe), p) for p in range(3)], timeout=10)
            checks["unprocessed_offsets_not_committed"] = all(tp.offset < 0 for tp in committed)
        finally:
            observer.close()

        async def start_stage():
            sb = KafkaBus(cfg, "normalizer")
            await sb.start()
            r = Runner(Normalizer(build_ctx(cfg, sb, "normalizer")))
            t = asyncio.create_task(r.run())
            await until(lambda: r.ready and sb.assigned.is_set(), [t])
            return sb, r, t

        stage_bus, runner, task = await start_stage()
        raw = [{"schema": "telemetry.v1", "vehicle_id": f"v{i % 244}", "seq": i,
                "ts": event_start + i * 20000, "lat": 13., "lon": 77., "speed_kmh": 45., "fuel_l": 200.} for i in range(2000)]
        t0 = time.perf_counter()
        await bus.produce_many([("raw.telemetry", v["vehicle_id"], v) for v in raw])
        await until(lambda: runner.out_total >= 2000, [task])
        metrics["normalizer_acked_records_per_s"] = round(2000 / (time.perf_counter() - t0))
        await runner.checkpoint()
        checks["checkpoint_acknowledged"] = runner.checkpoint_count > 0
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await stage_bus.close()
        stage_bus, runner, task = await start_stage()
        checks["state_and_partition_positions_restored"] = len(runner.stage.dedup) == 2000 and len(runner.positions) == 3
        before = runner.out_total
        extra = [{**raw[i], "seq": 2000 + i, "ts": event_start + (2000 + i) * 20000} for i in range(50)]
        poison = {"schema": "unsupported.v9", "vehicle_id": "poison", "ts": event_start}
        invalid_field = {**raw[1], "vehicle_id": "invalid-field", "lat": None}
        late = {**raw[0], "seq": 999999, "ts": event_start - 1000000}
        await bus.produce_many([("raw.telemetry", v["vehicle_id"], v) for v in raw[:20] + extra + [poison, invalid_field, late]])
        await until(lambda: runner.in_total >= 73 and runner.out_total - before >= 53, [task])
        checks["dedup_survives_restart"] = runner.stage.dups == 20
        checks["poison_and_late_routed_to_dlq"] = runner.stage.rejected == 3 and runner.stage.late == 1
        checks["no_valid_output_lost_on_restart"] = runner.out_total - before == 53
        normalized = await bus.fetch_range("norm.telemetry", 0, 2**62, limit=3000)
        checks["exact_valid_normalized_count_after_restart"] = len(normalized) == 2050
        await runner.checkpoint()
        checks["no_stage_errors"] = runner.errors == 0
    finally:
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if stage_bus:
            await stage_bus.close()
        await bus.close()
    return {"broker": cfg.kafka.bootstrap, "namespace": cfg.prefix, "managed_condense": False,
            "passed": sum(checks.values()), "total": len(checks), "checks": checks, "performance": metrics}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=Path("../docs/kafka-integration.json"))
    args = ap.parse_args()
    cfg = config.load("integration")
    if not cfg.kafka.bootstrap:
        ap.error("KAFKA_BOOTSTRAP_SERVERS required")
    report = asyncio.run(run(cfg))
    args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["passed"] == report["total"] else 1)


if __name__ == "__main__":
    main()

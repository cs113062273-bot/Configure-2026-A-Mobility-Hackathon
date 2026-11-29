"""End to end: all twelve scenarios through the full pipeline in virtual time.

Every injected incident must be raised with the right playbook, both benign scenarios must
end in a suppression rather than an incident, and PRAHARI must beat the threshold baseline.
"""
import asyncio

import pytest

from prahari.bench import Harness, default_schedule, score
from prahari.bus import Record
from prahari.stages.normalizer import Normalizer


@pytest.fixture(scope="module")
def report():
    h = Harness(seed=2026)
    res = asyncio.run(h.run(2.5, default_schedule(gap_min=6)))
    return score(res)


@pytest.mark.parametrize("scenario", ["siphon-dhaba", "gps-tamper", "micro-siphon", "short-fill", "cargo-tamper", "fatigue", "crash",
                                      "thermal-precursor", "overheat-forecast", "overload", "slosh-rough-road", "legit-refuel"])
def test_scenario_outcome(report, scenario):
    row = next(r for r in report["rows"] if r["scenario"] == scenario)
    assert row["prahari_ok"], row


def test_beats_baseline(report):
    p, b = report["prahari"], report["baseline"]
    assert p["recall"] == 1.0
    assert p["recall"] > b["recall"]
    assert p["false_alarms_per_1000_vh"] <= 10


def test_long_tick_preserves_early_device_event_without_relaxing_watermark():
    harness = Harness()
    fleet = harness.fleet
    vehicle = fleet.vehicles[0]
    normalizer = Normalizer(harness.ctx)

    async def verify():
        await normalizer.setup()
        for topic, key, value in fleet.step(20):
            if key == vehicle.id:
                await normalizer.handle(topic, Record(topic, 0, key, value, value["ts"]))
        event_at = fleet.t_ms + 5_000
        vehicle.event("sos", event_at)
        frames = [(t, v) for t, key, v in fleet.step(80) if key == vehicle.id]
        assert [value["ts"] for _, value in frames] == sorted(value["ts"] for _, value in frames)
        accepted = []
        for offset, (topic, value) in enumerate(frames, 1):
            accepted.extend(await normalizer.handle(topic, Record(topic, offset, vehicle.id, value, value["ts"])) or [])
        assert any(t == "norm.telemetry" and v.get("kind") == "sos" and v["ts"] == event_at for t, _, v in accepted)
        late = {"schema": "event.v1", "vehicle_id": vehicle.id, "kind": "door_open", "ts": event_at}
        out = await normalizer.handle("raw.events", Record("raw.events", 100, vehicle.id, late, event_at))
        assert out and out[0][0] == "dlq"

    asyncio.run(verify())

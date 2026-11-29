"""Deployment invariants that protect scope and measurement honesty."""
import asyncio
import pytest

from prahari import config
from prahari.deploy import prepare
from prahari.registry import ROLES
from prahari.runtime import build_ctx, wall_ms
from prahari.bus import Record
from prahari.stages.fleet_pulse import FleetPulse


def test_deployment_preserves_roles_and_reserves_dedicated_native_topics(tmp_path):
    cfg = config.load("deployment-test")
    base = prepare(cfg, tmp_path / "base", node_limit=1)
    native = prepare(cfg, tmp_path / "native", native_http=True, native_mqtt=True)
    assert set(base["application"]["roles"]) == set(ROLES)
    assert set(native["application"]["roles"]) == set(ROLES) - {"http-out", "mqtt-out"}
    assert len(base["topics"]) == len({t["name"] for t in base["topics"]}) == 10
    assert sum(len(t["streams"]) for t in base["topics"]) == 32
    assert all(t["name"].startswith(cfg.prefix + "_") for t in base["topics"])
    assert [n["topic"] for n in native["native_outputs"]] == [cfg.kafka_name("http"), cfg.kafka_name("mqtt")]
    with pytest.raises(ValueError, match="requires 2 Condense nodes"):
        prepare(cfg, tmp_path / "quota", native_http=True, node_limit=1)


def test_observed_native_flow_never_invents_processing_latency_or_error_counters(monkeypatch):
    monkeypatch.setenv("PRAHARI_NATIVE_OBSERVER", "1")
    cfg = config.load("fleet-pulse")
    stage = FleetPulse(build_ctx(cfg, bus=object()))
    async def go():
        await stage.setup()
        await stage.handle("geo.telemetry", Record("geo.telemetry", 0, "v", {"ts": wall_ms()}, wall_ms()))
        out = (await stage.tick(wall_ms()))[0][2]
        observed = next(s for s in out["stages"] if s["id"] == "geofence")
        assert observed["msgs_per_s"] == 1
        assert observed["p99_ms"] is None and observed["errors"] is None
    asyncio.run(go())

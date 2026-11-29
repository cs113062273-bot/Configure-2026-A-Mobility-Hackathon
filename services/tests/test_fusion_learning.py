"""Operator feedback changes how the same evidence is weighed next time, per zone."""
import asyncio
import logging

from prahari import config
from prahari.bus import Record
from prahari.geo import load_geo
from prahari.runtime import Ctx
from prahari.stages.common import signal
from prahari.stages.fusion import Fusion


class NullBus:
    async def fetch_range(self, *a, **k):
        return []


def make() -> Fusion:
    cfg = config.load("test")
    ctx = Ctx(cfg=cfg, bus=NullBus(), geo=load_geo(cfg.geo_path), log=logging.getLogger("t"))  # type: ignore[arg-type]
    f = Fusion(ctx)
    asyncio.run(f.setup())
    return f


def feed(f: Fusion, vid: str, t0: int, zone: str):
    ep = f"stop_{vid}_{t0}"
    outs = []
    for i, (typ, s, label) in enumerate([("trip.unscheduled_stop", 0.6, "stop"), ("zone.hotspot", 1.0, "hotspot"),
                                         ("trip.ignition_off_dwell", 1.0, "ign off"), ("fuel.drop_unexplained", 0.8, "drop")]):
        _, _, v = signal(vid, t0 + (i + 1) * 60_000, typ, "test", strength=s, episode_id=ep, zone=zone, lat=13.2, lon=77.3, label=label)
        outs += asyncio.run(f.handle("signals", Record("signals", i, vid, v, v["ts"]))) or []
    return [o for o in outs if o[0] == "incidents"]


def test_dismissals_lower_belief_at_that_zone_only():
    f = make()
    first = feed(f, "KA01AA0001", 1_000_000, "HOTSPOT_NARSAPURA")[-1][2]
    for n in range(4):
        inc = feed(f, f"KA01AA00{10 + n}", 2_000_000 + n * 10_000_000, "HOTSPOT_NARSAPURA")[-1][2]
        asyncio.run(f.handle("ops.feedback", Record("ops.feedback", n, inc["id"], {"incident_id": inc["id"], "verdict": "dismiss", "operator": "t"}, 0)))
    after = feed(f, "KA01AA0099", 90_000_000, "HOTSPOT_NARSAPURA")
    elsewhere = feed(f, "KA01AA0098", 95_000_000, "HOTSPOT_DOBBASPET")[-1][2]
    bel_after = after[-1][2]["belief"] if after else 0.0
    assert bel_after < first["belief"] - 0.05
    assert elsewhere["belief"] > bel_after
    assert any(e["zone"] == "HOTSPOT_NARSAPURA" for e in f._rel_snapshot()[2]["entries"])

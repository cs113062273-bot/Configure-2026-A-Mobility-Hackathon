"""Meaningful continuation and scoring checks added for real Kafka readiness."""
import asyncio

from prahari.checkpoint import ROLES, pack, restore
from prahari.independent import TracePipeline, trace, START
from prahari.bench import RunResult, Injected, score


def test_checkpoint_continues_small_drains_and_preserves_fusion_aliases():
    async def go():
        pipe = TracePipeline()
        await pipe.setup()
        for t, batch in trace("repeated-small-drains", 113):
            pipe.now = (START + t * 1000) / 1000
            await pipe.pump(batch)
            await pipe.tick()
            if t == 1800:
                for old in list(pipe.stages):
                    if old.name not in ROLES:
                        continue
                    checkpoint = pack(old, {("raw.telemetry", 2): 75})
                    new = type(old)(pipe.ctx)
                    await new.setup()
                    assert restore(new, checkpoint) == {("raw.telemetry", 2): 75}
                    pipe.stages[pipe.stages.index(old)] = new
                    for topic in old.inputs:
                        pipe.subs[topic][pipe.subs[topic].index(old)] = new
        incs = list(pipe.incidents.values())
        assert any(i["playbook"] == "MICRO_SIPHON" for i in incs)
        fusion = next(s for s in pipe.stages if s.name == "fusion-engine")
        again = type(fusion)(pipe.ctx)
        await again.setup()
        restore(again, pack(fusion, {}))
        for hyp in again.by_incident.values():
            assert again.hyps[hyp.key] is hyp
    asyncio.run(go())


def test_scoring_never_claims_unrelated_incident_on_injected_vehicle():
    r = RunResult(seed=1, hours=1, vehicles=1, frames=1, wall_s=0)
    r.injected = [Injected("siphon-dhaba", "v", "v", 100000, 1200)]
    inc = {"id": "unexpected", "vehicle_id": "v", "vehicle_label": "v", "playbook": "OVERLOAD",
           "opened_at": 200000, "updated_at": 200000, "title": "unrelated", "belief": .9}
    r.first_rev = {inc["id"]: inc}
    r.incidents = r.first_rev
    report = score(r)
    assert report["prahari"]["detected"] == 0
    assert report["prahari"]["false_alarms"] == 1

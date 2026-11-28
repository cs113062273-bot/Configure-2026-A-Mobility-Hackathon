"""Measure the complete running pipeline through the public gateway, including HTTP paths.

Run against a fresh prefix with simulator autopilot disabled. Does not claim Condense
validation: the report records the bus and platform returned by the gateway.
"""
from __future__ import annotations
import argparse
import asyncio
import json
from pathlib import Path
import time

from aiohttp import ClientSession, ClientTimeout, WSMsgType

EXPECTED = {"siphon-dhaba": "FUEL_THEFT", "gps-tamper": "FUEL_THEFT", "micro-siphon": "MICRO_SIPHON",
            "short-fill": "SHORT_FILL", "cargo-tamper": "CARGO_TAMPER", "fatigue": "DRIVER_FATIGUE", "crash": "CRASH",
            "thermal-precursor": "EV_THERMAL_PRECURSOR", "overheat-forecast": "BREAKDOWN_RISK", "overload": "OVERLOAD",
            "slosh-rough-road": None, "legit-refuel": None}


async def probe(url, seconds):
    acks, incidents, suppressions, pulses, hello = {}, {}, [], [], {}
    started = time.time()
    async with ClientSession(timeout=ClientTimeout(total=40)) as session:
        async with session.ws_connect(url + "/ws", heartbeat=20) as ws:
            async def read():
                nonlocal hello
                async for frame in ws:
                    if frame.type != WSMsgType.TEXT:
                        continue
                    body = json.loads(frame.data)
                    for m in body if isinstance(body, list) else [body]:
                        typ, v = m["type"], m["data"]
                        if typ == "hello": hello = v
                        elif typ == "scenario_ack" and v.get("ok", True): acks[v["scenario"]] = v
                        elif typ == "incident": incidents[v["id"]] = v
                        elif typ == "suppressed": suppressions.append(v)
                        elif typ == "pulse": pulses.append(v)
            task = asyncio.create_task(read())
            for sid in EXPECTED:
                async with session.post(url + "/scenario", json={"schema": "scenario.v1", "scenario": sid, "ts": int(time.time() * 1000)}) as response:
                    response.raise_for_status()
                    result = await response.json()
                    if result.get("via") != "condense-http-input":
                        raise RuntimeError("scenario request bypassed HTTP Input")
                await asyncio.sleep(.4)
            while time.time() - started < seconds:
                await asyncio.sleep(1)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        rows = []
        for sid, expected in EXPECTED.items():
            ack = acks.get(sid)
            vehicle = ack.get("vehicle_id") if ack else None
            lo = ack.get("ts", 2**62) if ack else 2**62
            incs = [i for i in incidents.values() if i["vehicle_id"] == vehicle and i["opened_at"] >= lo]
            sups = [s for s in suppressions if s["vehicle_id"] == vehicle and s["ts"] >= lo]
            matches = [i for i in incs if i["playbook"] == expected]
            wrong = [i for i in incs if i["playbook"] in ("FUEL_THEFT", "MICRO_SIPHON", "SHORT_FILL")] if expected is None else []
            rows.append({"scenario": sid, "vehicle_id": vehicle, "expected": expected,
                         "ok": bool(matches) if expected else bool(sups) and not wrong,
                         "detected": sorted({i["playbook"] for i in incs}), "suppressions": len(sups),
                         "detect_sim_s": min((i["opened_at"] - lo) / 1000 for i in matches) if matches else None})
        # Replay via real gateway/Kafka endpoint, with accelerated event -> wall time mapping.
        target = next((i for i in incidents.values() if i["playbook"] == "CRASH"), None)
        replay = {}
        if target:
            async with session.get(url + "/replay", params={"vehicle_id": target["vehicle_id"], "from": target["opened_at"] - 600000,
                                                          "to": target["updated_at"] + 60000}) as response:
                response.raise_for_status()
                replay = await response.json()
        steady = pulses[10:]
        e2e = [latency for i in incidents.values() if (latency := i.get("latency_ms")) is not None]
        rates = [next((s["msgs_per_s"] for s in p["stages"] if s["id"] == "normalizer"), 0) for p in steady]
        def pct(values, p):
            return sorted(values)[min(len(values) - 1, int(len(values) * p))] if values else None
        return {"transport": hello, "wall_s": round(time.time() - started, 1), "acks": len(acks), "passed": sum(r["ok"] for r in rows),
                "total": len(rows), "rows": rows, "replay_points": len(replay.get("points", [])), "vehicles": pulses[-1].get("active_vehicles") if pulses else 0,
                "raw_events_per_s": {"p50": pct(rates, .5), "p99": pct(rates, .99)},
                "received_first_delivery_latency_ms": {"n": len(e2e), "p50": pct(e2e, .5), "p99": pct(e2e, .99)},
                "first_incident_latency_ms": {"n": len(e2e), **(pulses[-1].get("e2e_ms", {}) if pulses else {}),
                                               "source": "gateway samples of revision 1 only"},
                "stage_errors": {s["id"]: s["errors"] for s in (pulses[-1]["stages"] if pulses else []) if s["errors"]},
                "latest_pulse": pulses[-1] if pulses else {}, "incident_count": len(incidents)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:8080")
    ap.add_argument("--seconds", type=int, default=210)
    ap.add_argument("--out", type=Path, default=Path("../docs/kafka-live.json"))
    args = ap.parse_args()
    report = asyncio.run(probe(args.url.rstrip("/"), args.seconds))
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print({k: v for k, v in report.items() if k not in ("latest_pulse", "rows")})
    for row in report["rows"]:
        print("PASS" if row["ok"] else "FAIL", row)
    raise SystemExit(0 if report["passed"] == report["total"] and report["replay_points"] and not report["stage_errors"] else 1)


if __name__ == "__main__":
    main()

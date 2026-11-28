"""Audit a running local pipeline, train once, kill its launcher tree, then restart it.

Requires an explicit launcher PID; validates the command line before stopping it. The
restarted pipeline stops after the audit, leaving Kafka data intact. Local Kafka only.
"""
from __future__ import annotations
import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from aiohttp import ClientSession, ClientTimeout
from . import config
from .bus import make_bus
from .checkpoint import read_snapshot, restore
from .registry import stage_class
from .runtime import build_ctx


def stop_launcher(pid):
    if os.name != "nt":
        command = subprocess.check_output(["ps", "-p", str(pid), "-o", "args="], text=True)
        if "prahari.launch" not in command: raise ValueError("PID is not a PRAHARI launcher")
        os.kill(pid, 15)
        return
    command = subprocess.check_output(["powershell", "-NoProfile", "-Command",
              f"Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}' | Select-Object -ExpandProperty CommandLine"], text=True)
    if "prahari.launch" not in command:
        raise ValueError("PID is not a PRAHARI launcher")
    subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], check=True, stdout=subprocess.DEVNULL)


async def audit(pid, cfg):
    if cfg.kafka.bootstrap not in ("localhost:9092", "127.0.0.1:9092"):
        raise ValueError("recovery probe is limited to the local cluster")
    bus = make_bus(cfg, "recovery-audit")
    await bus.start()
    checks, before = {}, {}
    child = None
    async with ClientSession(timeout=ClientTimeout(total=40)) as session:
        async def get(path):
            async with session.get("http://127.0.0.1:8080" + path) as r:
                r.raise_for_status()
                return await r.json()
        async def wait(check, timeout=80):
            until = time.monotonic() + timeout
            while time.monotonic() < until:
                try:
                    value = await check()
                    if value: return value
                except (OSError, TimeoutError):
                    pass
                await asyncio.sleep(.3)
            raise TimeoutError("recovery condition not reached")
        try:
            old_ids = {i["id"] for i in await get("/api/incidents")}
            async with session.post("http://127.0.0.1:8080/scenario", json={"schema": "scenario.v1", "scenario": "crash", "ts": int(time.time() * 1000)}) as r:
                r.raise_for_status()
            async def crash():
                return next((i for i in await get("/api/incidents") if i["id"] not in old_ids and i["playbook"] == "CRASH"), None)
            inc = await wait(crash)
            prior_reliability = await get("/api/reliability")
            feedback = {"schema": "feedback.v1", "incident_id": inc["id"], "verdict": "dismiss", "operator": "recovery-probe", "ts": int(time.time() * 1000)}
            for _ in range(2):
                async with session.post("http://127.0.0.1:8080/feedback", json=feedback) as r:
                    r.raise_for_status()
            async def learned():
                data = await get("/api/reliability")
                return data if data.get("entries") and data["entries"] != prior_reliability.get("entries", []) else None
            reliability = await wait(learned)
            await asyncio.sleep(1)
            checks["duplicate_feedback_does_not_train_twice"] = (await get("/api/reliability"))["entries"] == reliability["entries"]
            async def durable():
                snap = await read_snapshot(bus, cfg.stream("state.runtime"), "fusion-engine")
                if snap and snap["ts"] > feedback["ts"] + 1000:
                    f = stage_class("fusion-engine")(build_ctx(cfg, bus))
                    await f.setup()
                    restore(f, snap)
                    return snap if f._rel_snapshot()[2]["entries"] == reliability["entries"] else None
            await wait(durable)
            before = await get("/api/pulse")
            board = await get("/api/incidents")
            stop_launcher(pid)
            await asyncio.sleep(1)
            logdir = Path(".logs/recovery")
            logdir.mkdir(parents=True, exist_ok=True)
            with (logdir / "launcher.log").open("w", encoding="utf-8") as stream:
                child = subprocess.Popen([sys.executable, "-m", "prahari.launch", "--bus", "kafka", "--compact", "--prefix", cfg.prefix,
                                          "--duration", "100", "--logs", str(logdir)], stdout=stream, stderr=subprocess.STDOUT)
            restarted = time.time()
            async def advanced():
                p = await get("/api/pulse")
                health = await get("/healthz")
                flowing = {s["id"] for s in p.get("stages", []) if s.get("msgs_per_s", 0) > 0}
                required = {"normalizer", "trip-state", "fuel-forensics", "driver-risk", "battery-guardian", "health-prognostics", "load-watch", "fusion-engine"}
                fresh = health.get("vehicles") == 244 and health.get("oldest_source_wall", 0) > restarted * 1000
                return p if fresh and required.issubset(flowing) and (p.get("sim_clock") or {}).get("wall", 0) > restarted * 1000 else None
            after = await wait(advanced)
            checks["all_244_twins_return_and_sim_clock_continues"] = True
            new_board = {i["id"]: i for i in await get("/api/incidents")}
            checks["incident_board_survives_full_restart"] = all(i["id"] in new_board and new_board[i["id"]]["rev"] >= i["rev"] for i in board)
            checks["dismissal_survives_full_restart"] = new_board[inc["id"]]["status"] == "DISMISSED"
            async def restored_learning():
                r = await get("/api/reliability")
                return r.get("entries") == reliability["entries"]
            checks["reliability_survives_full_restart"] = bool(await wait(restored_learning))
            async with session.get("http://127.0.0.1:8080/replay", params={"vehicle_id": inc["vehicle_id"], "from": inc["opened_at"] - 600000,
                                                                         "to": after["ts"]}) as r:
                r.raise_for_status()
                points = (await r.json())["points"]
            checks["replay_crosses_restart_gap"] = bool(points) and min(p[0] for p in points) < before["ts"] and max(p[0] for p in points) > before["ts"]
            checks["no_stage_errors_after_restart"] = all(s["errors"] == 0 for s in after["stages"])
            ids_before_new_crash = set(new_board)
            used = {i["vehicle_id"] for i in new_board.values() if i["playbook"] == "CRASH"}
            target = next((i["vehicle_id"] for i in new_board.values() if i["playbook"] == "FUEL_THEFT" and i["vehicle_id"] not in used), None)
            async with session.post("http://127.0.0.1:8080/scenario", json={"schema": "scenario.v1", "scenario": "crash", "vehicle_id": target}) as r:
                r.raise_for_status()
            async def new_delivery():
                return any(i["id"] not in ids_before_new_crash and i["playbook"] == "CRASH" for i in await get("/api/incidents"))
            checks["new_incident_delivered_after_restart"] = bool(await wait(new_delivery))
            return {"passed": sum(checks.values()), "total": len(checks), "checks": checks, "restart_recovery_s": round(time.time() - restarted, 2),
                    "replay_points": len(points), "bus": "kafka", "prefix": cfg.prefix, "condense": False}
        finally:
            if child and child.poll() is None:
                stop_launcher(child.pid)
            await bus.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--launcher-pid", required=True, type=int)
    ap.add_argument("--out", type=Path, default=Path("../docs/kafka-recovery.json"))
    args = ap.parse_args()
    report = asyncio.run(audit(args.launcher_pid, config.load("recovery")))
    args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["passed"] == report["total"] else 1)


if __name__ == "__main__":
    main()

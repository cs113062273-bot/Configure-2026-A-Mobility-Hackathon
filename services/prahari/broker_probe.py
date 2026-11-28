"""Local single-broker crash/restart: acknowledged persistence and retry during outage.

Stops ONLY the PID in --data/broker.pid after validating Kafka and the data path.
The restarted broker remains running for inspection; no data is deleted.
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

from . import config
from .bus.kafka import KafkaBus
from .topics import create


async def run(args):
    cfg = config.load("broker-probe")
    if cfg.kafka.bootstrap not in ("localhost:9092", "127.0.0.1:9092"):
        raise ValueError("broker crash probe is limited to local port 9092")
    data = args.data.resolve()
    pid = int((data / "broker.pid").read_text(encoding="ascii"))
    if os.name == "nt":
        line = subprocess.check_output(["powershell", "-NoProfile", "-Command",
               f"Get-CimInstance Win32_Process -Filter 'ProcessId={pid}' | Select-Object -ExpandProperty CommandLine"], text=True)
    else:
        line = subprocess.check_output(["ps", "-p", str(pid), "-o", "args="], text=True)
    if "kafka.Kafka" not in line or data.as_posix().lower() not in line.replace("\\", "/").lower():
        raise ValueError("PID/data path does not identify this local Kafka broker")
    cfg.prefix += f"-crash-{time.time_ns() % 1000000000}"
    topic = "sim.clock"
    create(cfg)
    await asyncio.sleep(1)
    bus = KafkaBus(cfg, "broker-probe")
    await bus.start()
    child = None
    try:
        await bus.produce_many([(topic, "probe", {"ts": i, "n": i}) for i in range(100)])
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(pid), "/F"], check=True, stdout=subprocess.DEVNULL)
        else:
            os.kill(pid, 9)
        # Keep the producer alive: a brief broker interruption must remain retryable.
        during = asyncio.create_task(bus.produce_many([(topic, "probe", {"ts": i, "n": i}) for i in range(100, 200)]))
        await asyncio.sleep(.5)
        before = time.perf_counter()
        stream = (data / "restart-helper.log").open("w", encoding="utf-8")
        child = subprocess.Popen([sys.executable, "-m", "prahari.kafka_local", "--kafka-home", str(args.kafka_home.resolve()),
                                  "--java", args.java, "--data", str(data)], stdout=stream, stderr=subprocess.STDOUT)
        stream.close()
        await asyncio.wait_for(during, 20)
        retry_s = round(time.perf_counter() - before, 2)
        records = await bus.fetch_range(topic, 0, 1000, limit=1000)
        numbers = [r.value["n"] for r in records]
        checks = {"acked_pre_crash_records_persisted": set(range(100)).issubset(numbers),
                  "outage_buffered_records_acknowledged_after_restart": set(range(100, 200)).issubset(numbers),
                  "no_duplicate_or_lost_records": numbers == list(range(200)),
                  "producer_reported_no_terminal_delivery_error": bus.delivery_errors == 0}
        return {"passed": sum(checks.values()), "total": len(checks), "checks": checks, "retry_after_restart_s": retry_s,
                "records": len(records), "replication": 1, "condense": False, "scope": "local Apache Kafka single broker; no multi-broker quorum claim"}
    finally:
        await bus.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kafka-home", type=Path, required=True)
    ap.add_argument("--java", required=True)
    ap.add_argument("--data", type=Path, required=True)
    args = ap.parse_args()
    report = asyncio.run(run(args))
    Path("../docs/kafka-broker-recovery.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["passed"] == report["total"] else 1)


if __name__ == "__main__":
    main()

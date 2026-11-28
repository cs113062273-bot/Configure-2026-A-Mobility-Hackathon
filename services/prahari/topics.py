"""Logical catalogue and idempotent provisioning of the ten Kafka topics."""
from __future__ import annotations

import argparse
import json

from . import config
from .layout import CHANNELS, KAFKA_PARTITIONS, KAFKA_REPLICATION, KAFKA_RETENTION_MS

# logical name -> (partitions, retention ms or "compact", producer, purpose)
CATALOGUE: dict[str, tuple[int, int | str, str, str]] = {
    "raw.telemetry": (6, 6 * 3600_000, "fleetsim", "AIS-140 position + CAN frames"),
    "raw.bms": (6, 6 * 3600_000, "fleetsim", "EV pack telemetry"),
    "raw.events": (6, 24 * 3600_000, "fleetsim", "device events (harsh, crash, SOS, DTC, door, power cut)"),
    "raw.fuelcard": (3, 7 * 86400_000, "HTTP Input /fuelcard", "pump transactions"),
    "raw.dispatch": (3, "compact", "HTTP Input /dispatch", "trip plans, stops, cargo, permit"),
    "ctl.scenario": (1, 86400_000, "HTTP Input /scenario", "scenario injection requests (key: scenario)"),
    "ctl.acks": (1, 86400_000, "fleetsim", "scenario acknowledgements"),
    "sim.clock": (1, 3600_000, "fleetsim", "simulated clock (key: clock)"),
    "norm.telemetry": (6, 6 * 3600_000, "normalizer", "validated, deduplicated, derived fields"),
    "dlq": (1, 7 * 86400_000, "normalizer, every app", "rejected and failed records"),
    "geo.telemetry": (6, 6 * 3600_000, "Geofence", "zones membership and transitions"),
    "ice.telemetry": (6, 6 * 3600_000, "Split", "diesel trucks"),
    "ev.telemetry": (6, 6 * 3600_000, "Split", "EV last-mile"),
    "ev.bms": (6, 6 * 3600_000, "Split", "EV packs"),
    "evt.stream": (6, 24 * 3600_000, "Split", "device events"),
    "alerts.safety": (3, 7 * 86400_000, "Alert (safety)", "crash and SOS"),
    "baseline.alerts": (3, 7 * 86400_000, "Alert (baseline)", "conventional threshold rules, for comparison"),
    "sig.refuel": (3, 7 * 86400_000, "fuel-forensics", "measured refuels"),
    "sig.fuelrecon": (3, 7 * 86400_000, "Merge", "refuel joined with fuel card"),
    "risk.scores": (1, 3600_000, "driver-risk", "0-100 risk per vehicle (key: all)"),
    "signals": (6, 24 * 3600_000, "detectors", "evidence (signal.v1)"),
    "state.vehicles": (6, 6 * 3600_000, "trip-state", "vehicle twin snapshots, replay source"),
    "incidents": (3, 30 * 86400_000, "fusion-engine", "incident revisions"),
    "incidents.suppressed": (3, 30 * 86400_000, "fusion-engine", "hypotheses deliberately not raised"),
    "fusion.reliability": (1, "compact", "fusion-engine", "learned evidence reliability (key: all)"),
    "state.runtime": (1, "compact", "runtime", "versioned detector state + input offsets (key: stage)"),
    "incidents.narrated": (3, 30 * 86400_000, "narrator", "incidents with en/hi/kn narrative"),
    "incidents.ui": (3, 30 * 86400_000, "Data Utility", "delivery shape for HTTP Output"),
    "nudges": (3, 7 * 86400_000, "narrator", "driver messages for MQTT Output"),
    "ops.feedback": (3, 30 * 86400_000, "HTTP Input /feedback", "operator verdicts (key: incident_id)"),
    "metrics": (1, 3600_000, "every app", "stage_metrics.v1 once per second (key: stage)"),
    "pulse": (1, 3600_000, "fleet-pulse", "console KPIs once per second"),
}


def physical_topics(cfg: config.Config, partitions: int = KAFKA_PARTITIONS,
                    replication: int = KAFKA_REPLICATION) -> list[dict]:
    return [{"name": cfg.kafka_name(channel), "streams": list(streams), "partitions": partitions,
             "replication_factor": replication,
             "config": {"cleanup.policy": "delete", "retention.ms": str(KAFKA_RETENTION_MS)}}
            for channel, streams in CHANNELS.items()]


def create(cfg: config.Config, replication: int = KAFKA_REPLICATION, partitions: int = KAFKA_PARTITIONS) -> None:
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    if not cfg.kafka.bootstrap:
        raise ValueError("Topic provisioning requires KAFKA_BOOTSTRAP_SERVERS")
    sandbox = cfg.kafka.bootstrap == "20.219.168.118:9093"
    if sandbox and (cfg.prefix.rstrip("_") != "prahari" or (partitions, replication) != (2, 1)):
        raise ValueError("Sandbox provisioning requires prefix prahari, two partitions and RF=1")
    admin = AdminClient(cfg.kafka.client_config())
    existing = admin.list_topics(timeout=15).topics
    specs = physical_topics(cfg, partitions, replication)
    if sandbox:
        unexpected = sorted(set(t for t in existing if t.startswith("prahari_")) - {t["name"] for t in specs})
        if unexpected:
            raise RuntimeError(f"Existing team topics outside the layout. Resolve the quota before creating topics: {unexpected}")
    new = [NewTopic(spec["name"], num_partitions=partitions, replication_factor=replication, config=spec["config"])
           for spec in specs if spec["name"] not in existing]
    if not new:
        print("All ten Kafka topics already exist.")
        return
    failures = []
    for name, fut in admin.create_topics(new, request_timeout=20, operation_timeout=15).items():
        try:
            fut.result()
            print("created", name)
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print("exists", name)
                continue
            failures.append(f"{name}: {exc.args[0].name()}")
    if failures:
        raise RuntimeError("Kafka CreateTopics failed: " + ", ".join(failures))


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="prahari.topics")
    action = ap.add_mutually_exclusive_group()
    action.add_argument("--create", action="store_true")
    action.add_argument("--bulk-names", action="store_true", help="copy/paste list for the Kafka Sandbox portal")
    action.add_argument("--json", action="store_true")
    ap.add_argument("--replication", type=int, default=KAFKA_REPLICATION)
    ap.add_argument("--partitions", type=int, default=KAFKA_PARTITIONS, help="override for local Kafka")
    args = ap.parse_args(argv)
    cfg = config.load("topics")
    if args.create:
        create(cfg, args.replication, args.partitions)
        return
    specs = physical_topics(cfg, args.partitions, args.replication)
    if args.json:
        print(json.dumps(specs, indent=2))
    else:
        for spec in specs:
            details = "" if args.bulk_names else "  " + ", ".join(spec["streams"])
            print(spec["name"] + details)


if __name__ == "__main__":
    main()

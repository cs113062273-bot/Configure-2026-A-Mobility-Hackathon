"""Prepare the Condense deployment worksheet and inspect physical Kafka metadata."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import time

from . import __version__, config
from .layout import CHANNELS, KAFKA_PARTITIONS, KAFKA_REPLICATION, KAFKA_RETENTION_MS, ROUTE_FIELD
from .registry import stage_class
from .run import managed_roles
from .runtime import build_ctx
from .topics import CATALOGUE, physical_topics

APP_NAME = "prahari"


def prepare(cfg, out: Path, *, native_http=False, native_mqtt=False, canvas=False, node_limit=None):
    specs = physical_topics(cfg)
    profile = "condense-core" if canvas else "condense"
    roles = managed_roles(native_http, native_mqtt, profile=profile)
    topic = {stream: spec["name"] for spec in specs for stream in spec["streams"]}
    if set(topic) != set(CATALOGUE):
        raise ValueError("Kafka layout and logical catalogue disagree")
    ctx = build_ctx(cfg, bus=object())
    bindings = {role: {
        "group": cfg.kafka_name(role),
        "inputs": {s: topic[s] for s in stage_class(role)(ctx).inputs},
    } for role in roles}
    native = []
    env = {"PRAHARI_PREFIX": cfg.prefix}
    canvas_apps = []
    if canvas:
        env["PRAHARI_ROLE"] = profile
        canvas_apps = [
            {"name": "prahari-source", "publish_as": "Input Connector", "output_topic": topic["raw.telemetry"],
             "env_overrides": {"PRAHARI_ROLE": "condense-source", "PRAHARI_PREFIX": cfg.prefix}},
            {"name": "prahari-normalize", "publish_as": "Transform", "input_topic": topic["raw.telemetry"],
             "output_topic": topic["norm.telemetry"], "consumer_group": cfg.kafka_name("normalizer"),
             "env_overrides": {"PRAHARI_ROLE": "condense-normalizer", "PRAHARI_PREFIX": cfg.prefix}},
        ]
        for app in canvas_apps:
            app.update({"version": __version__, "dockerfile": "Dockerfile", "build_context": ".", "replicas": 1,
                        "runtime_secrets": ["KAFKA_SASL_PASSWORD"]})
    if native_http:
        env["PRAHARI_NATIVE_HTTP_OUT"] = "1"
        native.append({"type": "HTTP Output", "topic": topic["incidents.ui"],
                       "consumer_group": cfg.kafka_name("native_http"),
                       "method": "POST", "destination": "https://<prahari-ingress>/ingest/incidents"})
    if native_mqtt:
        env["PRAHARI_NATIVE_MQTT_OUT"] = "1"
        native.append({"type": "MQTT Output", "topic": topic["nudges"],
                       "consumer_group": cfg.kafka_name("native_mqtt"),
                       "destination": "prahari/{vehicle_id}/nudge", "qos": 1})
    count = 1 + len(native) + len(canvas_apps)
    if node_limit is not None and count > node_limit:
        raise ValueError(f"Deployment requires {count} Condense nodes")
    out.mkdir(parents=True, exist_ok=True)
    bundle = {
        "schema": "prahari-deployment.v2",
        "condense_nodes": count,
        "application": {
            "name": APP_NAME, "publish_as": "Output Connector", "version": __version__,
            "repository": "cs113062273-bot/Configure-2026-A-Mobility-Hackathon", "branch": "main",
            "workspace": "/home/condense/workspace", "dockerfile": "Dockerfile", "build_context": ".",
            "replicas": 1, "http_port": 8080, "health": "/healthz", "console": "/?source=live",
            "env_overrides": env, "runtime_secrets": ["KAFKA_SASL_PASSWORD"],
            "input_topic_if_required": topic["norm.telemetry" if canvas else "incidents.ui"],
            "roles": bindings, "checkpoint_topic": topic["state.runtime"],
        },
        "topics": specs,
        "stream_discriminator": ROUTE_FIELD,
        "native_outputs": native,
    }
    if canvas:
        bundle["canvas_apps"] = canvas_apps
        bundle["application"]["output_topic_if_available"] = topic["incidents.ui"]
        bundle["application"]["input_consumer_group"] = cfg.kafka_name("geofence")
    (out / "deployment.json").write_text(json.dumps(bundle, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (out / "topics.txt").write_text("\n".join(spec["name"] for spec in specs) + "\n", encoding="utf-8")
    print(f"Prepared {len(topic)} logical streams on {len(specs)} topics and {count} Condense nodes in {out}")
    return bundle


def check(cfg, online=False, managed=False):
    failures, checks, warnings = [], [], []
    specs = physical_topics(cfg)
    acl = cfg.prefix.rstrip("_") + "_"
    known = {spec["name"] for spec in specs}
    for t in cfg.input_topics + cfg.output_topics:
        if t not in known:
            failures.append(f"Canvas binding outside the fixed Kafka layout: {t}")
    if managed:
        if cfg.bus != "kafka" or acl != "prahari_":
            failures.append("managed deployment requires Kafka and the prahari_ ACL")
        if not cfg.kafka.sasl_password:
            failures.append("missing KAFKA_SASL_PASSWORD")
        if not 0 < float(os.getenv("PRAHARI_CHECKPOINT_S", "30")) < KAFKA_RETENTION_MS / 1000:
            failures.append("checkpoint interval must be shorter than Kafka retention")
    if online and not cfg.kafka.bootstrap:
        failures.append("KAFKA_BOOTSTRAP_SERVERS missing")
    if online and cfg.kafka.bootstrap:
        from confluent_kafka import KafkaException
        from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType

        admin = AdminClient(cfg.kafka.client_config())
        metadata = admin.list_topics(timeout=15)
        if managed:
            extra = sorted(t for t in metadata.topics if t.startswith(acl) and t not in known)
            if extra:
                failures.append(f"Unexpected topics in the team namespace: {extra}")
        resources = []
        rows = {}
        for spec in specs:
            topic = spec["name"]
            tm = metadata.topics.get(topic)
            if tm is None or tm.error:
                failures.append(f"missing or unreadable topic {topic}")
                continue
            ready = bool(tm.partitions) and all(p.leader >= 0 for p in tm.partitions.values())
            replicas = sorted({len(p.replicas) for p in tm.partitions.values()})
            row = {"topic": topic, "partitions": len(tm.partitions), "replication_factors": replicas, "leaders_ready": ready}
            checks.append(row)
            rows[topic] = row
            if not ready:
                failures.append(f"topic has unavailable leaders: {topic}")
            if managed and (len(tm.partitions) != KAFKA_PARTITIONS or replicas != [KAFKA_REPLICATION]):
                failures.append(f"unexpected partition or replication settings: {topic}")
            resources.append(ConfigResource(ResourceType.TOPIC, topic))
        if resources:
            for resource, future in admin.describe_configs(resources, request_timeout=15).items():
                try:
                    actual = future.result(timeout=15)
                except KafkaException as exc:
                    warnings.append(f"configuration unreadable for {resource.name}: {exc.args[0].name()}")
                    continue
                retention = actual.get("retention.ms")
                rows[resource.name]["retention_ms"] = retention.value if retention else None
                if managed and (not retention or retention.value != str(KAFKA_RETENTION_MS)):
                    failures.append(f"expected 30-minute retention: {resource.name}")
    return {"ok": not failures, "online": online, "managed": managed, "checked_at_ms": int(time.time() * 1000),
            "config": cfg.describe(), "topics": checks, "warnings": warnings, "failures": failures}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=("prepare", "check"))
    ap.add_argument("--out", type=Path, default=Path("condense/generated"))
    ap.add_argument("--node-limit", type=int)
    ap.add_argument("--native-http", action="store_true")
    ap.add_argument("--native-mqtt", action="store_true")
    ap.add_argument("--canvas", action="store_true")
    ap.add_argument("--online", action="store_true")
    ap.add_argument("--managed", action="store_true")
    args = ap.parse_args()
    cfg = config.load("deploy")
    if args.action == "prepare":
        prepare(cfg, args.out, native_http=args.native_http, native_mqtt=args.native_mqtt, canvas=args.canvas, node_limit=args.node_limit)
        return
    report = check(cfg, args.online, args.managed)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(0 if report["ok"] else 1)


if __name__ == "__main__":
    main()

"""Kafka topic layout. The logical payload and Kafka key stay unchanged."""
from __future__ import annotations

# Dedicated topics can be connected directly to native Kafka readers.
CHANNELS = {
    "raw": ("raw.telemetry", "raw.bms", "raw.events"),
    "commands": ("raw.fuelcard", "raw.dispatch", "ctl.scenario", "ops.feedback"),
    "normalized": ("norm.telemetry",),
    "routed": ("geo.telemetry", "ice.telemetry", "ev.telemetry", "ev.bms", "evt.stream"),
    "evidence": ("alerts.safety", "baseline.alerts", "sig.refuel", "sig.fuelrecon", "risk.scores", "signals"),
    "fleet": ("ctl.acks", "sim.clock", "state.vehicles", "incidents", "incidents.suppressed", "incidents.narrated", "pulse"),
    "http": ("incidents.ui",),
    "mqtt": ("nudges",),
    "ops": ("dlq", "metrics"),
    "state": ("state.runtime", "fusion.reliability"),
}
CHANNEL_BY_STREAM = {stream: channel for channel, streams in CHANNELS.items() for stream in streams}
ROUTE_FIELD = "_prahari_stream"
KAFKA_PARTITIONS = 2
KAFKA_REPLICATION = 1
KAFKA_RETENTION_MS = 30 * 60 * 1000


def encode(stream: str, value: dict) -> dict:
    if len(CHANNELS[CHANNEL_BY_STREAM[stream]]) == 1:
        return value
    return {**value, ROUTE_FIELD: stream}


def decode(channel: str, value: dict) -> str | None:
    streams = CHANNELS[channel]
    if len(streams) == 1:
        return streams[0]
    stream = value.pop(ROUTE_FIELD, None)
    return stream if stream in streams else None

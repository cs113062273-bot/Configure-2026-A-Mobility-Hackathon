"""Environment resolution.

Condense injects runtime settings into custom apps as environment variables whose exact
names are confirmed at the environment check. Every setting here accepts the common
aliases so the same image runs unchanged on Condense, on any Kafka, or locally.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field

from .layout import CHANNEL_BY_STREAM


def env(*names: str, default: str | None = None) -> str | None:
    for n in names:
        v = os.environ.get(n)
        if v not in (None, ""):
            return v
    return default


def env_float(*names: str, default: float) -> float:
    v = env(*names)
    return float(v) if v is not None else default


def env_int(*names: str, default: int) -> int:
    v = env(*names)
    return int(v) if v is not None else default


@dataclass
class KafkaSettings:
    bootstrap: str | None
    security_protocol: str | None
    sasl_mechanism: str | None
    sasl_username: str | None
    sasl_password: str | None = field(repr=False)
    ssl_ca: str | None

    def client_config(self) -> dict:
        cfg: dict = {"bootstrap.servers": self.bootstrap}
        if self.security_protocol:
            cfg["security.protocol"] = self.security_protocol
        if self.sasl_mechanism:
            cfg["sasl.mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            cfg["sasl.username"] = self.sasl_username
        if self.sasl_password:
            cfg["sasl.password"] = self.sasl_password
        if self.ssl_ca:
            cfg["ssl.ca.location"] = self.ssl_ca
        return cfg


@dataclass
class Config:
    prefix: str
    bus: str  # kafka | tcp | inproc
    broker_addr: str
    kafka: KafkaSettings
    role: str | None
    input_topics: list[str] = field(default_factory=list)
    output_topics: list[str] = field(default_factory=list)
    http_port: int | None = None
    sim_speed: float = 20.0
    geo_path: str = ""

    def kafka_name(self, suffix: str) -> str:
        return f"{self.prefix.rstrip('_')}_{suffix}"

    def topic(self, logical: str) -> str:
        """Physical Kafka topic or dedicated local transport topic."""
        if self.bus == "kafka":
            return self.kafka_name(CHANNEL_BY_STREAM[logical])
        override = os.environ.get("PRAHARI_TOPIC_" + logical.upper().replace(".", "_").replace("-", "_"))
        if override:
            return override
        return f"{self.prefix}.{logical}"

    def stream(self, logical: str) -> str:
        """Bus address. Kafka resolves the logical stream at the transport boundary."""
        return logical if self.bus == "kafka" else self.topic(logical)

    def group(self, name: str) -> str:
        return self.kafka_name(name) if self.bus == "kafka" else f"{self.prefix}.{name}"

    def describe(self) -> dict:
        """Non-secret view of the resolved config, logged at start-up."""
        return {
            "prefix": self.prefix,
            "bus": self.bus,
            "broker": self.broker_addr if self.bus == "tcp" else None,
            "kafka_bootstrap": self.kafka.bootstrap if self.bus == "kafka" else None,
            "kafka_security": self.kafka.security_protocol,
            "kafka_sasl_mechanism": self.kafka.sasl_mechanism,
            "kafka_sasl_user_set": bool(self.kafka.sasl_username),
            "role": self.role,
            "input_topics": self.input_topics,
            "output_topics": self.output_topics,
            "sim_speed": self.sim_speed,
        }


def _split(v: str | None) -> list[str]:
    return [t.strip() for t in v.split(",") if t.strip()] if v else []


def load(role: str | None = None) -> Config:
    here = os.path.dirname(os.path.abspath(__file__))
    kafka = KafkaSettings(
        bootstrap=env("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP_SERVER", "BOOTSTRAP_SERVERS", "KAFKA_BROKERS", "KAFKA_BROKER"),
        security_protocol=env("KAFKA_SECURITY_PROTOCOL", "SECURITY_PROTOCOL"),
        sasl_mechanism=env("KAFKA_SASL_MECHANISM", "SASL_MECHANISM"),
        sasl_username=env("KAFKA_SASL_USERNAME", "KAFKA_USERNAME", "SASL_USERNAME"),
        sasl_password=env("KAFKA_SASL_PASSWORD", "KAFKA_PASSWORD", "SASL_PASSWORD"),
        ssl_ca=env("KAFKA_SSL_CA", "KAFKA_SSL_CA_LOCATION", "SSL_CA_LOCATION"),
    )
    bus = env("PRAHARI_BUS", default=None) or ("kafka" if kafka.bootstrap else "tcp")
    prefix = env("PRAHARI_PREFIX", "TEAM_PREFIX", default="prahari")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,99}", prefix):
        raise ValueError("PRAHARI_PREFIX must be a Kafka-safe team prefix (letters, digits, underscore or hyphen)")
    if bus == "kafka" and not kafka.bootstrap:
        raise ValueError("Kafka mode requires KAFKA_BOOTSTRAP_SERVERS")
    if bus == "kafka" and any(n.startswith("PRAHARI_TOPIC_") for n in os.environ):
        raise ValueError("PRAHARI_TOPIC_* overrides are unsupported with the fixed Kafka layout")
    return Config(
        prefix=prefix,
        bus=bus,
        broker_addr=env("PRAHARI_BROKER", default="127.0.0.1:9192"),
        kafka=kafka,
        role=role or env("PRAHARI_ROLE"),
        input_topics=_split(env("INPUT_TOPICS", "INPUT_TOPIC", "KAFKA_INPUT_TOPIC", "SOURCE_TOPIC")),
        output_topics=_split(env("OUTPUT_TOPICS", "OUTPUT_TOPIC", "KAFKA_OUTPUT_TOPIC", "SINK_TOPIC")),
        http_port=env_int("PORT", "HTTP_PORT", "PRAHARI_HTTP_PORT", default=0) or None,
        sim_speed=env_float("SIM_SPEED", default=20.0),
        geo_path=env("PRAHARI_GEO", default=os.path.join(here, "..", "data", "geo.json")),
    )

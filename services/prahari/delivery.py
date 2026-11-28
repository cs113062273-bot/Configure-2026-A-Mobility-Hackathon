"""Authenticate native HTTPS callbacks using a signed reference carried by Kafka."""
from __future__ import annotations

import hmac

from .config import env


def native_delivery_key() -> bytes:
    secret = env("PRAHARI_INGEST_TOKEN", "KAFKA_SASL_PASSWORD", "KAFKA_PASSWORD", "SASL_PASSWORD")
    if not secret:
        raise ValueError("Native HTTPS delivery requires PRAHARI_INGEST_TOKEN or the configured Kafka secret")
    return hmac.digest(secret.encode(), b"prahari/native-https-delivery", "sha256")


def delivery_proof(key: bytes, incident_id: str, revision: int) -> str:
    return hmac.digest(key, f"{revision}:{incident_id}".encode(), "sha256").hex()

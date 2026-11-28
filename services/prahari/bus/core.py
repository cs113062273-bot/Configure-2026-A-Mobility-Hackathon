"""Bus abstraction shared by every stage.

Three implementations, one API:
  * KafkaBus  - confluent-kafka against the Condense-managed cluster (production)
  * TcpBus    - client of the local PRAHARI broker (multi-process local runs)
  * InProcBus - same broker core, in-process (tests, single-process runs)
"""
from __future__ import annotations

import json
import zlib
from dataclasses import dataclass
from typing import Any, AsyncIterator, Protocol

PARTITIONS = 6


def partition_for(key: str | None, partitions: int = PARTITIONS) -> int:
    return zlib.crc32((key or "").encode()) % partitions


def dumps(v: Any) -> str:
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False)


@dataclass(slots=True)
class Record:
    topic: str
    offset: int
    key: str | None
    value: dict
    ts: int  # event time, epoch ms
    kafka_partition: int | None = None
    stream: str | None = None

    @property
    def partition(self) -> int:
        return self.kafka_partition if self.kafka_partition is not None else partition_for(self.key)

    def kafka_position(self) -> dict | None:
        if self.kafka_partition is None:
            return None
        return {"topic": self.topic, "partition": self.kafka_partition, "offset": self.offset}


class Bus(Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def produce(self, topic: str, key: str | None, value: dict, ts: int | None = None) -> None: ...
    async def produce_many(self, items: list[tuple[str, str | None, dict]]) -> None: ...
    def subscribe(self, topics: list[str], group: str, start: str = "latest") -> AsyncIterator[Record]: ...
    async def fetch_range(self, topic: str, from_ts: int, to_ts: int, key: str | None = None, limit: int = 20000,
                          wall_from: int | None = None) -> list[Record]: ...

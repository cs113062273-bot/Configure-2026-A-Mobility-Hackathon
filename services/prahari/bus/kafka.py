"""Acknowledged Kafka transport, bounded buffers, explicit processing offsets.

Kafka timestamps are wall time; payload timestamps are event time. Offsets become
committable only after the caller resumes the iterator, following processing/output ACKs.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import json
import logging
import os
import queue
import threading
import time
from typing import AsyncIterator

from ..config import Config
from ..layout import CHANNEL_BY_STREAM, decode, encode
from .core import Record, dumps

log = logging.getLogger("prahari.kafka")


class DeliveryError(RuntimeError):
    """Transport failures stop processing; they are never acknowledged as poison data."""


class KafkaBus:
    def __init__(self, cfg: Config, client_id: str = "prahari") -> None:
        from confluent_kafka import Producer
        self.cfg, self.client_id = cfg, client_id
        self._producer = Producer({
            **cfg.kafka.client_config(), "client.id": cfg.group(client_id),
            "allow.auto.create.topics": False,
            "enable.idempotence": True, "acks": "all", "linger.ms": 5,
            "compression.type": "lz4", "partitioner": "murmur2_random",
            "delivery.timeout.ms": int(os.getenv("KAFKA_DELIVERY_TIMEOUT_MS", "30000")),
            "queue.buffering.max.messages": 20000,
        })
        self._stop = threading.Event()
        self._poller: threading.Thread | None = None
        self._consumers: set[threading.Thread] = set()
        self.resume: dict[tuple[str, int], int] = {}
        self.has_checkpoint = False
        self.assigned = threading.Event()
        self.delivered = self.delivery_errors = self.queue_high_water = 0
        self.unroutable = 0

    async def start(self) -> None:
        def poll() -> None:
            while not self._stop.is_set():
                self._producer.poll(0.01)
        self._poller = threading.Thread(target=poll, daemon=True)
        self._poller.start()

    async def close(self) -> None:
        self._stop.set()
        remaining = await asyncio.to_thread(self._producer.flush, 5)
        for th in list(self._consumers):
            await asyncio.to_thread(th.join, 5)
        if self._poller:
            await asyncio.to_thread(self._poller.join, 1)
        if remaining:
            raise DeliveryError(f"shutdown left {remaining} undelivered records")

    async def produce(self, topic: str, key: str | None, value: dict, ts: int | None = None) -> None:
        if ts is not None and "ts" not in value:
            value = {**value, "ts": ts}
        await self.produce_many([(topic, key, value)])

    async def produce_many(self, items: list[tuple[str, str | None, dict]]) -> None:
        if not items:
            return
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        left, failures = len(items), []

        def complete(err) -> None:
            nonlocal left
            left -= 1
            if err:
                failures.append(str(err))
                self.delivery_errors += 1
            else:
                self.delivered += 1
            if left == 0 and not future.done():
                if failures:
                    future.set_exception(DeliveryError(failures[0]))
                else:
                    future.set_result(None)

        def delivered(err, _msg) -> None:
            loop.call_soon_threadsafe(complete, err)

        deadline = time.monotonic() + 15
        for stream, key, value in items:
            topic = self.cfg.topic(stream)
            data = dumps(encode(stream, value)).encode()
            while True:
                try:
                    self._producer.produce(topic, key=key.encode() if key else None, value=data, on_delivery=delivered)
                    break
                except BufferError:
                    if time.monotonic() >= deadline:
                        raise DeliveryError("producer backpressure exceeded 15 s")
                    await asyncio.sleep(0.01)
                except Exception as exc:
                    raise DeliveryError(str(exc)) from exc
        await future

    async def subscribe_batches(self, topics: list[str], group: str, start: str = "earliest") -> AsyncIterator[list[Record]]:
        from confluent_kafka import Consumer, KafkaException, TopicPartition
        acl = self.cfg.prefix.rstrip("_") + "_"
        if not group.startswith(acl):
            raise ValueError("consumer group must use the team prefix")
        channels = {self.cfg.topic(t): CHANNEL_BY_STREAM[t] for t in topics}
        loop = asyncio.get_running_loop()
        q: asyncio.Queue = asyncio.Queue(maxsize=16)
        stop = threading.Event()
        acknowledgements = queue.SimpleQueue()
        consumer = Consumer({
            **self.cfg.kafka.client_config(), "group.id": group, "client.id": self.cfg.group(self.client_id),
            "allow.auto.create.topics": False,
            "auto.offset.reset": start, "enable.auto.commit": True,
            "enable.auto.offset.store": False, "auto.commit.interval.ms": 1000,
            "fetch.wait.max.ms": 20, "enable.partition.eof": False,
            "session.timeout.ms": int(os.getenv("KAFKA_SESSION_TIMEOUT_MS", "10000")),
            "heartbeat.interval.ms": 3000,
        })

        interrupted = False

        def on_assign(c, parts) -> None:
            if self.has_checkpoint and interrupted:
                raise DeliveryError("stateful consumer lost its assignment; restart to restore state and offsets")
            for tp in parts:
                if self.has_checkpoint:
                    tp.offset = self.resume.get((tp.topic, tp.partition), -2)
                    if tp.offset >= 0:
                        low, high = c.get_watermark_offsets(tp, timeout=5)
                        if not low <= tp.offset <= high:
                            raise DeliveryError("checkpoint offset outside retained input history; refusing silent reset")
            c.assign(parts)
            self.assigned.set()

        def on_revoke(_c, _parts) -> None:
            nonlocal interrupted
            interrupted |= self.assigned.is_set()
            self.assigned.clear()

        def put(value) -> bool:
            fut = asyncio.run_coroutine_threadsafe(q.put(value), loop)
            while not stop.is_set() and not self._stop.is_set():
                try:
                    fut.result(0.1)
                    self.queue_high_water = max(self.queue_high_water, q.qsize())
                    return True
                except concurrent.futures.TimeoutError:
                    pass
            fut.cancel()
            return False

        def run() -> None:
            def store_completed():
                positions = {}
                while not acknowledgements.empty():
                    positions.update(acknowledgements.get_nowait())
                if positions:
                    # A later rebalance must resume current in-memory state, not rewind
                    # again to the startup checkpoint while retaining newer state.
                    self.resume.update(positions)
                    assigned = {(tp.topic, tp.partition) for tp in consumer.assignment()}
                    offsets = [TopicPartition(t, p, o) for (t, p), o in positions.items() if (t, p) in assigned]
                    if offsets:
                        consumer.store_offsets(offsets=offsets)
            try:
                consumer.subscribe(list(channels), on_assign=on_assign, on_revoke=on_revoke, on_lost=on_revoke)
                while not stop.is_set() and not self._stop.is_set():
                    store_completed()
                    msgs = consumer.consume(256, 0.02)
                    if interrupted and self.has_checkpoint:
                        raise DeliveryError("stateful consumer assignment changed; refusing to continue with partial state")
                    batch = []
                    for m in msgs:
                        if m.error():
                            raise KafkaException(m.error())
                        try:
                            value = json.loads(m.value())
                            if not isinstance(value, dict):
                                raise ValueError("expected JSON object")
                        except (TypeError, ValueError):
                            value = {"_raw": (m.value() or b"").decode(errors="replace")}
                        stream = decode(channels[m.topic()], value)
                        if stream is None:
                            self.unroutable += 1
                            if self.unroutable == 1 or self.unroutable % 1000 == 0:
                                log.warning("%s skipped %d records without a valid stream tag, latest at %s[%d]@%d",
                                            self.client_id, self.unroutable, m.topic(), m.partition(), m.offset())
                        raw_ts = value.get("ts", m.timestamp()[1])
                        ts = raw_ts if isinstance(raw_ts, int) and not isinstance(raw_ts, bool) else m.timestamp()[1]
                        batch.append(Record(m.topic(), m.offset(), m.key().decode(errors="replace") if m.key() else None,
                                            value, ts, m.partition(), stream))
                    if batch and not put(batch):
                        break
            except Exception as exc:
                put(exc)
            finally:
                try:
                    if not interrupted:
                        store_completed()
                finally:
                    consumer.close()

        th = threading.Thread(target=run, daemon=True)
        self._consumers.add(th)
        th.start()
        try:
            while not self._stop.is_set():
                batch = await q.get()
                if isinstance(batch, Exception):
                    raise DeliveryError(str(batch)) from batch
                yield batch
                positions = {}
                for rec in batch:
                    positions[(rec.topic, rec.partition)] = rec.offset + 1
                # All Consumer methods stay on its owner thread. Calling store_offsets
                # here can deadlock against consume/callbacks in librdkafka on Windows.
                acknowledgements.put(positions)
        finally:
            stop.set()
            await asyncio.to_thread(th.join, 5)
            self._consumers.discard(th)

    async def subscribe(self, topics: list[str], group: str, start: str = "earliest") -> AsyncIterator[Record]:
        iterator = self.subscribe_batches(topics, group, start)
        try:
            async for batch in iterator:
                for rec in batch:
                    if rec.stream in topics:
                        yield rec
        finally:
            await iterator.aclose()

    async def fetch_range(self, stream: str, from_ts: int, to_ts: int, key: str | None = None, limit: int = 20000,
                          wall_from: int | None = None) -> list[Record]:
        """Finite high-watermark snapshot filtered by event time (which may be unordered).

        Without a wall-time hint scan retained beginnings, needed for simulated time.
        Key lookup uses the producer's default murmur2 partitioner.
        """
        topic = self.cfg.topic(stream)
        channel = CHANNEL_BY_STREAM[stream]

        def work() -> list[Record]:
            from confluent_kafka import Consumer, TopicPartition, KafkaError
            c = Consumer({**self.cfg.kafka.client_config(), "group.id": self.cfg.group(f"{self.client_id}_replay"),
                          "allow.auto.create.topics": False, "auto.offset.reset": "error",
                          "enable.auto.commit": False, "enable.partition.eof": True, "fetch.wait.max.ms": 20})
            try:
                tm = c.list_topics(topic, timeout=10).topics.get(topic)
                if tm is None or tm.error:
                    raise DeliveryError(f"topic unavailable: {topic}")
                parts = list(tm.partitions)
                if key is not None and len(parts) > 1:
                    parts = [murmur2(key.encode()) % len(parts)]
                bounds = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in parts}
                if wall_from is None:
                    tps = [TopicPartition(topic, p, low) for p, (low, high) in bounds.items() if low < high]
                else:
                    tps = c.offsets_for_times([TopicPartition(topic, p, max(0, wall_from)) for p in parts], timeout=10)
                    tps = [tp for tp in tps if tp.offset >= 0 and tp.offset < bounds[tp.partition][1]]
                if not tps:
                    return []
                c.assign(tps)
                ends = {tp.partition: bounds[tp.partition][1] for tp in tps}
                out, done = [], set()
                deadline = time.monotonic() + 30
                while len(done) < len(ends) and time.monotonic() < deadline and len(out) < limit:
                    for m in c.consume(500, 0.1):
                        if m.error():
                            if m.error().code() == KafkaError._PARTITION_EOF:
                                done.add(m.partition())
                                continue
                            raise DeliveryError(str(m.error()))
                        if m.offset() >= ends[m.partition()]:
                            done.add(m.partition())
                            continue
                        if m.offset() == ends[m.partition()] - 1:
                            done.add(m.partition())
                        try:
                            v = json.loads(m.value())
                            if not isinstance(v, dict) or decode(channel, v) != stream:
                                continue
                            ts = int(v.get("ts", m.timestamp()[1]))
                        except (TypeError, ValueError, AttributeError):
                            continue
                        k = m.key().decode(errors="replace") if m.key() else None
                        if from_ts <= ts <= to_ts and (key is None or k == key):
                            out.append(Record(topic, m.offset(), k, v, ts, m.partition(), stream))
                            if len(out) >= limit:
                                break
                if len(done) < len(ends) and len(out) < limit:
                    raise DeliveryError("replay timed out before captured high watermarks")
                return sorted(out, key=lambda r: (r.ts, r.partition, r.offset))
            finally:
                c.close()
        return await asyncio.to_thread(work)

    async def latest(self, stream: str, key: str) -> dict | None:
        """Latest retained record for a key, including an uncompacted changelog tail."""
        topic = self.cfg.topic(stream)
        channel = CHANNEL_BY_STREAM[stream]

        def work():
            from confluent_kafka import Consumer, TopicPartition, KafkaError
            c = Consumer({**self.cfg.kafka.client_config(), "group.id": self.cfg.group(f"{self.client_id}_restore"),
                          "allow.auto.create.topics": False, "auto.offset.reset": "error",
                          "enable.auto.commit": False, "enable.partition.eof": True})
            try:
                tm = c.list_topics(topic, timeout=10).topics.get(topic)
                if tm is None or tm.error:
                    raise DeliveryError(f"checkpoint topic unavailable: {topic}; provision topics first")
                p = murmur2(key.encode()) % len(tm.partitions)
                low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                size = 64
                while high > low:
                    begin = max(low, high - size)
                    c.assign([TopicPartition(topic, p, begin)])
                    found = None
                    deadline = time.monotonic() + 15
                    finished = False
                    while time.monotonic() < deadline:
                        m = c.poll(0.2)
                        if m is None:
                            continue
                        if m.error():
                            if m.error().code() == KafkaError._PARTITION_EOF:
                                finished = True
                                break
                            raise DeliveryError(str(m.error()))
                        if m.offset() >= high:
                            finished = True
                            break
                        if m.key() == key.encode():
                            value = json.loads(m.value()) if m.value() else None
                            if isinstance(value, dict) and decode(channel, value) == stream:
                                found = value
                        if m.offset() == high - 1:
                            finished = True
                            break
                    if not finished:
                        raise DeliveryError("checkpoint restore timed out")
                    if found is not None or begin == low:
                        return found
                    high, size = begin, size * 2
                return None
            finally:
                c.close()
        from confluent_kafka import KafkaException, KafkaError
        for attempt in range(6):
            try:
                return await asyncio.to_thread(work)
            except KafkaException as exc:
                if exc.args[0].code() not in (KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.LEADER_NOT_AVAILABLE):
                    raise
                if attempt == 5:
                    raise
                await asyncio.sleep(.5 * (attempt + 1))


def murmur2(data: bytes) -> int:
    """Kafka's default keyed producer partitioner (positive Java murmur2)."""
    h, i, n = (0x9747b28c ^ len(data)), 0, len(data)
    while n >= 4:
        k = int.from_bytes(data[i:i + 4], "little")
        k = (k * 0x5bd1e995) & 0xffffffff
        k ^= k >> 24
        h = ((h * 0x5bd1e995) ^ ((k * 0x5bd1e995) & 0xffffffff)) & 0xffffffff
        i, n = i + 4, n - 4
    if n:
        h ^= int.from_bytes(data[i:], "little")
        h = (h * 0x5bd1e995) & 0xffffffff
    h ^= h >> 13
    h = (h * 0x5bd1e995) & 0xffffffff
    return (h ^ (h >> 15)) & 0x7fffffff

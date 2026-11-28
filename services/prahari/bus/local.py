"""Local bus clients: in-process and TCP."""
from __future__ import annotations

import asyncio
import itertools
import json
import time
from typing import AsyncIterator

from .broker import BrokerCore
from .core import Record, dumps


def _now_ms() -> int:
    return int(time.time() * 1000)


class InProcBus:
    """Shares one BrokerCore between all stages of a single process."""

    _shared: BrokerCore | None = None

    def __init__(self, core: BrokerCore | None = None) -> None:
        if core is None:
            if InProcBus._shared is None:
                InProcBus._shared = BrokerCore()
            core = InProcBus._shared
        self.core = core

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def produce(self, topic: str, key: str | None, value: dict, ts: int | None = None) -> None:
        self.core.append_many([(topic, key, int(ts if ts is not None else value.get("ts", _now_ms())), dumps(value))])

    async def produce_many(self, items: list[tuple[str, str | None, dict]]) -> None:
        if items:
            self.core.append_many([(t, k, int(v.get("ts", _now_ms())), dumps(v)) for t, k, v in items])

    async def subscribe(self, topics: list[str], group: str, start: str = "latest") -> AsyncIterator[Record]:
        async for batch in self.core.stream(topics, group, start):
            for t, off, key, ts, vjson in batch:
                yield Record(t, off, key, json.loads(vjson), ts)

    async def fetch_range(self, topic: str, from_ts: int, to_ts: int, key: str | None = None, limit: int = 20000,
                          wall_from: int | None = None) -> list[Record]:
        return [Record(topic, o, k, json.loads(v), ts) for o, k, ts, v in self.core.range(topic, from_ts, to_ts, key, limit)]


class TcpBus:
    """Client for prahari.bus.broker over one TCP connection (multiplexed subscriptions)."""

    def __init__(self, addr: str = "127.0.0.1:9192") -> None:
        host, _, port = addr.partition(":")
        self.host, self.port = host, int(port)
        self._ids = itertools.count(1)
        self._subs: dict[int, asyncio.Queue] = {}
        self._ranges: dict[int, asyncio.Future] = {}
        self._writer: asyncio.StreamWriter | None = None
        self._reader_task: asyncio.Task | None = None
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        for attempt in range(60):
            try:
                reader, self._writer = await asyncio.open_connection(self.host, self.port, limit=2**26)
                break
            except OSError:
                await asyncio.sleep(0.25 + attempt * 0.05)
        else:
            raise ConnectionError(f"broker not reachable at {self.host}:{self.port}")
        self._reader_task = asyncio.create_task(self._read(reader))

    async def _read(self, reader: asyncio.StreamReader) -> None:
        while True:
            line = await reader.readline()
            if not line:
                for q in self._subs.values():
                    q.put_nowait(None)
                return
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            op = msg["op"]
            if op == "r":
                q = self._subs.get(msg["s"])
                if q is not None:
                    q.put_nowait(Record(msg["tp"], msg["o"], msg["k"], msg["v"], msg["ts"]))
            elif op in ("range", "stats"):
                fut = self._ranges.pop(msg.get("rid", 0), None)
                if fut and not fut.done():
                    fut.set_result(msg)

    async def _send(self, obj: dict | str) -> None:
        assert self._writer is not None, "call start() first"
        data = obj if isinstance(obj, str) else dumps(obj)
        async with self._lock:
            self._writer.write((data + "\n").encode())
            await self._writer.drain()

    async def close(self) -> None:
        if self._reader_task:
            self._reader_task.cancel()
        if self._writer:
            self._writer.close()

    async def produce(self, topic: str, key: str | None, value: dict, ts: int | None = None) -> None:
        await self.produce_many([(topic, key, value)] if ts is None else [(topic, key, {**value, "ts": value.get("ts", ts)})])

    async def produce_many(self, items: list[tuple[str, str | None, dict]]) -> None:
        if not items:
            return
        recs = ",".join("[%s,%s,%d,%s]" % (json.dumps(t), json.dumps(k), int(v.get("ts", _now_ms())), dumps(v)) for t, k, v in items)
        await self._send('{"op":"produce","recs":[%s]}' % recs)

    async def subscribe(self, topics: list[str], group: str, start: str = "latest") -> AsyncIterator[Record]:
        sid = next(self._ids)
        q: asyncio.Queue = asyncio.Queue()
        self._subs[sid] = q
        await self._send({"op": "sub", "sid": sid, "topics": topics, "group": group, "start": start})
        while True:
            rec = await q.get()
            if rec is None:
                raise ConnectionError("broker connection closed")
            yield rec

    async def fetch_range(self, topic: str, from_ts: int, to_ts: int, key: str | None = None, limit: int = 20000,
                          wall_from: int | None = None) -> list[Record]:
        rid = next(self._ids)
        fut = asyncio.get_running_loop().create_future()
        self._ranges[rid] = fut
        await self._send({"op": "range", "rid": rid, "topic": topic, "from": from_ts, "to": to_ts, "key": key, "limit": limit})
        msg = await asyncio.wait_for(fut, 10)
        return [Record(topic, o, k, v, ts) for o, k, ts, v in msg["recs"]]

    async def stats(self) -> dict:
        rid = next(self._ids)
        fut = asyncio.get_running_loop().create_future()
        self._ranges[rid] = fut
        await self._send({"op": "stats", "rid": rid})
        return (await asyncio.wait_for(fut, 5))["stats"]

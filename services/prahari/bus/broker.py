"""Local Kafka-like broker for development without a cluster.

Semantics kept from Kafka where PRAHARI depends on them:
  * append-only log per topic with monotonically increasing offsets
  * per-key ordering (a single log preserves it trivially)
  * consumer groups with committed positions that survive reconnects
  * start from latest or earliest
  * time-range fetch (Kafka offsetsForTimes + read), used by replay
  * bounded retention per topic

Wire protocol (TCP, JSON lines):
  client → {"op":"produce","recs":[[topic,key,ts,value_json_string],...]}
           {"op":"sub","sid":N,"topics":[...],"group":"g","start":"latest|earliest"}
           {"op":"range","rid":N,"topic":"t","from":ms,"to":ms,"key":k|null,"limit":n}
  server → {"op":"r","s":sid,"tp":topic,"o":offset,"k":key,"ts":ms,"v":<value>}
           {"op":"range","rid":N,"recs":[[offset,key,ts,<value>],...]}
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from collections import deque
from dataclasses import dataclass, field

log = logging.getLogger("prahari.broker")

DEFAULT_RETENTION = int(os.environ.get("PRAHARI_RETENTION", "60000"))
RETENTION_OVERRIDES = {"state.vehicles": 250000, "incidents": 20000, "incidents.ui": 20000}


@dataclass
class Log:
    name: str
    retention: int
    base: int = 0  # offset of entries[0]
    entries: deque = field(default_factory=deque)  # (key, ts, value_json)
    event: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def end(self) -> int:
        return self.base + len(self.entries)

    def append(self, key: str | None, ts: int, vjson: str) -> int:
        off = self.end
        self.entries.append((key, ts, vjson))
        if len(self.entries) > self.retention:
            self.entries.popleft()
            self.base += 1
        return off

    def wake(self) -> None:
        ev = self.event
        self.event = asyncio.Event()
        ev.set()


class BrokerCore:
    def __init__(self) -> None:
        self.logs: dict[str, Log] = {}
        self.positions: dict[tuple[str, str], int] = {}  # (group, topic) -> next offset

    def log(self, topic: str) -> Log:
        lg = self.logs.get(topic)
        if lg is None:
            suffix = topic.split(".", 1)[1] if "." in topic else topic
            lg = Log(topic, RETENTION_OVERRIDES.get(suffix, DEFAULT_RETENTION))
            self.logs[topic] = lg
        return lg

    def append_many(self, recs: list[tuple[str, str | None, int, str]]) -> None:
        touched = set()
        for topic, key, ts, vjson in recs:
            self.log(topic).append(key, ts, vjson)
            touched.add(topic)
        for t in touched:
            self.logs[t].wake()

    def start_position(self, group: str, topic: str, start: str) -> int:
        lg = self.log(topic)
        pos = self.positions.get((group, topic))
        if pos is None:
            pos = lg.base if start == "earliest" else lg.end
        return max(pos, lg.base)

    async def stream(self, topics: list[str], group: str, start: str):
        """Yield batches of (topic, offset, key, ts, vjson) across topics, waiting for new data."""
        pos = {t: self.start_position(group, t, start) for t in topics}
        while True:
            batch = []
            for t in topics:
                lg = self.log(t)
                p = max(pos[t], lg.base)
                n = 0
                while p < lg.end and n < 500:
                    key, ts, vjson = lg.entries[p - lg.base]
                    batch.append((t, p, key, ts, vjson))
                    p += 1
                    n += 1
                pos[t] = p
                self.positions[(group, t)] = p
            if batch:
                yield batch
                await asyncio.sleep(0)
            else:
                waits = [asyncio.ensure_future(self.log(t).event.wait()) for t in topics]
                try:
                    await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    for w in waits:
                        w.cancel()

    def range(self, topic: str, from_ts: int, to_ts: int, key: str | None, limit: int):
        lg = self.log(topic)
        out = []
        for i, (k, ts, vjson) in enumerate(lg.entries):
            if from_ts <= ts <= to_ts and (key is None or k == key):
                out.append((lg.base + i, k, ts, vjson))
                if len(out) >= limit:
                    break
        return out

    def stats(self) -> dict:
        return {t: {"base": lg.base, "end": lg.end} for t, lg in sorted(self.logs.items())}


class BrokerServer:
    def __init__(self, host: str = "127.0.0.1", port: int = 9192) -> None:
        self.core = BrokerCore()
        self.host = host
        self.port = port

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        tasks: list[asyncio.Task] = []
        lock = asyncio.Lock()

        async def send(lines: list[str]) -> None:
            async with lock:
                writer.write("".join(lines).encode())
                await writer.drain()

        async def pump(sid: int, topics: list[str], group: str, start: str) -> None:
            async for batch in self.core.stream(topics, group, start):
                await send(['{"op":"r","s":%d,"tp":%s,"o":%d,"k":%s,"ts":%d,"v":%s}\n' % (sid, json.dumps(t), off, json.dumps(key), ts, vjson) for t, off, key, ts, vjson in batch])

        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                msg = json.loads(line)
                op = msg.get("op")
                if op == "produce":
                    # values arrive parsed; store them as compact JSON so they are relayed verbatim
                    self.core.append_many([(t, k, ts, v if isinstance(v, str) else json.dumps(v, separators=(",", ":"), ensure_ascii=False))
                                           for t, k, ts, v in msg["recs"]])
                elif op == "sub":
                    tasks.append(asyncio.create_task(pump(msg["sid"], msg["topics"], msg["group"], msg.get("start", "latest"))))
                elif op == "range":
                    recs = self.core.range(msg["topic"], msg["from"], msg["to"], msg.get("key"), msg.get("limit", 20000))
                    body = ",".join("[%d,%s,%d,%s]" % (o, json.dumps(k), ts, v) for o, k, ts, v in recs)
                    await send(['{"op":"range","rid":%d,"recs":[%s]}\n' % (msg["rid"], body)])
                elif op == "stats":
                    await send([json.dumps({"op": "stats", "rid": msg.get("rid", 0), "stats": self.core.stats()}) + "\n"])
        except (ConnectionResetError, asyncio.IncompleteReadError):
            pass
        finally:
            for t in tasks:
                t.cancel()
            writer.close()

    async def serve(self) -> None:
        server = await asyncio.start_server(self.handle, self.host, self.port, limit=2**24)
        log.info("broker listening on %s:%d", self.host, self.port)
        async with server:
            await server.serve_forever()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    host, _, port = os.environ.get("PRAHARI_BROKER", "127.0.0.1:9192").partition(":")
    asyncio.run(BrokerServer(host, int(port)).serve())


if __name__ == "__main__":
    main()

"""Geofence, Split, Alert, Merge, Data Utility, Logger and delivery stages.

Rules are shared by local runs and the quota-constrained Condense application.
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from collections import defaultdict
from typing import Any

from ..bus import Record
from ..runtime import Out, Stage

_MANIFEST: dict | None = None


def manifest() -> dict:
    global _MANIFEST
    if _MANIFEST is None:
        here = os.path.dirname(os.path.abspath(__file__))
        path = os.environ.get("PRAHARI_PIPELINE", os.path.join(here, "..", "..", "condense", "pipeline.json"))
        with open(path, encoding="utf-8") as f:
            _MANIFEST = json.load(f)
    return _MANIFEST


def node(name: str) -> dict:
    return manifest()["nodes"][name]


# ------------------------------------------------------------------ rule engine (Split / Alert)
def get_field(obj: Any, path: str) -> Any:
    for part in path.split("."):
        if not isinstance(obj, dict):
            return None
        obj = obj.get(part)
    return obj


def eval_cond(c: dict, rec: dict) -> bool:
    v = get_field(rec, c["field"])
    op, want = c["op"], c.get("value")
    if v is None:
        return False
    try:
        if op in ("=", "Equals"):
            return v == want
        if op in ("!=", "Not Equals"):
            return v != want
        if op in (">", "Greater Than"):
            return float(v) > float(want)
        if op in ("<", "Less Than"):
            return float(v) < float(want)
        if op in ("contains", "Contains"):
            return str(want) in (v if isinstance(v, list) else str(v))
        if op == "between":
            return float(want[0]) <= float(v) <= float(want[1])
    except (TypeError, ValueError):
        return False
    return False


def eval_group(g: dict, rec: dict) -> bool:
    if "all" in g:
        return all(eval_group(x, rec) if ("all" in x or "any" in x) else eval_cond(x, rec) for x in g["all"])
    if "any" in g:
        return any(eval_group(x, rec) if ("all" in x or "any" in x) else eval_cond(x, rec) for x in g["any"])
    return eval_cond(g, rec)


# ------------------------------------------------------------------ Geofence
class Geofence(Stage):
    name = "geofence"
    inputs = ["norm.telemetry"]

    async def setup(self) -> None:
        self.last: dict[str, set[str]] = {}

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        vid = v.get("vehicle_id")
        if "lat" in v and "lon" in v and v.get("schema") != "bms.v1":
            now = {z.id for z in self.geo.zones_at((v["lon"], v["lat"]))}
            prev = self.last.get(vid, set())
            v["zones"] = sorted(now)
            ev = {}
            if now - prev:
                ev["enter"] = sorted(now - prev)
            if prev - now:
                ev["exit"] = sorted(prev - now)
            if ev:
                v["zone_event"] = ev
            if v.get("schema") == "telemetry.v1":
                self.last[vid] = now
        else:
            v["zones"] = sorted(self.last.get(vid, set()))
        return [("geo.telemetry", rec.key, v)]


# ------------------------------------------------------------------ Split
class Split(Stage):
    name = "split"
    inputs = ["geo.telemetry"]

    async def setup(self) -> None:
        cfg = node("split")
        self.profiles = cfg["profiles"]
        self.first = cfg.get("strategy", "first-match") == "first-match"
        self.routed: dict[str, int] = defaultdict(int)

    async def handle(self, topic: str, rec: Record):
        outs: list[Out] = []
        for p in self.profiles:
            if eval_group(p["rules"], rec.value):
                outs.append((p["topic"], rec.key, rec.value if not outs else dict(rec.value)))
                self.routed[p["name"]] += 1
                if self.first:
                    break
        return outs

    def extra_metrics(self) -> dict:
        return dict(self.routed)


# ------------------------------------------------------------------ Alert
class Alert(Stage):
    """Condense Alert utility semantics: rule groups per group-by key, condition must hold for
    Duration seconds of event time; one alert per episode, re-armed when the condition clears
    (plus an optional cooldown)."""

    def __init__(self, ctx, profile: str) -> None:
        super().__init__(ctx)
        self.profile = profile
        cfg = node(profile)
        self.name = profile
        self.inputs = cfg.get("inputs") or [cfg["input"]]
        self.output = cfg["output"]
        self.group_by = cfg.get("group_by", "vehicle_id")
        self.duration_ms = cfg.get("duration_s", 0) * 1000
        self.cooldown_ms = cfg.get("cooldown_s", 0) * 1000
        self.rules = cfg["rules"]["any"]
        self.state: dict[tuple, dict] = {}
        self.fired = 0

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        key = get_field(v, self.group_by)
        ts = v.get("ts", rec.ts)
        outs: list[Out] = []
        for r in self.rules:
            sk = (key, r["name"])
            st = self.state.setdefault(sk, {"since": None, "armed": True, "last": -10**15})
            is_event = v.get("schema") == "event.v1"
            if eval_group(r, v):
                if st["since"] is None or is_event:
                    st["since"] = ts
                    if is_event:
                        st["armed"] = True
                if st["armed"] and ts - st["since"] >= self.duration_ms and ts - st["last"] >= self.cooldown_ms:
                    st["armed"], st["last"] = False, ts
                    self.fired += 1
                    outs.append((self.output, key, {
                        "schema": "alert.v1", "id": f"alr_{self.profile}_{key}_{r['name']}_{ts}", "ts": ts, "vehicle_id": key,
                        "label": v.get("label"), "rule": r["name"], "profile": self.profile,
                        "lat": v.get("lat"), "lon": v.get("lon"), "zones": v.get("zones", []),
                        "observed": {c["field"]: get_field(v, c["field"]) for c in r.get("all", [])},
                    }))
            elif not is_event and r.get("all") and all(get_field(v, c["field"]) is not None for c in r["all"]):
                # Only a record that carries the rule's fields can clear the condition.
                st["since"], st["armed"] = None, True
        return outs

    def extra_metrics(self) -> dict:
        return {"fired": self.fired}


class AlertSafety(Alert):
    def __init__(self, ctx) -> None:
        super().__init__(ctx, "alert-safety")


class AlertBaseline(Alert):
    def __init__(self, ctx) -> None:
        super().__init__(ctx, "alert-baseline")


# ------------------------------------------------------------------ Merge
class Merge(Stage):
    """Two-stream join on a key within a grace period; unmatched records are emitted as
    partials when the grace period expires (timeout strategy: emit-partial)."""

    name = "merge"
    tick_s = 1.0

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        cfg = node("merge")
        self.a, self.b = cfg["source_a"], cfg["source_b"]
        self.inputs = [self.a["topic"], self.b["topic"], "sim.clock"]
        self.output = cfg["output"]
        # grace is defined in event time; locally the sim clock runs SIM_SPEED x faster
        self.grace_wall = cfg["grace_s"] / max(1.0, self.cfg.sim_speed)
        self.grace_event_ms = cfg["grace_s"] * 1000
        self.event_now = 0
        self.has_clock = False
        self.pending: dict[str, list[tuple[float, str, dict]]] = defaultdict(list)
        self.matched = self.partial = 0

    def _merge(self, ra: dict | None, rb: dict | None) -> dict:
        out: dict = {"schema": "fuelrecon.v1", "merged_at": int(self.ctx.clock() * 1000)}
        for suffix, r in (("source_a", ra), ("source_b", rb)):
            if r is not None:
                for k, val in r.items():
                    if k in ("_ln",):
                        continue
                    out[f"{k}_{suffix}"] = val
        src = ra or rb or {}
        out["vehicle_id"] = src.get("vehicle_id")
        out["ts"] = max((r or {}).get("ts", 0) for r in (ra, rb))
        out["match"] = "full" if ra and rb else ("a_only" if ra else "b_only")
        return out

    async def handle(self, topic: str, rec: Record):
        if topic == "sim.clock":
            self.event_now = max(self.event_now, rec.value["ts"])
            self.has_clock = True
            return None
        side = "a" if topic == self.a["topic"] else "b"
        key = rec.value.get(self.a["join_key"] if side == "a" else self.b["join_key"])
        other = "b" if side == "a" else "a"
        for i, (t, s, r) in enumerate(self.pending[key]):
            if s == other and abs(rec.value.get("ts", 0) - r.get("ts", 0)) <= self.grace_event_ms:
                self.pending[key].pop(i)
                self.matched += 1
                ra, rb = (rec.value, r) if side == "a" else (r, rec.value)
                return [(self.output, key, self._merge(ra, rb))]
        self.pending[key].append((self.ctx.clock(), side, rec.value))
        return None

    async def tick(self, now_ms: int):
        outs: list[Out] = []
        now = self.ctx.clock()
        for key, items in list(self.pending.items()):
            keep = []
            for t, s, r in items:
                expired = self.event_now - r.get("ts", self.event_now) > self.grace_event_ms if self.has_clock else now - t > self.grace_wall
                if expired:
                    self.partial += 1
                    outs.append((self.output, key, self._merge(r if s == "a" else None, r if s == "b" else None)))
                else:
                    keep.append((t, s, r))
            if keep:
                self.pending[key] = keep
            else:
                self.pending.pop(key, None)
        return outs

    def extra_metrics(self) -> dict:
        return {"matched": self.matched, "partial": self.partial}


# ------------------------------------------------------------------ Data Utility
class DataUtility(Stage):
    name = "data-utility"

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        cfg = node("data-utility")
        self.inputs = [cfg["input"]]
        self.output = cfg["output"]
        self.ops = cfg["operations"]
        self.native_delivery = os.getenv("PRAHARI_NATIVE_HTTP_OUT") == "1"
        if self.native_delivery:
            from ..delivery import native_delivery_key

            self.delivery_key = native_delivery_key()

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        for op in self.ops:
            f = op["field"]
            if op["op"] == "remove":
                v.pop(f, None)
            elif op["op"] == "add":
                v[f] = op["value"]
            elif op["op"] == "default":
                v.setdefault(f, op["value"])
            elif op["op"] == "rename":
                if f in v:
                    v[op["to"]] = v.pop(f)
        if self.native_delivery:
            from ..delivery import delivery_proof

            v["_delivery_proof"] = delivery_proof(self.delivery_key, v["id"], v["rev"])
        return [(self.output, rec.key, v)]


# ------------------------------------------------------------------ Logger
class Logger(Stage):
    name = "logger"
    inputs = ["dlq"]

    async def setup(self) -> None:
        self.count = 0

    async def handle(self, topic: str, rec: Record):
        self.count += 1
        self.log.warning("DLQ from %s: %s", rec.value.get("origin"), rec.value.get("reason"))
        return None

    def extra_metrics(self) -> dict:
        return {"dlq_total": self.count}


# ------------------------------------------------------------------ HTTP input
class HttpIn(Stage):
    """Webhook receiver: one path per Condense HTTP Input connector."""

    name = "http-in"

    async def setup(self) -> None:
        from aiohttp import web

        cfg = node("http-in")
        self.counts: dict[str, int] = defaultdict(int)
        self.routes = cfg["routes"]
        app = web.Application(client_max_size=4 * 2**20)

        def make(spec: dict):
            async def h(req: web.Request) -> web.Response:
                body = await req.json()
                items = body if isinstance(body, list) else [body]
                if not all(isinstance(it, dict) for it in items):
                    raise web.HTTPBadRequest(text="Expected a JSON object or array of objects")
                outs = []
                for it in items:
                    it.setdefault("ts", int(time.time() * 1000))
                    it["_ln"] = it.get("_ln", []) + [[spec["node"], int(time.time() * 1000)]]
                    outs.append((self.cfg.stream(spec["topic"]), str(it.get(spec["key"], "")), it))
                await self.ctx.bus.produce_many(outs)
                self.counts[spec["node"]] += len(outs)
                return web.json_response({"accepted": len(outs)}, headers={"Access-Control-Allow-Origin": "*"})

            return h

        for path, spec in self.routes.items():
            app.router.add_post(path, make(spec))
        runner = web.AppRunner(app)
        self.web = runner
        await runner.setup()
        port = int(os.environ.get("HTTP_IN_PORT", "8090"))
        await web.TCPSite(runner, os.environ.get("HTTP_IN_HOST", "127.0.0.1"), port).start()
        self.log.info("http-in listening on :%d %s", port, list(self.routes))

    async def close(self) -> None:
        await self.web.cleanup()

    def extra_metrics(self) -> dict:
        return dict(self.counts)


# ------------------------------------------------------------------ HTTP output
class HttpOut(Stage):
    name = "http-out"
    tick_s = 0.25

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        cfg = node("http-out")
        self.inputs = [cfg["input"]]
        self.url = os.environ.get(cfg["url_env"], "http://127.0.0.1:8080/ingest/incidents")
        self.batch: list[dict] = []
        self.batch_size = cfg.get("batch_size", 20)
        self.session = None
        self.delivery_lock = asyncio.Lock()
        self.delivered = self.failed = 0

    async def setup(self) -> None:
        import aiohttp

        token = os.getenv("PRAHARI_INGEST_TOKEN")
        headers = {"Authorization": f"Bearer {token}"} if token else None
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5), headers=headers)

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        v["_ln"] = v.get("_ln", [])[-15:] + [["http-out", int(time.time() * 1000)]]
        v["delivered_via"] = "bundled-http"
        if position := rec.kafka_position():
            v["broker_record"] = position
        # Return only after the receiver acknowledges; otherwise Kafka could commit a
        # buffered batch before a process crash. Native HTTP Output must use the same policy.
        async with self.delivery_lock:
            self.batch.append(v)
            await self._flush()
        return None

    async def _flush(self) -> None:
        if not self.batch:
            return
        payload = list(self.batch)
        for attempt in range(3):
            try:
                async with self.session.post(self.url, json=payload) as r:  # type: ignore[union-attr]
                    if r.status < 300:
                        self.delivered += len(payload)
                        del self.batch[:len(payload)]
                        return
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(0.3 * (attempt + 1))
        self.failed += len(payload)
        from ..bus.kafka import DeliveryError
        raise DeliveryError("HTTP Output exhausted retries; input offsets remain unacknowledged")

    async def tick(self, now_ms: int):
        async with self.delivery_lock:
            await self._flush()
        return None

    async def close(self):
        if self.session:
            await self.session.close()

    def extra_metrics(self) -> dict:
        return {"delivered": self.delivered, "failed": self.failed}


# ------------------------------------------------------------------ MQTT output
def _mqtt_str(s: str) -> bytes:
    b = s.encode()
    return len(b).to_bytes(2, "big") + b


def _mqtt_len(n: int) -> bytes:
    out = bytearray()
    while True:
        byte, n = n % 128, n // 128
        out.append(byte | (0x80 if n else 0))
        if not n:
            return bytes(out)


def mqtt_connect_packet(client_id: str, keepalive: int = 60) -> bytes:
    body = _mqtt_str("MQTT") + bytes([4, 0x02]) + keepalive.to_bytes(2, "big") + _mqtt_str(client_id)
    return bytes([0x10]) + _mqtt_len(len(body)) + body


def mqtt_publish_packet(topic: str, payload: bytes, packet_id: int = 1, dup: bool = False) -> bytes:
    body = _mqtt_str(topic) + packet_id.to_bytes(2, "big") + payload
    return bytes([0x32 | (0x08 if dup else 0)]) + _mqtt_len(len(body)) + body


class MqttOut(Stage):
    """Driver nudges to `prahari/{vehicle_id}/nudge` (MQTT 3.1.1, acknowledged QoS 1). With MQTT_HOST unset
    the shim only counts deliveries; the local gateway relays nudges to the console."""

    name = "mqtt-out"

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        cfg = node("mqtt-out")
        self.inputs = [cfg["input"]]
        self.pattern = cfg["publish_topic"]
        self.host = os.environ.get("MQTT_HOST")
        self.port = int(os.environ.get("MQTT_PORT", "1883"))
        self.writer: asyncio.StreamWriter | None = None
        self.reader: asyncio.StreamReader | None = None
        self.packet_id = 0
        self.last_publish = 0.0
        self.published = self.local = self.failed = 0

    async def _conn(self) -> asyncio.StreamWriter | None:
        if self.writer and time.monotonic() - self.last_publish > 45:
            self.writer.close()
            self.writer = None
        if self.writer is None or self.writer.is_closing():
            try:
                reader, writer = await asyncio.wait_for(asyncio.open_connection(self.host, self.port), 3)
                writer.write(mqtt_connect_packet(f"prahari-{os.getpid()}"))
                await writer.drain()
                ack = await asyncio.wait_for(reader.readexactly(4), 3)
                if ack[0] != 0x20 or ack[3] != 0:
                    raise ConnectionError(f"CONNACK {ack!r}")
                self.writer = writer
                self.reader = reader
            except Exception as e:  # noqa: BLE001
                self.log.warning("mqtt connect failed: %s", e)
                self.writer = None
        return self.writer

    async def handle(self, topic: str, rec: Record):
        v = rec.value
        if not self.host:
            self.local += 1
            return None
        payload = json.dumps({k: val for k, val in v.items() if k != "_ln"}, ensure_ascii=False).encode()
        self.packet_id = self.packet_id % 65535 + 1
        for attempt in range(3):
            try:
                w = await self._conn()
                if w is None or self.reader is None:
                    raise ConnectionError("MQTT broker unavailable")
                w.write(mqtt_publish_packet(self.pattern.format(vehicle_id=v.get("vehicle_id", "unknown")), payload, self.packet_id, bool(attempt)))
                await w.drain()
                ack = await asyncio.wait_for(self.reader.readexactly(4), 3)
                if ack != b"\x40\x02" + self.packet_id.to_bytes(2, "big"):
                    raise ConnectionError("invalid MQTT PUBACK")
                self.last_publish = time.monotonic()
                self.published += 1
                return None
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
                if self.writer:
                    self.writer.close()
                self.writer = self.reader = None
                await asyncio.sleep(.2 * (attempt + 1))
        self.failed += 1
        from ..bus.kafka import DeliveryError
        raise DeliveryError("MQTT publish not acknowledged; input offset remains uncommitted")

    async def close(self):
        if self.writer:
            self.writer.close()
            await self.writer.wait_closed()

    def extra_metrics(self) -> dict:
        return {"published": self.published, "local": self.local, "failed": self.failed, "qos": 1, "broker_configured": bool(self.host)}

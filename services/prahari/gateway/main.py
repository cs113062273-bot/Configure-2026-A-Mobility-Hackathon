"""prahari-gateway: the console's only backend.

  GET  /ws                 snapshot, then a live stream of SourceMessage frames
  POST /ingest/incidents   receives incidents from the Condense HTTP Output connector
  POST /scenario           forwarded to the Condense HTTP Input connector (ctl.scenario)
  POST /feedback           forwarded to the Condense HTTP Input connector (ops.feedback)
  GET  /replay             a vehicle's track for a time range, read back from Kafka by timestamp
  GET  /api/incidents      current incident board (latest revision of each)
  GET  /api/reliability    learned evidence reliability (fusion.reliability)
  GET  /api/pulse          latest pulse
  GET  /healthz

Incidents arrive over HTTP on purpose: that path proves the Condense HTTP Output connector
end to end. Vehicle states, suppressions, pulse, nudges and scenario acks are consumed
directly from their topics. Commands go back through HTTP Input connectors when their URLs
are configured, so the console never writes to Kafka itself.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import sys
import time
from collections import OrderedDict, deque
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, WSMsgType, web

from .. import __version__, config
from ..bus import dumps, make_bus
from ..delivery import delivery_proof, native_delivery_key
from ..layout import KAFKA_RETENTION_MS
from ..playbooks import needs_attention
from ..stats import Reservoir

log = logging.getLogger("prahari.gateway")
MAX_INCIDENTS = 400
MAX_BASELINE_ALERTS = 2000
MAX_SCENARIO_ACKS = 40
VEHICLE_FIELDS_DROP = {"_ln", "zones", "trip_id", "drive_s", "ign", "door_open", "pack_a", "place", "deviation_km", "accel_g"}


def cors(resp: web.StreamResponse) -> web.StreamResponse:
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "content-type"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return resp


def vehicle_source_wall(vehicle: dict) -> int | None:
    lineage = vehicle.get("_ln")
    return lineage[0][1] if lineage else None


class Gateway:
    def __init__(self, stage_health=None) -> None:
        self.cfg = config.load("gateway")
        self.bus = make_bus(self.cfg, "gateway")
        self.vehicles: dict[str, dict] = {}
        self.dirty: set[str] = set()
        self.incidents: OrderedDict[str, dict] = OrderedDict()
        self.suppressed: deque = deque(maxlen=80)
        self.baseline_alerts: deque = deque(maxlen=MAX_BASELINE_ALERTS)
        self.scenario_acks: OrderedDict[str, dict] = OrderedDict()
        self.driver_rested_at: dict[str, int] = {}
        self.pulse: dict | None = None
        self.reliability: dict | None = None
        self.clock_anchors: deque = deque(maxlen=4096)
        self.stage_health = stage_health
        self.tasks: list[asyncio.Task] = []
        self.clients: set[web.WebSocketResponse] = set()
        self.e2e = Reservoir(256)
        self.live_since_ms = int(time.time() * 1000)
        self.ingested = 0
        self.ingest_token = config.env("PRAHARI_INGEST_TOKEN")
        self.urls = {"scenario": config.env("SCENARIO_HTTP_URL"), "feedback": config.env("FEEDBACK_HTTP_URL")}
        self.session: ClientSession | None = None
        self.consume_incidents = os.environ.get("GATEWAY_CONSUME_INCIDENTS") == "1"
        self.native_http = os.environ.get("PRAHARI_NATIVE_HTTP_OUT") == "1"
        self.topology = os.environ.get("PRAHARI_TOPOLOGY", "bundled")
        self.native_key = native_delivery_key() if self.native_http else None
        self.pending_delivery: OrderedDict[tuple[str, int], dict] = OrderedDict()
        self.delivery_arrived = asyncio.Condition()

    # ---------------------------------------------------------------- fan-out
    async def broadcast(self, msg: dict | list) -> None:
        if not self.clients:
            return
        data = dumps(msg)
        dead = []
        for ws in self.clients:
            try:
                await ws.send_str(data)
            except Exception:  # noqa: BLE001
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)

    def open_for(self, vid: str) -> list[str]:
        return [i["id"] for i in self.incidents.values() if i["vehicle_id"] == vid and needs_attention(i)]

    def vehicle_view(self, v: dict) -> dict:
        out = {k: val for k, val in v.items() if k not in VEHICLE_FIELDS_DROP}
        out["open_incidents"] = self.open_for(v["vehicle_id"])
        if (source_wall := vehicle_source_wall(v)) is not None:
            out["source_wall"] = source_wall
        return out

    def vehicle_batch(self, records: list[dict]) -> dict:
        views = [self.vehicle_view(record) for record in records]
        newest_source = max((view["source_wall"] for view in views if "source_wall" in view), default=None)
        return {"type": "vehicles", "data": views, "source_wall": newest_source}

    def receive_vehicle(self, incoming: dict) -> None:
        vid = incoming["vehicle_id"]
        current = self.vehicles.get(vid)
        if current is not None:
            new_wall, old_wall = vehicle_source_wall(incoming), vehicle_source_wall(current)
            if new_wall is not None and old_wall is not None and new_wall != old_wall:
                if new_wall < old_wall:
                    return
            elif incoming["ts"] < current["ts"]:
                return
        self.vehicles[vid] = incoming
        self.dirty.add(vid)

    def pulse_view(self) -> dict | None:
        if self.pulse is None:
            return None
        p = dict(self.pulse)
        p["e2e_ms"] = {
            "p50": round(self.e2e.pct(0.5)) if self.e2e.n else None,
            "p99": round(self.e2e.pct(0.99)) if self.e2e.n else None,
            "n": self.e2e.n,
        }
        return p

    def accept_incident(self, inc: dict, *, restoring: bool = False) -> bool:
        cur = self.incidents.get(inc["id"])
        if cur is not None and cur.get("rev", 0) >= inc.get("rev", 0):
            return False
        inc.pop("_delivery_proof", None)
        if restoring:
            inc["delivered_via"] = "broker-recovery"
        if inc.get("playbook") == "SHORT_FILL" and needs_attention(inc) and not inc.get("fuel_observation"):
            inc = {**inc, "status": "RESOLVED", "impact_inr": 0,
                   "resolution": "Archived for review. This case predates the full-stop fuel observation check."}
        inc = self.after_driver_rest(inc)
        ln = inc.get("_ln") or []
        now = int(time.time() * 1000)
        inc["latency_ms"] = cur.get("latency_ms") if cur else None
        if not restoring and ln and self.live_since_ms <= ln[0][1] <= now:
            inc["_ln"] = ln + [["gateway", now]]
            if inc.get("rev") == 1:
                lat = now - ln[0][1]
                inc["latency_ms"] = lat
                self.e2e.add(lat)
        self.incidents[inc["id"]] = inc
        self.incidents.move_to_end(inc["id"])
        while len(self.incidents) > MAX_INCIDENTS:
            self.incidents.popitem(last=False)
        self.dirty.add(inc["vehicle_id"])
        return True

    def after_driver_rest(self, inc: dict) -> dict:
        if (inc.get("playbook") == "DRIVER_FATIGUE" and needs_attention(inc)
                and inc["opened_at"] <= self.driver_rested_at.get(inc["vehicle_id"], -1)):
            return {**inc, "status": "RESOLVED", "resolution": "The telemetry stream recorded a completed 30-minute rest."}
        return inc

    async def accept_driver_rest(self, signal: dict) -> None:
        vid, ts = signal["vehicle_id"], signal["ts"]
        if ts <= self.driver_rested_at.get(vid, -1):
            return
        self.driver_rested_at[vid] = ts
        updates = []
        for inc_id, current in self.incidents.items():
            if current["vehicle_id"] != vid:
                continue
            closed = self.after_driver_rest(current)
            if closed is current:
                continue
            # Fusion will publish its next revision for hypotheses it still holds.
            self.incidents[inc_id] = closed
            self.dirty.add(vid)
            updates.append({"type": "incident", "data": closed})
        for update in updates:
            await self.broadcast(update)

    # ---------------------------------------------------------------- consumers
    async def consume(self) -> None:
        topics = {self.cfg.stream(t): t for t in ("state.vehicles", "incidents.suppressed", "pulse", "nudges", "ctl.acks",
                                                  "fusion.reliability", "baseline.alerts", "sim.clock", "signals")}
        if self.consume_incidents or self.native_http:
            topics[self.cfg.stream("incidents.ui")] = "incidents.ui"
        # Gateway state is memory-only. A fresh group rebuilds from retention on each start.
        group = self.cfg.group(f"gateway_{os.getpid()}_{time.time_ns()}")
        async for rec in self.bus.subscribe(list(topics), group, "earliest"):
            t, v = topics.get(rec.stream or rec.topic), rec.value
            try:
                if t == "state.vehicles":
                    self.receive_vehicle(v)
                elif t == "incidents.suppressed":
                    lineage = v.get("_ln") or []
                    now = int(time.time() * 1000)
                    if lineage and self.live_since_ms <= lineage[0][1] <= now:
                        v["_ln"] = lineage + [["gateway", now]]
                    if position := rec.kafka_position():
                        v["broker_record"] = position
                    self.suppressed.append(v)
                    await self.broadcast({"type": "suppressed", "data": v})
                elif t == "pulse":
                    self.pulse = v
                    await self.broadcast({"type": "pulse", "data": self.pulse_view()})
                elif t == "nudges":
                    v.pop("_ln", None)
                    v["via"] = "Kafka → gateway"
                    await self.broadcast({"type": "nudge", "data": v})
                elif t == "ctl.acks":
                    ack = {k: v.get(k) for k in (
                        "scenario", "request_id", "ok", "vehicle_id", "label", "ts", "expected_sim_s", "expected_wall_s", "finished_at",
                    )}
                    if request_id := ack["request_id"]:
                        self.scenario_acks[request_id] = ack
                        self.scenario_acks.move_to_end(request_id)
                        if len(self.scenario_acks) > MAX_SCENARIO_ACKS:
                            self.scenario_acks.popitem(last=False)
                    await self.broadcast({"type": "scenario_ack", "data": ack})
                elif t == "fusion.reliability":
                    self.reliability = v
                elif t == "sim.clock" and isinstance(v.get("wall"), int):
                    self.clock_anchors.append((rec.ts, v["wall"]))
                    while self.clock_anchors[0][1] < v["wall"] - KAFKA_RETENTION_MS:
                        self.clock_anchors.popleft()
                elif t == "baseline.alerts":
                    self.baseline_alerts.append(v)
                    await self.broadcast({"type": "baseline", "data": v})
                elif t == "signals" and v.get("type") == "driver.rest":
                    await self.accept_driver_rest(v)
                elif t == "incidents.ui":
                    if position := rec.kafka_position():
                        v["broker_record"] = position
                    if self.native_http:
                        async with self.delivery_arrived:
                            self.pending_delivery[(v["id"], v["rev"])] = v
                            if len(self.pending_delivery) > 2 * MAX_INCIDENTS:
                                self.pending_delivery.popitem(last=False)
                            self.delivery_arrived.notify_all()
                    elif self.accept_incident(v):
                        await self.broadcast({"type": "incident", "data": self.incidents[v["id"]]})
            except Exception as e:  # noqa: BLE001
                log.warning("gateway failed on %s: %s", rec.topic, e)

    async def vehicle_pusher(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            if not self.dirty:
                continue
            ids, self.dirty = self.dirty, set()
            batch = [self.vehicles[i] for i in ids if i in self.vehicles]
            if batch:
                await self.broadcast(self.vehicle_batch(batch))

    # ---------------------------------------------------------------- HTTP
    async def ws(self, req: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse(heartbeat=20, compress=True)
        await ws.prepare(req)
        snap: list[dict] = [{"type": "hello", "data": {"mode": "live", "prefix": self.cfg.prefix, "bus": self.cfg.bus,
                                                      "platform": os.getenv("PRAHARI_PLATFORM", "local"),
                                                      "topology": self.topology, "native_http": self.native_http,
                                                      "server_wall": int(time.time() * 1000)}}]
        if self.vehicles:
            snap.append(self.vehicle_batch(list(self.vehicles.values())))
        snap += [{"type": "suppressed", "data": s} for s in self.suppressed]
        snap += [{"type": "incident", "data": i} for i in self.incidents.values()]
        snap += [{"type": "baseline", "data": a} for a in self.baseline_alerts]
        snap += [{"type": "scenario_ack", "data": a} for a in self.scenario_acks.values()]
        p = self.pulse_view()
        if p:
            snap.append({"type": "pulse", "data": p})
        self.clients.add(ws)
        try:
            await ws.send_str(dumps(snap))
            async for msg in ws:
                if msg.type == WSMsgType.ERROR:
                    break
        finally:
            self.clients.discard(ws)
        return ws

    async def ingest(self, req: web.Request) -> web.Response:
        if not self.native_http and self.ingest_token and not secrets.compare_digest(
            req.headers.get("Authorization", "").encode(), f"Bearer {self.ingest_token}".encode()
        ):
            raise web.HTTPUnauthorized()
        body = await req.json()
        items = body if isinstance(body, list) else [body]
        accepted = 0
        valid = [inc for inc in items if isinstance(inc, dict) and inc.get("schema") == "incident.v1"]
        if self.native_http and not valid:
            raise web.HTTPBadRequest(text="Expected a Kafka incident object or an array of incidents")
        for inc in valid:
            if self.native_http:
                inc = await self.native_incident(inc)
            if inc is not None and self.accept_incident(inc):
                accepted += 1
                self.ingested += 1
                await self.broadcast({"type": "incident", "data": self.incidents[inc["id"]]})
        return cors(web.json_response({"accepted": accepted}))

    async def native_incident(self, submitted: dict) -> dict | None:
        incident_id, revision = submitted.get("id"), submitted.get("rev")
        proof = submitted.get("_delivery_proof")
        if proof is None:
            # A new native consumer may encounter records from before this release.
            return None
        if not (isinstance(incident_id, str) and type(revision) is int and isinstance(proof, str)):
            raise web.HTTPUnauthorized()
        if not secrets.compare_digest(proof.encode(), delivery_proof(self.native_key, incident_id, revision).encode()):
            raise web.HTTPUnauthorized()
        current = self.incidents.get(incident_id)
        if current is not None and current["rev"] >= revision:
            return None
        reference = (incident_id, revision)
        async with self.delivery_arrived:
            try:
                await asyncio.wait_for(self.delivery_arrived.wait_for(lambda: reference in self.pending_delivery), timeout=4)
            except TimeoutError:
                raise web.HTTPServiceUnavailable(text="Waiting for the Kafka record on the gateway") from None
            inc = self.pending_delivery[reference]
        now = int(time.time() * 1000)
        return {**inc, "delivered_via": "condense-native-http", "_ln": [*inc.get("_ln", []), ["native-http-out", now]]}

    async def forward(self, kind: str, topic: str, key_field: str, req: web.Request) -> web.Response:
        body = await req.json()
        body.setdefault("ts", int(time.time() * 1000))
        url = self.urls.get(kind)
        if url and self.session:
            async with self.session.post(url, json=body) as r:
                ok = r.status < 300
                return cors(web.json_response({"ok": ok, "via": "condense-http-input"}, status=200 if ok else 502))
        body["_ln"] = [["gateway", int(time.time() * 1000)]]
        await self.bus.produce(self.cfg.stream(topic), str(body.get(key_field, "")), body)
        return cors(web.json_response({"ok": True, "via": "direct"}))

    async def scenario(self, req: web.Request) -> web.Response:
        return await self.forward("scenario", "ctl.scenario", "scenario", req)

    async def feedback(self, req: web.Request) -> web.Response:
        return await self.forward("feedback", "ops.feedback", "incident_id", req)

    async def replay(self, req: web.Request) -> web.Response:
        vid = req.query.get("vehicle_id", "")
        now = (self.pulse or {}).get("ts") or int(time.time() * 1000)
        to_ts = int(req.query.get("to", now))
        from_ts = int(req.query.get("from", to_ts - 30 * 60_000))
        wall_from = None
        if self.cfg.bus == "kafka" and self.clock_anchors:
            # A single linear wall/event-time mapping breaks when a simulator restarts
            # or pauses. Persisted clock anchors preserve replay across those gaps.
            anchors = list(self.clock_anchors)
            prior = [ts for ts, _ in anchors if ts <= from_ts]
            if prior:
                floor = max(prior)
                wall_from = min(wall for ts, wall in anchors if ts >= floor) - 5000
        recs = await self.bus.fetch_range(self.cfg.stream("state.vehicles"), from_ts, to_ts, key=vid, limit=5000, wall_from=wall_from)
        pts = [[r.value["ts"], r.value["lat"], r.value["lon"], r.value.get("speed_kmh", 0)] for r in recs if r.value.get("vehicle_id") == vid]
        step = max(1, len(pts) // 400)
        return cors(web.json_response({"vehicle_id": vid, "from": from_ts, "to": to_ts, "points": pts[::step]}))

    async def api_incidents(self, _: web.Request) -> web.Response:
        return cors(web.json_response(list(self.incidents.values())))

    async def api_reliability(self, _: web.Request) -> web.Response:
        return cors(web.json_response(self.reliability or {"entries": []}))

    async def api_pulse(self, _: web.Request) -> web.Response:
        return cors(web.json_response(self.pulse_view() or {}))

    async def healthz(self, _: web.Request) -> web.Response:
        source_times = [(v.get("_ln") or [["", 0]])[0][1] for v in self.vehicles.values()]
        stages = self.stage_health() if self.stage_health else {}
        if self.topology == "canvas":
            pulse = self.pulse or {}
            active = {stage["id"] for stage in pulse.get("stages", [])} if int(time.time() * 1000) - pulse.get("wall", 0) < 12_000 else set()
            stages.update({role: role in active for role in ("fleetsim", "normalizer")})
        ready = all(stages.values()) and bool(self.tasks) and all(not task.done() for task in self.tasks)
        if self.cfg.bus == "kafka":
            ready = ready and self.bus.assigned.is_set()
        return cors(web.json_response({"ok": ready, "version": __version__, "roles": stages, "vehicles": len(self.vehicles), "incidents": len(self.incidents), "clients": len(self.clients),
                                       "topology": self.topology, "native_http": self.native_http,
                                       "ingested": self.ingested, "bus": self.cfg.bus, "started_wall": self.live_since_ms,
                                       "oldest_source_wall": min(source_times, default=0), "newest_source_wall": max(source_times, default=0)},
                                      status=200 if ready else 503))

    async def options(self, _: web.Request) -> web.Response:
        return cors(web.Response())

    def app(self) -> web.Application:
        app = web.Application(client_max_size=8 * 2**20)
        app.add_routes([
            web.get("/ws", self.ws), web.post("/ingest/incidents", self.ingest), web.post("/scenario", self.scenario),
            web.post("/feedback", self.feedback), web.get("/replay", self.replay), web.get("/api/incidents", self.api_incidents),
            web.get("/api/reliability", self.api_reliability), web.get("/api/pulse", self.api_pulse), web.get("/healthz", self.healthz),
            web.route("OPTIONS", "/{tail:.*}", self.options),
        ])
        dist = Path(os.environ.get("FRONTEND_DIST", Path(__file__).resolve().parents[3] / "frontend" / "dist"))
        if (dist / "index.html").exists():
            async def index(_: web.Request) -> web.FileResponse:
                return web.FileResponse(dist / "index.html")
            app.router.add_get("/", index)
            app.router.add_static("/", dist, show_index=False)
        app.on_startup.append(self._startup)
        app.on_cleanup.append(self._cleanup)
        return app

    async def _startup(self, app: web.Application) -> None:
        await self.bus.start()
        self.session = ClientSession(timeout=ClientTimeout(total=5))
        # Recover the incident board even when HTTP Output has already committed delivery.
        if self.cfg.bus == "kafka" and not self.consume_incidents:
            recs = await self.bus.fetch_range(self.cfg.stream("incidents.ui"), 0, 2**62, limit=20000)
            for rec in recs:
                if position := rec.kafka_position():
                    rec.value["broker_record"] = position
                self.accept_incident(rec.value, restoring=True)
        self.tasks = [asyncio.create_task(self.consume()), asyncio.create_task(self.vehicle_pusher())]

    async def _cleanup(self, app: web.Application) -> None:
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.session:
            await self.session.close()
        await self.bus.close()


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    port = int(os.environ.get("GATEWAY_PORT", "8080"))
    web.run_app(Gateway().app(), host=os.environ.get("GATEWAY_HOST", "127.0.0.1"), port=port, print=lambda *_: log.info("gateway on :%d", port))


if __name__ == "__main__":
    main()

"""Run one PRAHARI role: `python -m prahari.run --role fusion-engine`.

This is the container entrypoint for every Condense custom application. Topic names, the
Kafka bootstrap and credentials come from environment variables (see config.py for the
accepted aliases). A comma-separated list runs several stages in one process:
`--role trip-state,fuel-forensics,driver-risk`."""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import secrets
import signal
import sys

from . import config
from .registry import ROLES, stage_class
from .runtime import Runner, build_ctx


MANAGED_ROLES = ("condense", "condense-core", "condense-source", "condense-normalizer")


def managed_roles(native_http: bool = False, native_mqtt: bool = False, *, profile: str = "condense") -> list[str]:
    if profile == "condense-source":
        return ["fleetsim"]
    if profile == "condense-normalizer":
        return ["normalizer"]
    excluded = {role for role, native in (("http-out", native_http), ("mqtt-out", native_mqtt)) if native}
    if profile == "condense-core":
        excluded.update(("fleetsim", "normalizer"))
        return [role for role in ROLES if role not in excluded]
    return [role for role in ROLES if role != "fleetsim" and role not in excluded] + ["fleetsim"]


def managed_environment(profile: str = "condense") -> None:
    os.environ.setdefault("PRAHARI_PLATFORM", "condense")
    os.environ.setdefault("PRAHARI_BUS", "kafka")
    os.environ.setdefault("PRAHARI_PREFIX", "prahari")
    os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "20.219.168.118:9093")
    os.environ.setdefault("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    os.environ.setdefault("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
    os.environ.setdefault("KAFKA_SASL_USERNAME", "prahari")
    os.environ.setdefault("KAFKA_SESSION_TIMEOUT_MS", "30000")
    gateway_port = config.env("PORT", "GATEWAY_PORT", "HTTP_PORT", default="8080")
    if profile in ("condense-source", "condense-normalizer"):
        os.environ.setdefault("HTTP_PORT", gateway_port)
    os.environ["PRAHARI_TOPOLOGY"] = "canvas" if profile == "condense-core" else "bundled"
    os.environ["GATEWAY_PORT"] = gateway_port
    http_port = os.environ.setdefault("HTTP_IN_PORT", "8090")
    if profile in ("condense", "condense-core"):
        for route in ("fuelcard", "dispatch", "scenario", "feedback"):
            os.environ.setdefault(f"{route.upper()}_HTTP_URL", f"http://127.0.0.1:{http_port}/{route}")
    os.environ.setdefault("GATEWAY_INGEST_URL", f"http://127.0.0.1:{gateway_port}/ingest/incidents")
    if os.getenv("PRAHARI_NATIVE_HTTP_OUT") != "1":
        os.environ.setdefault("PRAHARI_INGEST_TOKEN", secrets.token_urlsafe(32))
    if not config.load("condense").kafka.sasl_password and os.environ["KAFKA_SECURITY_PROTOCOL"].upper().startswith("SASL"):
        raise ValueError("Set KAFKA_SASL_PASSWORD in Condense runtime ENVs")


async def run_roles(roles: list[str], *, gateway: bool = False) -> None:
    """Run one or more stages in this process. Several roles in one container
    (PRAHARI_ROLE=trip-state,fuel-forensics,...) is the compact layout for environments with a
    tight node quota; each stage still keeps its own consumer group, metrics and lineage name."""
    runners, buses = [], []
    tasks = []
    http = stopper = None
    group_port = config.load(roles[0]).http_port if len(roles) > 1 and not gateway else None

    def stage_health():
        return {r.stage.name: r.ready and all(not t.done() for t in r.tasks) and
                (r.cfg.bus != "kafka" or not r.stage.inputs or r.bus.assigned.is_set()) for r in runners}

    try:
        for role in roles:
            cfg = config.load(role)
            if len(roles) > 1 or gateway:
                cfg.http_port = None
            ctx = build_ctx(cfg, name=role)
            await ctx.bus.start()
            buses.append(ctx.bus)
            runners.append(Runner(stage_class(role)(ctx)))
            logging.getLogger("prahari").info("starting %s: %s", role, cfg.describe())
        watched = []
        if gateway or group_port:
            from aiohttp import web

            if gateway:
                from .gateway.main import Gateway
                console = Gateway(stage_health=stage_health)
                app = console.app()
                port = int(os.environ["GATEWAY_PORT"])
            else:
                async def health(_):
                    roles_ready = stage_health()
                    ready = all(roles_ready.values())
                    return web.json_response({"ok": ready, "roles": roles_ready}, status=200 if ready else 503)
                app = web.Application()
                app.router.add_get("/healthz", health)
                port = group_port
            http = web.AppRunner(app)
            await http.setup()
            await web.TCPSite(http, "0.0.0.0", port).start()
            if gateway:
                watched.extend(console.tasks)
        tasks = [asyncio.create_task(r.run()) for r in runners]
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        def shutdown(*_):
            loop.call_soon_threadsafe(stop.set)
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, shutdown)
        stopper = asyncio.create_task(stop.wait())
        done, _ = await asyncio.wait(tasks + watched + [stopper], return_when=asyncio.FIRST_COMPLETED)
        if stopper in done:
            await asyncio.gather(*(r.checkpoint() for r in runners if r.checkpoint_enabled and r.ready))
        for task in tasks + watched:
            if task in done:
                task.result()
    except BaseException:
        logging.getLogger("prahari").exception("role process stopping")
        raise
    finally:
        for task in tasks:
            task.cancel()
        try:
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 10)
        except asyncio.TimeoutError:
            logging.getLogger("prahari").error("stage shutdown exceeded 10 s")
        if stopper:
            stopper.cancel()
        try:
            if http:
                await http.cleanup()
        finally:
            await asyncio.gather(*(b.close() for b in buses))


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="prahari.run")
    ap.add_argument("--role", default=os.environ.get("PRAHARI_ROLE"), help=f"one of: {', '.join(ROLES)}, gateway, broker, {', '.join(MANAGED_ROLES)}")
    args = ap.parse_args(argv)
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
    if not args.role:
        ap.error("--role or PRAHARI_ROLE is required")
    if args.role == "broker":
        from .bus.broker import main as broker_main
        return broker_main()
    if args.role == "gateway":
        from .gateway.main import main as gw_main
        return gw_main()
    managed = args.role in MANAGED_ROLES
    if managed:
        managed_environment(args.role)
        roles = managed_roles(os.getenv("PRAHARI_NATIVE_HTTP_OUT") == "1", os.getenv("PRAHARI_NATIVE_MQTT_OUT") == "1", profile=args.role)
    else:
        roles = [r.strip() for r in args.role.split(",") if r.strip()]
    unknown = [r for r in roles if r not in ROLES]
    if unknown:
        ap.error(f"unknown role(s) {unknown}")
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(run_roles(roles, gateway=args.role in ("condense", "condense-core")))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

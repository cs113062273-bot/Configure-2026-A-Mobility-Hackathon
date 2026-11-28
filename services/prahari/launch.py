"""Run the whole PRAHARI pipeline locally.

    python -m prahari.launch            broker + one process per role + gateway (default)
    python -m prahari.launch --inproc   everything in one process over the in-process bus

The topology mirrors the Condense pipeline: fleetsim POSTs fuel-card transactions and
dispatches to the HTTP Input stand-in, incidents reach the gateway through the HTTP Output
stand-in, and the gateway forwards scenario and feedback commands to HTTP Input. Open
http://127.0.0.1:8080/?source=live once the frontend is built (npm run build), or run the
Vite dev server with ?source=live&gateway=http://127.0.0.1:8080.
"""
from __future__ import annotations

import argparse
import json
import asyncio
import os
import socket
import subprocess
import sys
import time

from .registry import ROLES

HTTP_IN = "http://127.0.0.1:{port}"


def local_env(args: argparse.Namespace) -> dict[str, str]:
    base = HTTP_IN.format(port=args.http_in_port)
    env = {
        "PRAHARI_PREFIX": args.prefix,
        "PRAHARI_BROKER": f"127.0.0.1:{args.broker_port}",
        "HTTP_IN_PORT": str(args.http_in_port),
        "GATEWAY_PORT": str(args.gateway_port),
        "GATEWAY_INGEST_URL": f"http://127.0.0.1:{args.gateway_port}/ingest/incidents",
        "FUELCARD_HTTP_URL": f"{base}/fuelcard",
        "DISPATCH_HTTP_URL": f"{base}/dispatch",
        "SCENARIO_HTTP_URL": f"{base}/scenario",
        "FEEDBACK_HTTP_URL": f"{base}/feedback",
        "SIM_SPEED": str(args.speed),
        "SIM_AUTOPILOT_S": str(args.autopilot),
        "PYTHONUNBUFFERED": "1",
    }
    return env


def wait_port(port: int, timeout: float = 15.0) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.2)
    raise RuntimeError(f"port {port} did not open")


def multiprocess(args: argparse.Namespace) -> None:
    env = {**os.environ, **local_env(args), "PRAHARI_BUS": args.bus}
    py = sys.executable
    procs: list[tuple[str, subprocess.Popen]] = []
    logdir = os.path.abspath(args.logs)
    os.makedirs(logdir, exist_ok=True)

    def spawn(role: str) -> None:
        out = open(os.path.join(logdir, f"{role}.log"), "w", encoding="utf-8")
        p = subprocess.Popen([py, "-m", "prahari.run", "--role", role], env=env, stdout=out, stderr=subprocess.STDOUT,
                             cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        procs.append((role, p))
        out.close()

    if args.bus == "tcp":
        spawn("broker")
        wait_port(args.broker_port)
    order = (["normalizer,geofence,split", "trip-state,fuel-forensics,driver-risk,battery-guardian,health-prognostics,load-watch",
              "fusion-engine,narrator,data-utility,fleet-pulse", "http-in,http-out,mqtt-out,alert-safety,alert-baseline,merge,logger", "fleetsim"]
             if args.compact else [r for r in ROLES if r != "fleetsim"] + ["fleetsim"])
    for role in order:
        spawn(role)
    spawn("gateway")
    with open(os.path.join(logdir, "processes.json"), "w", encoding="utf-8") as f:
        json.dump({"prefix": args.prefix, "launcher_pid": os.getpid(), "roles": [{"role": r, "pid": p.pid} for r, p in procs]}, f, indent=2)
    wait_port(args.gateway_port)
    print(f"PRAHARI running: {len(procs)} processes, logs in {logdir}")
    print(f"  console  http://127.0.0.1:{args.gateway_port}/?source=live")
    print(f"  health   http://127.0.0.1:{args.gateway_port}/healthz")
    try:
        started = time.monotonic()
        while True:
            time.sleep(1)
            if args.duration and time.monotonic() - started >= args.duration:
                break
            for role, p in procs:
                if p.poll() is not None:
                    print(f"{role} exited with {p.returncode}; see {logdir}/{role}.log")
                    raise KeyboardInterrupt
    except KeyboardInterrupt:
        pass
    finally:
        for _, p in reversed(procs):
            if p.poll() is None:
                if os.name == "nt":
                    subprocess.run(["taskkill", "/PID", str(p.pid), "/T", "/F"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                else:
                    p.terminate()
        for _, p in procs:
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()


async def inproc_main(args: argparse.Namespace) -> None:
    os.environ.update(local_env(args))
    os.environ["PRAHARI_BUS"] = "inproc"
    from aiohttp import web

    from . import config
    from .gateway.main import Gateway
    from .registry import stage_class
    from .runtime import Runner, build_ctx

    runners = []
    for role in [r for r in ROLES if r != "fleetsim"] + ["fleetsim"]:
        cfg = config.load(role)
        cfg.http_port = None
        ctx = build_ctx(cfg, name=role)
        runners.append(Runner(stage_class(role)(ctx)))
    app_runner = web.AppRunner(Gateway().app())
    await app_runner.setup()
    await web.TCPSite(app_runner, "127.0.0.1", args.gateway_port).start()
    print(f"PRAHARI running in one process: console http://127.0.0.1:{args.gateway_port}/?source=live")
    await asyncio.gather(*(r.run() for r in runners))


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="prahari.launch")
    ap.add_argument("--inproc", action="store_true")
    ap.add_argument("--bus", choices=("tcp", "kafka"), default=os.environ.get("PRAHARI_BUS", "tcp"))
    ap.add_argument("--compact", action="store_true", help="co-locate roles in 6 processes; every stage still uses Kafka and its own group")
    ap.add_argument("--duration", type=float, default=0, help="stop after N wall seconds (0 = until interrupted)")
    ap.add_argument("--prefix", default=os.environ.get("PRAHARI_PREFIX", "prahari"))
    ap.add_argument("--speed", type=float, default=float(os.environ.get("SIM_SPEED", 20)))
    ap.add_argument("--autopilot", type=float, default=float(os.environ.get("SIM_AUTOPILOT_S", 0)),
                    help="inject the next scenario every N wall seconds (0 = only on request)")
    ap.add_argument("--broker-port", type=int, default=9192)
    ap.add_argument("--http-in-port", type=int, default=8090)
    ap.add_argument("--gateway-port", type=int, default=8080)
    ap.add_argument("--logs", default=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".logs"))
    args = ap.parse_args(argv)
    if args.inproc:
        if sys.platform == "win32":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        try:
            asyncio.run(inproc_main(args))
        except KeyboardInterrupt:
            pass
    else:
        multiprocess(args)


if __name__ == "__main__":
    main()

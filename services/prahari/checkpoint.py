"""Safe, versioned JSON graph checkpoints (no pickle or dynamic class loading).

Preserves shared references: fusion's incident index must point to the same Hyp objects
as its hypothesis table. Only explicitly registered PRAHARI data classes can be restored.
Checkpoints pair detector state with input offsets and are acknowledged before use.
"""
from __future__ import annotations

import base64
from collections import OrderedDict, defaultdict, deque
import json
import math
import os
from pathlib import Path
import random
from tempfile import NamedTemporaryFile
import zlib

VERSION = 2
ROLES = {"fleetsim", "normalizer", "trip-state", "fuel-forensics", "driver-risk", "battery-guardian", "health-prognostics",
         "load-watch", "fusion-engine", "narrator", "fleet-pulse", "geofence", "alert-safety", "alert-baseline", "merge"}
EXCLUDE = {"ctx", "cfg", "geo", "log", "_session", "http_urls", "_last_wall", "_http_tasks", "_http_semaphore"}
EXCLUDE |= {"name", "inputs", "output", "ops", "rules", "profile", "group_by", "duration_ms", "cooldown_ms", "grace_wall",
            "a", "b", "first", "profiles", "native_observer", "speed", "hz", "tick_s", "autopilot_s", "_next_auto"}


def classes() -> dict:
    from .geo import Path
    from .stats import Reservoir, RollingRobust, WindowRegression
    from .stages.common import Dispatch, StopEpisode, StopTracker
    from .stages.normalizer import LRU
    from .stages.trip_state import VehicleTrip
    from .stages.fuel_forensics import FuelState
    from .stages.driver_risk import DriverState
    from .stages.battery_guardian import Pack
    from .stages.load_watch import LoadState
    from .stages.fusion import Vehicle, Hyp
    from .fleetsim.model import Fleet, Vehicle as SimVehicle
    from .fleetsim.scenarios import SCENARIOS
    return {f"{c.__module__}:{c.__qualname__}": c for c in (Path, Reservoir, RollingRobust, WindowRegression, Dispatch, StopEpisode,
                                   StopTracker, LRU, VehicleTrip, FuelState, DriverState, Pack, LoadState, Vehicle, Hyp, Fleet, SimVehicle, *SCENARIOS.values())}


def cohort_features():
    from .stats import RollingRobust
    return {k: RollingRobust(400) for k in ("rate", "spread", "dv")}


FACTORIES = {"int": int, "list": list, "dict": dict, "cohort": cohort_features}


def pack(stage, offsets: dict) -> dict:
    from .playbooks import Playbook
    from .geo import Geo, Route, Zone
    registered = classes()
    nodes, memo = [], {}

    def enc(x):
        if x is None or isinstance(x, (bool, int, str)):
            return x
        if isinstance(x, float):
            return x if math.isfinite(x) else {"float": str(x)}
        if isinstance(x, Playbook):
            return {"playbook": x.id}
        if isinstance(x, Geo):
            return {"geo": True}
        if isinstance(x, Route):
            return {"route": x.id}
        if isinstance(x, Zone):
            return {"zone": x.id}
        if id(x) in memo:
            return {"ref": memo[id(x)]}
        idx = len(nodes)
        memo[id(x)] = idx
        n = {}
        nodes.append(n)
        if isinstance(x, random.Random):
            n.update(type="rng", state=enc(x.getstate()))
        elif isinstance(x, dict):
            typ = "defaultdict" if isinstance(x, defaultdict) else "LRU" if type(x).__name__ == "LRU" else "OrderedDict" if isinstance(x, OrderedDict) else "dict"
            n.update(type=typ, items=[[enc(k), enc(v)] for k, v in x.items()])
            if typ == "LRU":
                n["cap"] = x.cap
            if typ == "defaultdict":
                factory = x.default_factory
                n["factory"] = next((k for k, v in FACTORIES.items() if factory is v), "cohort")
        elif isinstance(x, (list, tuple, deque, set, frozenset)):
            n.update(type=type(x).__name__, items=[enc(v) for v in x])
            if isinstance(x, deque):
                n["maxlen"] = x.maxlen
        elif type(x) in registered.values():
            n.update(type="object", cls=f"{type(x).__module__}:{type(x).__qualname__}", attrs=enc(vars(x)))
        else:
            raise TypeError(f"unregistered checkpoint value: {type(x).__name__}")
        return {"ref": idx}

    root = enc({k: v for k, v in vars(stage).items() if k not in EXCLUDE})
    raw = json.dumps({"root": root, "nodes": nodes}, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    blob = base64.b64encode(zlib.compress(raw, 3)).decode()
    if len(blob) > 16000000:
        raise ValueError(f"checkpoint {stage.name} exceeds 16 MB state budget")
    return {"schema": "checkpoint.v1", "version": VERSION, "role": stage.name,
            "positions": [[t, p, o] for (t, p), o in offsets.items()], "state": blob}


def restore(stage, snapshot: dict) -> dict:
    from .playbooks import PLAYBOOKS
    if snapshot.get("schema") != "checkpoint.v1" or snapshot.get("version") != VERSION or snapshot.get("role") != stage.name:
        raise ValueError("incompatible checkpoint; use a fresh prefix for a schema upgrade")
    raw = zlib.decompress(base64.b64decode(snapshot["state"]))
    graph, memo = json.loads(raw), {}
    nodes, registered = graph["nodes"], classes()

    def dec(x):
        if not isinstance(x, dict):
            return x
        if "playbook" in x:
            return PLAYBOOKS[x["playbook"]]
        if "float" in x:
            return float(x["float"])
        if "geo" in x:
            return stage.geo
        if "route" in x:
            return stage.geo.routes[x["route"]]
        if "zone" in x:
            return stage.geo.zone_by_id[x["zone"]]
        idx = x["ref"]
        if idx in memo:
            return memo[idx]
        n, val = nodes[idx], None
        typ = n["type"]
        if typ == "rng":
            val = random.Random()
            memo[idx] = val
            val.setstate(dec(n["state"]))
            return val
        if typ == "object":
            val = object.__new__(registered[n["cls"]])
            memo[idx] = val
            val.__dict__.update(dec(n["attrs"]))
            return val
        if typ in ("dict", "OrderedDict", "defaultdict", "LRU"):
            val = {} if typ == "dict" else OrderedDict() if typ == "OrderedDict" else defaultdict(FACTORIES[n["factory"]]) if typ == "defaultdict" else registered["prahari.stages.normalizer:LRU"](n["cap"])
            memo[idx] = val
            for k, v in n["items"]:
                val[dec(k)] = dec(v)
        elif typ in ("tuple", "frozenset"):
            val = (tuple if typ == "tuple" else frozenset)(dec(v) for v in n["items"])
            memo[idx] = val
        elif typ in ("list", "set", "deque"):
            val = [] if typ == "list" else set() if typ == "set" else deque(maxlen=n["maxlen"])
            memo[idx] = val
            for v in n["items"]:
                (val.add if typ == "set" else val.append)(dec(v))
        else:
            raise ValueError(f"unknown checkpoint node {typ}")
        return val

    state = dec(graph["root"])
    if {"ctx", "cfg", "geo", "log", "_session"}.intersection(state):
        raise ValueError("checkpoint cannot replace runtime dependencies")
    vars(stage).update({k: v for k, v in state.items() if k not in EXCLUDE})
    return {(t, p): o for t, p, o in snapshot["positions"]}


async def read_snapshot(bus, topic, role):
    snap = await bus.latest(topic, role)
    if not snap or "chunks" not in snap:
        return snap
    pieces = []
    for index in range(snap["chunks"]):
        chunk = await bus.latest(topic, f"{role}.chunk.{snap['bank']}.{index}")
        if not chunk or chunk.get("generation") != snap["generation"]:
            raise ValueError("incomplete checkpoint generation; refusing mixed state and offsets")
        pieces.append(chunk["data"])
    return {**snap, "state": "".join(pieces)}


async def write_snapshot(bus, topic, snap, bank, generation):
    """Double-buffered chunks, then commit manifest; partial writes keep the old bank valid.

    Each record stays below Kafka's default message limit. On the Sandbox the broker
    removes old generations by time-based retention.
    """
    blob = snap["state"]
    pieces = [blob[i:i + 500000] for i in range(0, len(blob), 500000)]
    role = snap["role"]
    await bus.produce_many([(topic, f"{role}.chunk.{bank}.{i}", {"schema": "checkpoint_chunk.v1", "ts": snap["ts"],
                            "generation": generation, "data": data}) for i, data in enumerate(pieces)])
    manifest = {k: v for k, v in snap.items() if k != "state"}
    manifest.update(chunks=len(pieces), bank=bank, generation=generation)
    await bus.produce(topic, role, manifest)


def local_snapshot_path(cfg, role: str) -> Path | None:
    root = os.getenv("PRAHARI_CHECKPOINT_DIR")
    return Path(root) / cfg.kafka_name(role) / "latest.json" if root else None


def read_local_snapshot(path: Path, broker: str) -> dict | None:
    try:
        envelope = json.loads(path.read_bytes())
    except FileNotFoundError:
        return None
    if envelope["broker"] != broker:
        raise ValueError(f"checkpoint at {path} belongs to another Kafka cluster")
    return envelope["snapshot"]


def write_local_snapshot(path: Path, broker: str, snapshot: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as f:
            temporary = Path(f.name)
            json.dump({"broker": broker, "snapshot": snapshot}, f, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary, path)
    finally:
        if temporary:
            temporary.unlink(missing_ok=True)

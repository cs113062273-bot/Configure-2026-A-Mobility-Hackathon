from __future__ import annotations

from ..config import Config
from .core import Bus, Record, dumps, partition_for
from .local import InProcBus, TcpBus


def make_bus(cfg: Config, client_id: str = "prahari") -> Bus:
    if cfg.bus == "kafka":
        from .kafka import KafkaBus

        return KafkaBus(cfg, client_id)
    if cfg.bus == "inproc":
        return InProcBus()
    return TcpBus(cfg.broker_addr)


__all__ = ["Bus", "Record", "make_bus", "dumps", "partition_for", "InProcBus", "TcpBus"]

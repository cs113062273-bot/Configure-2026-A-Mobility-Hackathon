"""Run an existing Apache Kafka distribution locally, without Docker or installation.

python -m prahari.kafka_local --kafka-home <extracted Kafka> --java <java.exe>
Uses a workspace-local data directory, binds loopback only, and never deletes broker data.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import uuid


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kafka-home", required=True, type=Path)
    ap.add_argument("--java", default="java")
    ap.add_argument("--data", type=Path, default=Path(".kafka"))
    ap.add_argument("--port", type=int, default=9092)
    args = ap.parse_args()
    data = args.data.resolve()
    data.mkdir(parents=True, exist_ok=True)
    cfg = data / "server.properties"
    cfg.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:{args.port + 1}
listeners=PLAINTEXT://127.0.0.1:{args.port},CONTROLLER://127.0.0.1:{args.port + 1}
advertised.listeners=PLAINTEXT://127.0.0.1:{args.port}
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={(data / 'logs').as_posix()}
offsets.topic.replication.factor=1
offsets.topic.num.partitions=3
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
transaction.state.log.num.partitions=3
num.partitions=1
auto.create.topics.enable=false
group.initial.rebalance.delay.ms=0
log.retention.hours=6
log.segment.bytes=16777216
log.index.size.max.bytes=65536
log.cleaner.enable={'false' if os.name == 'nt' else 'true'}
""", encoding="utf-8")
    logcfg = data / "log4j2.properties"
    logcfg.write_text("""status=error
name=PrahariLocal
appenders=console
appender.console.type=Console
appender.console.name=STDOUT
appender.console.layout.type=PatternLayout
appender.console.layout.pattern=%d{HH:mm:ss} %p %c{1} %m%n
rootLogger.level=warn
rootLogger.appenderRefs=stdout
rootLogger.appenderRef.stdout.ref=STDOUT
""", encoding="utf-8")
    diagnostics = data / "diagnostics"
    diagnostics.mkdir(exist_ok=True)
    official_logcfg = args.kafka_home.resolve() / "config" / "log4j2.yaml"
    base = [args.java, "-Xms128m", "-Xmx384m", "-XX:MaxDirectMemorySize=128m", f"-Dlog4j2.configurationFile={official_logcfg.as_uri()}",
            f"-Dkafka.logs.dir={diagnostics.as_posix()}",
            "-cp", str(args.kafka_home.resolve() / "libs" / "*")]
    flags = {"creationflags": subprocess.CREATE_NO_WINDOW} if os.name == "nt" else {}
    if not (data / "logs" / "meta.properties").exists():
        import base64
        cid = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
        subprocess.run(base + ["kafka.tools.StorageTool", "format", "--standalone", "-t", cid, "-c", str(cfg)], check=True, **flags)
    print(f"Apache Kafka on 127.0.0.1:{args.port}; data {data}", flush=True)
    console = open(data / "broker-console.log", "a", encoding="utf-8")
    proc = subprocess.Popen(base + ["kafka.Kafka", str(cfg)], stdout=console, stderr=subprocess.STDOUT, **flags)
    (data / "broker.pid").write_text(str(proc.pid), encoding="ascii")
    try:
        raise SystemExit(proc.wait())
    except KeyboardInterrupt:
        proc.terminate()
        proc.wait(timeout=15)


if __name__ == "__main__":
    main()

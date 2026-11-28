"""Exercise the real MQTT wire path against a local aMQTT broker/subscriber.

pip install -r requirements-integration.txt; python -m prahari.mqtt_probe
No public broker, cloud service or paid API is contacted.
"""
from __future__ import annotations
import asyncio
import json
import logging
import os
from pathlib import Path

from . import config
from .bus import Record
from .bus.kafka import DeliveryError
from .runtime import build_ctx
from .stages.shims import MqttOut


async def run():
    from amqtt.broker import Broker
    from amqtt.client import MQTTClient
    broker = Broker({"listeners": {"default": {"type": "tcp", "bind": "127.0.0.1:18883"}},
                     "plugins": {"amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True}}})
    await broker.start()
    os.environ["MQTT_HOST"], os.environ["MQTT_PORT"] = "127.0.0.1", "18883"
    subscriber = MQTTClient(client_id="prahari-probe-subscriber", config={"auto_reconnect": False})
    await subscriber.connect("mqtt://127.0.0.1:18883")
    await subscriber.subscribe([("prahari/+/nudge", 1)])
    stage = MqttOut(build_ctx(config.load("mqtt-out"), bus=object()))
    got, checks = [], {}
    try:
        for index, text in enumerate(("Take a break", "कृपया आराम करें", "ದಯವಿಟ್ಟು ವಿಶ್ರಾಂತಿ ಪಡೆಯಿರಿ")):
            payload = {"schema": "nudge.v1", "vehicle_id": "LOCAL", "lang": ("en", "hi", "kn")[index], "text": text,
                       "ts": index + 1, "level": "warn", "incident_id": "local-probe", "_ln": [["narrator", 1]]}
            await stage.handle("nudges", Record("nudges", index, "LOCAL", payload, index + 1))
            message = await asyncio.wait_for(subscriber.deliver_message(), 5)
            value = json.loads(message.publish_packet.payload.data)
            got.append(value)
            assert value["text"] == text
        checks["three_languages_received_intact"] = len(got) == 3
        checks["publisher_waits_for_qos1_puback"] = stage.published == 3
        checks["internal_lineage_not_sent_to_driver"] = all("_ln" not in v for v in got)
        stage.writer.close()
        await stage.writer.wait_closed()
        await stage.handle("nudges", Record("nudges", 4, "LOCAL", {**got[0], "ts": 4}, 4))
        msg = await asyncio.wait_for(subscriber.deliver_message(), 5)
        checks["publisher_reconnects"] = json.loads(msg.publish_packet.payload.data)["ts"] == 4 and stage.published == 4
        await subscriber.disconnect()
        await broker.shutdown()
        try:
            await stage.handle("nudges", Record("nudges", 5, "LOCAL", {**got[0], "ts": 5}, 5))
            checks["outage_fails_without_acknowledging_input"] = False
        except DeliveryError:
            checks["outage_fails_without_acknowledging_input"] = stage.published == 4 and stage.failed == 1
        return {"broker": "aMQTT 0.12.2 on loopback", "protocol": "MQTT 3.1.1", "qos": 1,
                "native_condense": False, "passed": sum(checks.values()), "total": len(checks), "checks": checks}
    finally:
        await stage.close()


def main():
    logging.basicConfig(level=logging.ERROR)
    report = asyncio.run(run())
    Path("../docs/mqtt-integration.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["passed"] == report["total"] else 1)


if __name__ == "__main__":
    main()

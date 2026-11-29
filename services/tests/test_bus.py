import asyncio

from prahari.bus.broker import BrokerServer
from prahari.bus.local import TcpBus


def test_tcp_broker_roundtrip():
    async def go():
        server = BrokerServer("127.0.0.1", 9391)
        task = asyncio.create_task(server.serve())
        await asyncio.sleep(0.2)
        bus = TcpBus("127.0.0.1:9391")
        await bus.start()
        got = []

        async def consume():
            async for rec in bus.subscribe(["t.a"], "g1", "earliest"):
                got.append(rec)
                if len(got) == 3:
                    return

        c = asyncio.create_task(consume())
        await asyncio.sleep(0.1)
        await bus.produce_many([("t.a", "k1", {"ts": 1000, "n": 1}), ("t.a", "k2", {"ts": 2000, "n": 2}), ("t.a", "k1", {"ts": 3000, "n": 3})])
        await asyncio.wait_for(c, 5)
        assert [r.value["n"] for r in got] == [1, 2, 3]
        rng = await bus.fetch_range("t.a", 1500, 3500, key="k1")
        assert [r.value["n"] for r in rng] == [3]
        await bus.close()
        task.cancel()

    asyncio.run(go())

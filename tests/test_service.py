import asyncio

from aiohttp.test_utils import TestClient, TestServer

from sentinel.runtime import HEADERS
from sentinel.service import make_app


def test_late_older_peer_list_is_ignored():
    """Overlapping publishes once left catalog without search, failing every order."""
    async def go():
        shop = [TestServer(await make_app(s, "v1", "good")) for s in ("inventory", "search")]
        for server in shop:
            await server.start_server()
        full = {"inventory": [f"127.0.0.1:{shop[0].port}"], "search": [f"127.0.0.1:{shop[1].port}"]}
        async with TestClient(TestServer(await make_app("catalog", "v1", "good"))) as catalog:
            await catalog.post("/peers", headers=HEADERS, json={"number": 2, "peers": full})
            await catalog.post("/peers", headers=HEADERS,
                               json={"number": 1, "peers": {**full, "search": []}})
            assert (await catalog.get("/work")).status == 200
        for server in shop:
            await server.close()
    asyncio.run(go())

"""KubernetesRuntime against a small fake of the Kubernetes API.

The fake pods are real SENTINEL services on 127.0.0.x, so only the cluster itself
is simulated. The CI workflow covers a real cluster.
"""
import asyncio
import itertools
import json
from contextlib import asynccontextmanager

from aiohttp import web

from sentinel.kubernetes import KubernetesRuntime
from sentinel.runtime import free_port
from sentinel.service import make_app
from sentinel.topology import DEPS


class FakeCluster:
    def __init__(self):
        self.port = free_port()
        self.deployments, self.pods = {}, {}
        self.ids = itertools.count(2)
        self.fail = False

    async def serve(self, name, ip, env):
        runner = web.AppRunner(await make_app(name, env["VERSION"], env["BEHAVIOUR"]), shutdown_timeout=0.1)
        await runner.setup()
        await web.TCPSite(runner, ip, self.port).start()
        return runner

    async def patch(self, request):
        assert request.headers["Content-Type"].startswith("application/apply-patch+yaml")
        name, body = request.match_info["name"], json.loads(await request.text())
        old = self.deployments.get(name)
        body["metadata"]["generation"] = old["metadata"]["generation"] + 1 if old else 1
        want, template = body["spec"]["replicas"], body["spec"]["template"]
        mine = [u for u, p in self.pods.items() if p["name"] == name]
        if old and old["spec"]["template"] != template:
            for u in mine:
                await self.pods.pop(u)["runner"].cleanup()
            mine = []
        env = {e["name"]: e["value"] for e in template["spec"]["containers"][0]["env"]}
        for _ in range(want - len(mine)):
            n = next(self.ids)
            self.pods[f"uid-{n}"] = {"name": name, "ip": f"127.0.0.{n}", "env": env, "ready": True,
                                     "labels": template["metadata"]["labels"],
                                     "runner": await self.serve(name, f"127.0.0.{n}", env)}
        body["status"] = {"observedGeneration": body["metadata"]["generation"],
                          "replicas": want, "updatedReplicas": want, "availableReplicas": want}
        self.deployments[name] = body
        return web.json_response(body)

    async def get(self, request):
        return web.json_response(self.deployments[request.match_info["name"]])

    async def list_pods(self, request):
        if self.fail:
            return web.Response(status=500)
        assert request.query["labelSelector"] == "part-of=sentinel-shop"
        return web.json_response({"items": [
            {"metadata": {"uid": u, "labels": p["labels"]},
             "status": {"podIP": p["ip"], "conditions": [
                 {"type": "Ready", "status": "True" if p["ready"] else "False"}]}}
            for u, p in self.pods.items()]})

    def pod(self, name):
        return next(p for p in self.pods.values() if p["name"] == name)


@asynccontextmanager
async def running():
    fake = FakeCluster()
    app = web.Application()
    path = "/apis/apps/v1/namespaces/test/deployments/{name}"
    app.add_routes([web.patch(path, fake.patch), web.get(path, fake.get),
                    web.get("/api/v1/namespaces/test/pods", fake.list_pods)])
    runner = web.AppRunner(app)
    await runner.setup()
    port = free_port()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    runtime = KubernetesRuntime(f"http://127.0.0.1:{port}", "test", fake.port)
    try:
        await runtime.start()
        yield fake, runtime
    finally:
        await runtime.stop()
        await asyncio.gather(*(p["runner"].cleanup() for p in fake.pods.values()))
        await runner.cleanup()


async def order(runtime):
    async with runtime.http.get(f"http://{runtime.replicas['gateway'][0].address}/work") as r:
        return r.status


def test_release_rollback_restart_scale_and_reset():
    async def go():
        async with running() as (fake, rt):
            assert await order(rt) == 200  # crosses all seven services
            await rt.deploy("ledger", "v2", "errors")
            assert rt.replicas["ledger"][0].version == "v2"
            await rt.rollback("ledger")
            assert rt.replicas["ledger"][0].version == "v1"
            before = rt.replicas["search"][0].address
            await rt.restart("search")
            assert rt.replicas["search"][0].address != before
            await rt.scale("inventory", 3)
            assert len(rt.replicas["inventory"]) == 3
            assert await order(rt) == 200
            await rt.reset()
            assert all(len(rt.replicas[s]) == 1 for s in DEPS)
    asyncio.run(go())


def test_failed_pod_counts_as_down_and_is_reconnected_when_it_returns():
    async def go():
        async with running() as (fake, rt):
            pod = fake.pod("orders")
            await pod["runner"].cleanup()
            pod["ready"] = False
            assert list((await rt.scrape())["orders"].values()) == [None]
            pod["runner"] = await fake.serve("orders", pod["ip"], pod["env"])
            pod["ready"] = True
            assert await order(rt) == 502  # the new container does not know its peers
            await rt.scrape()
            assert await order(rt) == 200
    asyncio.run(go())


def test_starting_pod_is_not_an_outage_and_api_errors_keep_last_view():
    async def go():
        async with running() as (fake, rt):
            fake.pods["new"] = {**fake.pod("search"), "ip": "127.0.0.200", "ready": False}
            assert len((await rt.scrape())["search"]) == 1
            del fake.pods["new"]
            fake.fail = True
            raw = await rt.scrape()
            assert all(raw[s] for s in DEPS)
    asyncio.run(go())

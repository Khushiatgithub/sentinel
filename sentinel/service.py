"""One microservice replica. It loads, then waits for one JSON line on stdin:
[name, port, version, behaviour]. Until then it is a warm standby.
In a container it reads SERVICE_NAME, VERSION and BEHAVIOUR from the environment instead.

A worker is held while dependencies are called (like a thread pool), so a slow
dependency really does back up its callers.
"""
import asyncio
import json
import mimetypes
import os
import random
import sys
import threading
import time

mimetypes.inited = True  # skip a slow Windows registry scan on import

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector, web

from .topology import DEPS, WORK_SECONDS, WORKERS

MAX_QUEUE = 20


class Service:
    def __init__(self, name, version, behaviour):
        self.name, self.version = name, version
        self.workers = asyncio.Semaphore(WORKERS[name])
        self.queued = 0
        self.peers = {}
        self.peers_number = 0
        self.turn = 0
        self.extra = 0.3 if behaviour == "slow" else 0.0
        self.error_rate = 0.6 if behaviour == "errors" else 0.0
        self.leak_started = None
        self.leaked = []
        self.m = dict(requests=0, own_errors=0, dep_errors=0, shed=0, started=0,
                      queue_s=0.0, worked=0, work_s=0.0, total_s=0.0)

    async def open(self, app):
        self.http = ClientSession(timeout=ClientTimeout(total=2, connect=0.4),
                                  connector=TCPConnector(limit=0))
        yield
        await self.http.close()

    async def call(self, dep):
        addresses = self.peers.get(dep)
        if not addresses:
            return False
        self.turn += 1
        try:
            async with self.http.get(f"http://{addresses[self.turn % len(addresses)]}/work") as r:
                await r.read()
                return r.status == 200
        except (ClientError, OSError, asyncio.TimeoutError):
            return False

    async def work(self, request):
        m, t0 = self.m, time.perf_counter()
        try:
            if self.workers.locked() and self.queued >= MAX_QUEUE:
                m["shed"] += 1
                return web.Response(status=503)
            self.queued += 1
            try:
                await self.workers.acquire()
            finally:
                self.queued -= 1
            try:
                t1 = time.perf_counter()
                m["started"] += 1
                m["queue_s"] += t1 - t0
                leak = 0.0
                if self.leak_started:
                    age = time.perf_counter() - self.leak_started
                    leak = min(0.5, 0.06 * age)
                    if len(self.leaked) < min(30, age):
                        self.leaked.append(bytearray(1_000_000))
                await asyncio.sleep(WORK_SECONDS + self.extra + leak)
                m["worked"] += 1
                m["work_s"] += time.perf_counter() - t1
                if random.random() < self.error_rate:
                    m["own_errors"] += 1
                    return web.Response(status=500)
                if "local" not in request.query and DEPS[self.name]:
                    if not all(await asyncio.gather(*map(self.call, DEPS[self.name]))):
                        m["dep_errors"] += 1
                        return web.Response(status=502)
                return web.Response(text="ok")
            finally:
                self.workers.release()
        finally:
            m["requests"] += 1
            m["total_s"] += time.perf_counter() - t0

    async def metrics(self, _):
        return web.json_response({**self.m, "version": self.version,
                                  "configured": bool(self.peers)})

    async def set_peers(self, request):
        update = await request.json()
        if update["number"] > self.peers_number:  # a late, older list must not win
            self.peers, self.peers_number = update["peers"], update["number"]
        return web.Response()

    async def fault(self, request):
        kind = (await request.json())["kind"]
        if kind == "crash":
            os._exit(1)
        elif kind == "hang":
            self.extra = 0.3
        elif kind == "corrupt":
            self.error_rate = 0.6
        elif kind == "leak":
            self.leak_started = time.perf_counter()
        else:
            return web.Response(status=400)
        return web.Response()


@web.middleware
async def guard(request, handler):
    # A custom header cannot be sent cross-site without CORS approval.
    if request.method == "POST" and request.headers.get("X-Sentinel") != "1":
        return web.Response(status=403)
    return await handler(request)


def exit_with_parent():
    sys.stdin.buffer.read()  # EOF when the control plane goes away
    os._exit(0)


async def make_app(name, version, behaviour):
    s = Service(name, version, behaviour)
    app = web.Application(middlewares=[guard])
    app.cleanup_ctx.append(s.open)
    app.add_routes([web.get("/work", s.work), web.get("/metrics", s.metrics),
                    web.post("/peers", s.set_peers), web.post("/fault", s.fault)])
    return app


def main():
    if "SERVICE_NAME" in os.environ:
        env = os.environ
        web.run_app(make_app(env["SERVICE_NAME"], env["VERSION"], env["BEHAVIOUR"]),
                    host="0.0.0.0", port=int(env["PORT"]), print=None, access_log=None)
        return
    line = sys.stdin.buffer.readline()
    if not line:
        return
    name, port, version, behaviour = json.loads(line)
    threading.Thread(target=exit_with_parent, daemon=True).start()

    web.run_app(make_app(name, version, behaviour), host="127.0.0.1", port=port, print=None, access_log=None)


if __name__ == "__main__":
    main()

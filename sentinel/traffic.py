"""Simulated users. Their view of the shop is the independent measure of recovery."""
import asyncio
import random
import time
from collections import deque

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector

USER_RPS = 20
SLOW_MS = 500


class Traffic:
    def __init__(self, runtime):
        self.runtime = runtime
        self.log = deque(maxlen=6000)  # (sent_at, ok, latency_ms)
        self.surges = {}
        self.tasks = set()

    async def run(self):
        async with ClientSession(timeout=ClientTimeout(total=3, connect=0.4),
                                 connector=TCPConnector(limit=0)) as self.http:
            await asyncio.gather(self._pump("gateway", lambda: USER_RPS, True), self._surge())

    async def _surge(self):
        async def one(service):
            await self._pump(service, lambda: self.surges.get(service, 0), False)
        await asyncio.gather(*(one(s) for s in self.runtime.replicas))

    async def _pump(self, service, rate, record):
        due, last = 0.0, time.perf_counter()
        while True:
            await asyncio.sleep(0.02)
            now = time.perf_counter()
            due += rate() * min(now - last, 0.1)  # after a stall, do not send a burst
            last = now
            while due >= 1:
                due -= 1
                t = asyncio.create_task(self._send(service, record))
                self.tasks.add(t)
                t.add_done_callback(self.tasks.discard)

    async def _send(self, service, record):
        t0 = time.time()
        ok = False
        try:
            port = random.choice(self.runtime.replicas[service]).port
            path = "/work" if record else "/work?local=1"
            async with self.http.get(f"http://127.0.0.1:{port}{path}") as r:
                await r.read()
                ok = r.status == 200
        except (ClientError, OSError, asyncio.TimeoutError, IndexError):
            pass
        if record:
            self.log.append((t0, ok, (time.time() - t0) * 1000))

    def window(self, seconds):
        cut = time.time() - seconds
        rows = [r for r in self.log if r[0] >= cut]
        if not rows:
            return {"error": 0.0, "p95": 0.0}
        ms = sorted(r[2] for r in rows)
        return {"error": sum(not r[1] for r in rows) / len(rows), "p95": ms[int(len(ms) * 0.95)]}

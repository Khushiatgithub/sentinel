"""Starts, replaces and scales service replicas as local processes.

Runtime holds what every platform shares. kubernetes.py has the cluster version.
"""
import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from aiohttp import ClientError, ClientSession, ClientTimeout

from .topology import DEPS

STANDBYS = 3  # pre-started processes, so a repair does not wait for Python to load
ROOT = Path(__file__).resolve().parent.parent
HEADERS = {"X-Sentinel": "1"}


@dataclass
class Replica:
    address: str  # host:port
    version: str
    process: subprocess.Popen | None = None


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Runtime:
    """What the controller needs from a platform, plus the HTTP calls they share.

    Platforms add: start, stop, restart, deploy, rollback, scale and reset.
    """

    def __init__(self):
        self.replicas = {s: [] for s in DEPS}
        # (version, behaviour, deployed_at); behaviour is never shown to the diagnoser.
        self.releases = {s: [("v1", "good", 0.0)] for s in DEPS}
        self.touched = set()
        self.published = 0
        self.locks = {s: asyncio.Lock() for s in DEPS}

    async def _publish(self):
        # Publishes overlap when services change together, so number each list.
        # Clock based, so numbers keep rising if SENTINEL itself restarts.
        self.published = max(self.published + 1, time.time_ns())
        update = {"number": self.published,
                  "peers": {s: [r.address for r in reps] for s, reps in self.replicas.items()}}

        async def push(address):
            try:
                async with self.http.post(f"http://{address}/peers", json=update):
                    pass
            except (ClientError, OSError, asyncio.TimeoutError):
                pass
        await asyncio.gather(*(push(a) for group in update["peers"].values() for a in group))

    async def scrape(self):
        """Raw counters per replica: {service: {address: counters or None}}"""
        async def one(address):
            try:
                async with self.http.get(f"http://{address}/metrics",
                                         timeout=ClientTimeout(total=0.8)) as r:
                    return address, await r.json()
            except (ClientError, OSError, asyncio.TimeoutError):
                return address, None

        async def group(service):
            addresses = [r.address for r in self.replicas[service]]
            return service, dict(await asyncio.gather(*map(one, addresses)))
        raw = dict(await asyncio.gather(*map(group, DEPS)))
        found = [m for reps in raw.values() for m in reps.values() if m]
        if not all([m.pop("configured") for m in found]):
            await self._publish()  # a restarted replica has forgotten its peers
        return raw

    async def fault(self, service, kind):
        self.touched.add(service)
        async def hit(address):
            try:
                async with self.http.post(f"http://{address}/fault", json={"kind": kind}):
                    pass
            except (ClientError, OSError, asyncio.TimeoutError):
                pass  # a crash closes the connection
        await asyncio.gather(*(hit(r.address) for r in list(self.replicas[service])))


class ProcessRuntime(Runtime):
    def __init__(self):
        super().__init__()
        self.standby = []

    async def start(self):
        self.http = ClientSession(timeout=ClientTimeout(total=1), headers=HEADERS)
        self._top_up(len(DEPS))
        await asyncio.gather(*(self._replace(s, 1) for s in DEPS))
        self.touched.clear()

    async def stop(self):
        for reps in self.replicas.values():
            for r in reps:
                r.process.kill()
        for p in self.standby:
            p.kill()
        await self.http.close()

    def _top_up(self, count=STANDBYS):
        while len(self.standby) < count:
            self.standby.append(subprocess.Popen(
                [sys.executable, "-m", "sentinel.service"], cwd=ROOT, stdin=subprocess.PIPE))

    async def _spawn(self, service):
        version, behaviour, _ = self.releases[service][-1]
        port = free_port()
        self._top_up(1)
        proc = self.standby.pop(0)
        self._top_up()
        proc.stdin.write(json.dumps([service, port, version, behaviour]).encode() + b"\n")
        proc.stdin.flush()
        deadline = time.time() + 60
        ready = False
        try:
            while time.time() < deadline and proc.poll() is None:
                try:
                    async with self.http.get(f"http://127.0.0.1:{port}/metrics") as r:
                        if r.status == 200:
                            ready = True
                            return Replica(f"127.0.0.1:{port}", version, proc)
                except (ClientError, OSError, asyncio.TimeoutError):
                    pass
                await asyncio.sleep(0.1)
        finally:
            if not ready:  # also covers a repair cancelled half way
                proc.kill()
        raise RuntimeError(f"{service} did not start")

    async def _replace(self, service, count):
        """Start new replicas, move traffic to them, then stop the old ones."""
        self.touched.add(service)
        async with self.locks[service]:
            new = await asyncio.gather(*(self._spawn(service) for _ in range(count)))
            old, self.replicas[service] = self.replicas[service], list(new)
            await self._publish()
            if old:
                await asyncio.sleep(0.3)  # let in-flight requests finish
            for r in old:
                r.process.kill()

    async def restart(self, service):
        await self._replace(service, len(self.replicas[service]))

    async def deploy(self, service, version, behaviour="good"):
        self.releases[service].append((version, behaviour, time.time()))
        await self._replace(service, len(self.replicas[service]))

    async def rollback(self, service):
        if len(self.releases[service]) < 2:
            raise RuntimeError("no earlier release")
        self.releases[service].pop()
        await self._replace(service, len(self.replicas[service]))

    async def scale(self, service, count):
        self.touched.add(service)
        async with self.locks[service]:
            extra = count - len(self.replicas[service])
            if extra > 0:
                self.replicas[service] += await asyncio.gather(
                    *(self._spawn(service) for _ in range(extra)))
                await self._publish()

    async def reset(self):
        dirty = list(self.touched)
        for s in dirty:
            self.releases[s] = [("v1", "good", 0.0)]
        await asyncio.gather(*(self._replace(s, 1) for s in dirty))
        self.touched.clear()


def make_runtime():
    if os.environ.get("SENTINEL_RUNTIME") == "kubernetes":
        from .kubernetes import KubernetesRuntime
        return KubernetesRuntime()
    return ProcessRuntime()

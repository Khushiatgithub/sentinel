"""The loop: observe, detect, diagnose, repair, verify."""
import asyncio
import itertools
import logging
import time
from collections import deque

from .diagnosis import Detector, Sample, choose_actions, naive_rank, rank, replicas_needed
from .topology import DEPS, WORKERS
from .traffic import Traffic

INTERVAL = 0.5
VERIFY_SECONDS = 8
MAX_OWN_LAG = 0.25          # if SENTINEL itself froze this long, its readings are suspect
HEALTHY_SAMPLES = 4
MAX_ACTIONS_PER_MINUTE = 4   # per service; beyond this a person must step in
FAULTS = ("crash", "hang", "leak", "corrupt", "bad_deploy", "slow_deploy", "overload")
log = logging.getLogger("sentinel")


class Controller:
    def __init__(self, runtime):
        self.runtime = runtime
        self.traffic = Traffic(runtime)
        self.detector = Detector()
        self.samples = {s: Sample() for s in DEPS}
        self.anomalies = {}
        self.previous = {}
        self.incidents = []
        self.ids = itertools.count(1)
        self.mode = "auto"
        self.decision = None
        self.repair = None
        self.actions = {s: deque() for s in DEPS}
        self.series = deque(maxlen=120)
        self.versions = itertools.count(2)

    async def run(self):
        self.pump, self.stalled = None, False
        try:
            await self.runtime.start()
            self.pump = asyncio.create_task(self.traffic.run())
            while True:
                t = time.perf_counter()
                await self.tick()
                pause = max(0.05, INTERVAL - (time.perf_counter() - t))
                t = time.perf_counter()
                await asyncio.sleep(pause)
                self.stalled = time.perf_counter() - t - pause > MAX_OWN_LAG
        finally:
            if self.pump:
                self.pump.cancel()
            if self.repair:
                self.repair.cancel()
            await self.runtime.stop()

    # observe
    async def tick(self):
        t = time.perf_counter()
        raw = await self.runtime.scrape()
        elapsed = t - getattr(self, "last_tick", t - INTERVAL)
        self.last_tick = t
        self.samples = {s: self._sample(s, reps, elapsed) for s, reps in raw.items()}
        if self.stalled:
            return
        self.anomalies = self.detector.update(self.samples)
        self.series.append({"t": time.time(), **self.traffic.window(1.5)})
        if self.anomalies and self.detector.ready() and not (self.repair and not self.repair.done()):
            root = rank(self.anomalies)
            if not self._already_escalated(root[0][0]):
                self.repair = asyncio.create_task(self._handle(root))

    def _sample(self, service, reps, elapsed):
        total, up, versions = {}, 0, set()
        for address, m in reps.items():
            if m is None:
                continue
            up += 1
            versions.add(m.pop("version"))
            before = self.previous.get(address, {})
            if m["requests"] < before.get("requests", 0):
                before = {}  # the replica restarted, so its counters began again
            for k, v in m.items():
                total[k] = total.get(k, 0) + v - before.get(k, 0)
            self.previous[address] = m
        x = Sample(up=up, expected=len(reps), version="/".join(sorted(versions)) or "?")
        n = total.get("requests", 0)
        if n:
            x.rps = n / elapsed
            x.own_error = total["own_errors"] / n
            x.dep_error = total["dep_errors"] / n
            x.shed = total["shed"] / n
            x.total_ms = 1000 * total["total_s"] / n
        if total.get("worked"):
            x.work_ms = 1000 * total["work_s"] / total["worked"]
        if total.get("started"):
            x.queue_ms = 1000 * total["queue_s"] / total["started"]
        return x

    def _already_escalated(self, service):
        return any(i["status"] == "escalated" and i["service"] == service for i in self.incidents[-5:])

    # diagnose, repair, verify
    async def _handle(self, ranked):
        service, confidence = ranked[0]
        signals, x = self.anomalies[service], self.samples[service]
        inc = {"id": next(self.ids), "service": service, "confidence": round(confidence, 2),
               "signals": {k: round(v, 1) for k, v in signals.items()},
               "suspects": [(s, round(p, 2)) for s, p in ranked[:3]],
               "symptoms_blame": naive_rank(self.samples),
               "started": time.time(), "ended": None, "status": "repairing", "steps": []}
        self.incidents.append(inc)
        del self.incidents[:-100]
        try:
            await self._repair(inc, service, signals, x)
        except asyncio.CancelledError:
            inc["status"] = "cancelled"
            raise
        except Exception as e:
            log.exception("repair failed")
            inc["steps"].append({"action": "error", "why": str(e), "result": "failed"})
            inc["status"] = "escalated"
        finally:
            inc["ended"] = time.time()

    async def _repair(self, inc, service, signals, x):
        releases = [(v, None, t) for v, _, t in self.runtime.releases[service]]
        for action, why in choose_actions(service, signals, x, releases, time.time()):
            step = {"action": action, "why": why, "result": "waiting"}
            inc["steps"].append(step)
            if not self._within_budget(service):
                step["result"] = "blocked: too many recent repairs"
                break
            if self.mode == "approve":
                inc["status"] = "awaiting approval"
                self.decision = asyncio.get_running_loop().create_future()
                approved = await self.decision
                self.decision = None
                inc["status"] = "repairing"
                if not approved:
                    step["result"] = "rejected"
                    break
            step["result"] = "running"
            self.actions[service].append(time.time())
            if action == "restart":
                await self.runtime.restart(service)
            elif action == "rollback":
                await self.runtime.rollback(service)
            else:
                count = replicas_needed(service, self.samples[service])
                step["why"] += f"; scaling to {count}"
                await self.runtime.scale(service, count)
            if await self._verified(service):
                step["result"] = "fixed"
                inc["status"] = "resolved"
                return
            step["result"] = "did not help"
        inc["status"] = "escalated"

    def _within_budget(self, service):
        q = self.actions[service]
        while q and time.time() - q[0] > 60:
            q.popleft()
        return len(q) < MAX_ACTIONS_PER_MINUTE

    async def _verified(self, service):
        healthy, deadline = 0, time.time() + VERIFY_SECONDS
        while time.time() < deadline:
            await asyncio.sleep(INTERVAL)
            bad = self.detector.check(service, self.samples[service])
            healthy = 0 if bad else healthy + 1
            if healthy >= HEALTHY_SAMPLES:
                return True
        return False

    # operator controls
    async def inject(self, service, kind):
        if service not in DEPS or kind not in FAULTS:
            raise ValueError("unknown service or fault")
        if kind == "overload":
            if service == "gateway":
                raise ValueError("overload is not supported on the gateway")
            capacity = WORKERS[service] / 0.031
            self.traffic.surges[service] = 1.25 * capacity
        elif kind.endswith("deploy"):
            behaviour = "errors" if kind == "bad_deploy" else "slow"
            await self.runtime.deploy(service, f"v{next(self.versions)}", behaviour)
        else:
            await self.runtime.fault(service, kind)

    async def deploy_good(self, service):
        await self.runtime.deploy(service, f"v{next(self.versions)}")

    async def reset(self):
        if self.repair and not self.repair.done():
            self.repair.cancel()
            await asyncio.gather(self.repair, return_exceptions=True)
        self.decision = None
        self.traffic.surges.clear()
        for q in self.actions.values():
            q.clear()
        for i in self.incidents:
            if i["status"] == "escalated":
                i["status"] = "closed by reset"
        await self.runtime.reset()

    def state(self):
        return {"mode": self.mode, "ready": self.detector.ready(), "deps": DEPS, "faults": FAULTS,
                "awaiting": self.decision is not None,
                "services": {s: {**vars(x), "anomalies": self.anomalies.get(s, {}),
                                 "surge": s in self.traffic.surges} for s, x in self.samples.items()},
                "series": list(self.series), "incidents": self.incidents[-20:][::-1]}

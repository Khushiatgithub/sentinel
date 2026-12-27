"""Anomaly detection, root-cause analysis and repair selection. Pure logic, no I/O."""
import math
from collections import deque
from dataclasses import dataclass, field

from .topology import DEPS, WORKERS, descendants

WARMUP = 8            # healthy samples needed before judging a service
CONFIRM = 2           # consecutive samples needed for an urgent anomaly
CONFIRM_MILD = 5      # mild slowness must last: a busy host causes brief blips
URGENT_SLOWDOWN = 4   # times the normal work time
URGENT_QUEUE_MS = 200
RECENT_DEPLOY = 60.0  # seconds in which a release is a suspect
MAX_REPLICAS = 4


@dataclass
class Sample:
    """What one service did during one scrape interval."""
    rps: float = 0.0
    own_error: float = 0.0   # share failing inside this service
    dep_error: float = 0.0   # share failing because a dependency failed
    shed: float = 0.0        # share rejected because the queue was full
    work_ms: float | None = None
    queue_ms: float | None = None
    total_ms: float | None = None
    up: int = 1
    expected: int = 1
    version: str = "v1"


@dataclass
class Baseline:
    values: deque = field(default_factory=lambda: deque(maxlen=60))

    def add(self, x):
        self.values.append(x)

    def score(self, x, floor):
        """Robust z-score: distance from the median in units of spread."""
        v = sorted(self.values)
        med = v[len(v) // 2]
        mad = sorted(abs(a - med) for a in v)[len(v) // 2]
        return (x - med) / max(1.4826 * mad, floor), med


class Detector:
    """Learns each service's normal behaviour and reports named, scored anomalies."""

    def __init__(self):
        self.base = {s: {"work": Baseline(), "queue": Baseline()} for s in DEPS}
        self.streak = {s: 0 for s in DEPS}
        self.urgent_streak = {s: 0 for s in DEPS}

    def ready(self):
        return all(len(b["work"].values) >= WARMUP for b in self.base.values())

    def check(self, service, x: Sample):
        found = {}
        if x.up < x.expected:
            found["down"] = 100.0
        if x.own_error > 0.1:
            found["errors"] = 100 * x.own_error
        if x.shed > 0.05:
            found["queue"] = 10 + 40 * x.shed
        base = self.base[service]
        if len(base["work"].values) >= WARMUP:
            if x.work_ms is not None:
                z, med = base["work"].score(x.work_ms, 4.0)
                if z > 6 and x.work_ms > 1.8 * med:
                    found["slow"] = min(z, 90.0)
            if x.queue_ms is not None:
                z, _ = base["queue"].score(x.queue_ms, 4.0)
                if z > 8 and x.queue_ms > 40:
                    found["queue"] = max(found.get("queue", 0), min(z, 50.0))
        return found

    def urgent(self, service, x: Sample, found):
        """Failures, rejected requests and severe delays do not wait for more proof."""
        if found.keys() & {"down", "errors"} or x.shed > 0.05:
            return True
        if "queue" in found and x.queue_ms > URGENT_QUEUE_MS:
            return True
        if "slow" in found:
            _, med = self.base[service]["work"].score(x.work_ms, 4.0)
            return x.work_ms > URGENT_SLOWDOWN * med
        return False

    def update(self, samples):
        """Returns {service: {signal: score}} for confirmed anomalies."""
        out = {}
        for s, x in samples.items():
            found = self.check(s, x)
            self.streak[s] = self.streak[s] + 1 if found else 0
            urgent = self.urgent(s, x, found)
            self.urgent_streak[s] = self.urgent_streak[s] + 1 if urgent else 0
            if self.urgent_streak[s] >= CONFIRM or self.streak[s] >= CONFIRM_MILD:
                out[s] = found
            elif not found and x.dep_error == 0:
                if x.work_ms is not None:
                    self.base[s]["work"].add(x.work_ms)
                if x.queue_ms is not None:
                    self.base[s]["queue"].add(x.queue_ms)
        return out


def rank(anomalies, deps=DEPS):
    """Most likely root causes first, as (service, probability).

    A crash, internal errors or slow internal work can only come from the service
    itself. A backed-up queue may just mean something downstream is slow, so it is
    discounted when a dependency is anomalous too.
    """
    scores = {}
    for s, signals in anomalies.items():
        intrinsic = max((v for k, v in signals.items() if k != "queue"), default=0.0)
        queue = signals.get("queue", 0.0)
        if descendants(s, deps) & anomalies.keys():
            queue *= 0.05
        scores[s] = max(intrinsic, queue)
    total = sum(scores.values()) or 1.0
    return sorted(((s, v / total) for s, v in scores.items()), key=lambda p: -p[1])


def naive_rank(samples):
    """Comparison method: blame the service with the worst visible symptoms."""
    def symptom(x):
        return (x.own_error + x.dep_error + x.shed + (x.up < x.expected), x.total_ms or 0)
    return max(samples, key=lambda s: symptom(samples[s]))


def choose_actions(service, signals, x: Sample, releases, now):
    """Ordered repairs to try, each with the reason for it."""
    suspect = len(releases) > 1 and now - releases[-1][2] < RECENT_DEPLOY
    internal = signals.keys() & {"down", "errors", "slow"}
    plan = []
    if internal and suspect:
        plan.append(("rollback", f"failing since release {releases[-1][0]}"))
    if internal:
        plan.append(("restart", "fault is inside the process: " + ", ".join(sorted(internal))))
    if "queue" in signals and not internal:
        plan.append(("scale", f"work speed is normal but {x.rps:.0f} req/s exceeds capacity"))
        plan.append(("restart", "scaling did not clear the queue"))
    return plan


def replicas_needed(service, x: Sample):
    busy = x.rps * (x.work_ms or 30) / 1000
    want = math.ceil(busy / (WORKERS[service] * 0.7))
    return min(MAX_REPLICAS, max(x.expected + 1, want))

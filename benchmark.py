"""Injects every fault type and scores SENTINEL. Usage: python benchmark.py [systems] [seed]

Running several systems side by side is faster but distorts timings on a laptop.
Half the trials also ship a harmless release to an unrelated service as a decoy.
Recovery is measured from the simulated users, not from SENTINEL's own claims.
"""
import asyncio
import contextlib
import json
import random
import statistics
import sys
import time
from pathlib import Path

from sentinel.controller import FAULTS, Controller
from sentinel.runtime import ProcessRuntime
from sentinel.topology import DEPS
from sentinel.traffic import SLOW_MS

EXPECTED = {"crash": "restart", "hang": "restart", "leak": "restart", "corrupt": "restart",
            "bad_deploy": "rollback", "slow_deploy": "rollback", "overload": "scale"}


class LoopLag:
    """Longest freeze of this process, to spot trials disturbed by the machine."""
    worst = 0.0

    async def run(self):
        while True:
            t = time.perf_counter()
            await asyncio.sleep(0.05)
            self.worst = max(self.worst, time.perf_counter() - t - 0.05)


async def trial(c, service, kind, decoy, lag):
    lag.worst, t = 0.0, time.time()
    await c.reset()
    reset_s = time.time() - t
    await asyncio.sleep(1.5)
    seen = len(c.incidents)
    first_id = c.incidents[-1]["id"] if seen else 0
    if decoy:
        await c.deploy_good(decoy)
    start = time.time()
    await c.inject(service, kind)
    inject_s = time.time() - start

    def new():
        return [i for i in c.incidents if i["id"] > first_id]
    while time.time() - start < 40 and not (new() and new()[-1]["ended"]):
        await asyncio.sleep(0.1)
    await asyncio.sleep(3)
    end = time.time()
    rows = [r for r in c.traffic.log if r[0] >= start]
    bad = [t + ms / 1000 for t, ok, ms in rows if not ok or ms > SLOW_MS]
    tail = [r for r in rows if end - 2.5 < r[0] < end - 0.5]
    tail_bad = sum(not ok or ms > SLOW_MS for _, ok, ms in tail)
    recovered = bool(tail) and tail_bad <= 0.02 * len(tail)
    inc = new()[0] if new() else None
    return {"service": service, "fault": kind, "decoy": decoy, "detected": inc is not None,
            "detect_s": round(inc["started"] - start, 2) if inc else None,
            "blamed": inc and inc["service"], "naive_blamed": inc and inc["symptoms_blame"],
            "first_action": inc and inc["steps"][0]["action"], "status": inc and inc["status"],
            "signals": inc and inc["signals"], "reset_s": round(reset_s, 2),
            "inject_s": round(inject_s, 2), "loop_lag_s": round(lag.worst, 2),
            "extra_incidents": max(0, len(new()) - 1), "recovered": recovered,
            "user_impact_s": round(max(bad) - start, 2) if bad and recovered else
            (0.0 if recovered else None)}


async def system(jobs, results, quiet):
    began = time.time()
    c = Controller(ProcessRuntime())
    task = asyncio.create_task(c.run())
    lag = LoopLag()
    watch = asyncio.create_task(lag.run())
    try:
        while not c.detector.ready():
            if task.done():
                task.result()  # raises the startup error
            await asyncio.sleep(0.1)
        print(f"system ready after {time.time() - began:.0f} s", flush=True)
        await asyncio.sleep(5)  # healthy period: any incident here is a false alarm
        quiet.append(len(c.incidents))
        while jobs:
            r = await trial(c, *jobs.pop(), lag)
            results.append(r)
            print(json.dumps(r), flush=True)
    finally:
        watch.cancel()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def main():
    systems = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 7)
    jobs = []
    for kind in FAULTS:
        targets = [s for s in DEPS if s != "gateway"]
        for n, service in enumerate(rng.sample(targets, 3)):
            decoy = rng.choice([s for s in targets if s != service]) if n % 2 else None
            jobs.append((service, kind, decoy))
    rng.shuffle(jobs)
    results, quiet, t = [], [], time.time()
    await asyncio.gather(*(system(jobs, results, quiet) for _ in range(systems)))
    n = len(results)
    impact = sorted(r["user_impact_s"] for r in results if r["user_impact_s"] is not None)
    summary = {
        "trials": n, "detected": sum(r["detected"] for r in results),
        "root_cause_correct": sum(r["blamed"] == r["service"] for r in results),
        "naive_root_cause_correct": sum(r["naive_blamed"] == r["service"] for r in results),
        "first_repair_correct": sum(r["first_action"] == EXPECTED[r["fault"]] for r in results),
        "users_recovered": sum(r["recovered"] for r in results),
        "median_detect_s": statistics.median(r["detect_s"] for r in results if r["detected"]),
        "median_user_impact_s": statistics.median(impact), "worst_user_impact_s": impact[-1],
        "extra_incidents": sum(r["extra_incidents"] for r in results),
        "trials_with_machine_stalls": sum(r["loop_lag_s"] > 0.25 for r in results),
        "false_alarms_while_healthy": sum(quiet), "seconds": round(time.time() - t)}
    print(json.dumps(summary, indent=2))
    Path("results").mkdir(exist_ok=True)
    Path("results/benchmark.json").write_text(json.dumps({"summary": summary, "trials": results}, indent=2))


if __name__ == "__main__":
    asyncio.run(main())

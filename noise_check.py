"""Counts false alarms while the computer is busy but every service is healthy.

Usage: python noise_check.py [seconds]
Short CPU bursts run beside the shop. Repairs are off, so every confirmed anomaly
is a false alarm. Samples are saved so detector changes can be replayed on them.
"""
import asyncio
import contextlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from sentinel.controller import Controller
from sentinel.runtime import ProcessRuntime

BURN = "import time,sys\nt=time.time()+float(sys.argv[1])\nwhile time.time()<t: pass"


async def main():
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 45
    burners = max(1, (os.cpu_count() or 4) * 2 // 3)
    c = Controller(ProcessRuntime())
    ready, c.detector.ready = c.detector.ready, lambda: False  # observe only
    task = asyncio.create_task(c.run())
    rows, alarms, active, last = [], [], set(), None
    try:
        while not ready():
            if task.done():
                task.result()
            await asyncio.sleep(0.1)
        start = next_burst = time.time()
        while time.time() - start < seconds:
            if time.time() >= next_burst:
                next_burst += 4
                for _ in range(burners):
                    subprocess.Popen([sys.executable, "-c", BURN, "1.5"])
            if c.samples is not last:
                last = c.samples
                rows.append({"stalled": c.stalled, "samples": {s: vars(x) for s, x in last.items()}})
                now = {(s, k) for s, found in c.anomalies.items() for k in found}
                for s, k in sorted(now - active):
                    alarms.append({"t": round(time.time() - start, 1), "service": s, "signal": k,
                                   "work_ms": last[s].work_ms, "queue_ms": last[s].queue_ms})
                active = now
            await asyncio.sleep(0.05)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    Path("results").mkdir(exist_ok=True)
    Path("results/noise_samples.json").write_text(json.dumps(rows))
    print(json.dumps({"seconds": seconds, "samples": len(rows), "false_alarms": len(alarms),
                      "stalled_samples": sum(r["stalled"] for r in rows)}))
    for a in alarms:
        print(json.dumps(a))


if __name__ == "__main__":
    asyncio.run(main())

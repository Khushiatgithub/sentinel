"""Runs the real services, breaks one, and checks the safety controls."""
import asyncio
import contextlib
import time

from sentinel.controller import Controller
from sentinel.runtime import ProcessRuntime


async def until(c, check, seconds=25):
    end = time.time() + seconds
    while not check():
        if time.time() > end:
            s = c.state()
            raise TimeoutError(f"mode={s['mode']} awaiting={s['awaiting']} ready={s['ready']} "
                               f"incidents={s['incidents'][:2]} services={s['services']}")
        await asyncio.sleep(0.1)


async def approval_mode_waits_then_repairs(c):
    c.mode = "approve"
    old = c.runtime.replicas["payments"][0].address
    await c.inject("payments", "crash")
    await until(c, lambda: c.decision is not None)
    await asyncio.sleep(1.5)
    assert c.runtime.replicas["payments"][0].address == old  # nothing touched yet
    c.decision.set_result(True)
    await until(c, lambda: c.incidents[-1]["ended"])
    assert c.incidents[-1]["status"] == "resolved"
    assert c.runtime.replicas["payments"][0].address != old
    c.mode = "auto"


async def repair_budget_escalates_to_a_person(c):
    before = len(c.incidents)
    c.actions["search"].extend([time.time()] * 4)
    await c.inject("search", "corrupt")
    await until(c, lambda: len(c.incidents) > before and c.incidents[-1]["ended"])
    assert c.incidents[-1]["status"] == "escalated"
    await asyncio.sleep(2)
    assert len(c.incidents) == before + 1  # does not loop


def test_safety_controls_on_a_live_system():
    """One system serves both scenarios because starting it is the slow part."""
    async def go():
        c = Controller(ProcessRuntime())
        task = asyncio.create_task(c.run())
        try:
            await until(c, c.detector.ready, 60)
            await approval_mode_waits_then_repairs(c)
            await c.reset()
            await repair_budget_escalates_to_a_person(c)
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
    asyncio.run(go())

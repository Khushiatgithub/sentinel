"""python -m sentinel  ->  http://127.0.0.1:8800"""
import asyncio
import contextlib
import sys
from pathlib import Path

from aiohttp import web

from .controller import Controller
from .runtime import ProcessRuntime
from .service import guard


def create_app():
    c = Controller(ProcessRuntime())

    async def background(app):
        task = asyncio.create_task(c.run())
        yield
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def index(_):
        return web.FileResponse(Path(__file__).with_name("dashboard.html"))

    async def state(_):
        return web.json_response(c.state())

    async def command(request):
        body = await request.json()
        name = request.match_info["name"]
        try:
            if name == "inject":
                await c.inject(body["service"], body["kind"])
            elif name == "reset":
                await c.reset()
            elif name == "mode" and body["mode"] in ("auto", "approve"):
                c.mode = body["mode"]
            elif name == "decide":
                if c.decision and not c.decision.done():
                    c.decision.set_result(body["approve"] is True)
            else:
                raise ValueError("unknown command")
        except (KeyError, ValueError) as e:
            return web.json_response({"error": str(e)}, status=400)
        return web.json_response({"ok": True})

    app = web.Application(middlewares=[guard])
    app.cleanup_ctx.append(background)
    app.add_routes([web.get("/", index), web.get("/api/state", state),
                    web.post("/api/{name}", command)])
    return app


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8800
    print(f"SENTINEL dashboard: http://127.0.0.1:{port}  (Ctrl+C to stop)", flush=True)
    web.run_app(create_app(), host="127.0.0.1", port=port, print=None, access_log=None)

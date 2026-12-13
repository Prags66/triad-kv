import os
from contextlib import asynccontextmanager
from typing import Any, Optional
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel
from .core import Coordinator, QuorumError, NODES, ROOT


@asynccontextmanager
async def lifespan(app):
    app.state.c = Coordinator()
    await app.state.c.start()
    yield
    await app.state.c.stop()


app = FastAPI(title="TRIAD KV", lifespan=lifespan)


class PutBody(BaseModel):
    value: Any = None


class Groups(BaseModel):
    groups: list[list[str]]


def node(n):
    n = n.upper()
    if n not in NODES:
        raise HTTPException(404, "unknown node")
    return n


@app.exception_handler(QuorumError)
async def quorum_error(_, e: QuorumError):
    return JSONResponse({"ok": False, "error": e.msg, **e.detail}, status_code=503)


@app.get("/")
async def index():
    return FileResponse(os.path.join(ROOT, "dashboard", "index.html"))


@app.put("/api/kv/{key:path}")
async def put(key: str, body: PutBody, request: Request, via: Optional[str] = None):
    return await request.app.state.c.write(key, body.value, via)


@app.get("/api/kv/{key:path}")
async def get(key: str, request: Request, via: Optional[str] = None):
    r = await request.app.state.c.read(key, via)
    return JSONResponse(r, status_code=200 if r["found"] else 404)


@app.delete("/api/kv/{key:path}")
async def delete(key: str, request: Request, via: Optional[str] = None):
    return await request.app.state.c.write(key, None, via, deleted=True)


@app.get("/api/status")
async def status(request: Request):
    return request.app.state.c.status()


@app.get("/api/replicas")
async def replicas(request: Request):
    return await request.app.state.c.replicas()


@app.get("/api/logs")
async def logs(request: Request):
    return list(request.app.state.c.logs)[::-1]


@app.post("/api/fault/crash/{n}")
async def crash(n: str, request: Request):
    request.app.state.c.crash(node(n))
    return {"ok": True}


@app.post("/api/fault/restart/{n}")
async def restart(n: str, request: Request):
    await request.app.state.c.restart(node(n))
    return {"ok": True}


@app.post("/api/fault/delay/{n}")
async def delay(n: str, ms: int, request: Request):
    try:
        await request.app.state.c.set_delay(node(n), ms)
    except Exception:
        raise HTTPException(409, "node is offline")
    return {"ok": True}


@app.post("/api/fault/partition")
async def partition(g: Groups, request: Request):
    try:
        request.app.state.c.partition([[x.upper() for x in grp] for grp in g.groups])
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {"ok": True}


@app.post("/api/fault/heal")
async def heal(request: Request):
    request.app.state.c.heal()
    return {"ok": True}


@app.post("/api/sync")
async def sync(request: Request):
    return await request.app.state.c.sync("manual")


@app.get("/metrics")
async def metrics(request: Request):
    """Prometheus text format."""
    s = request.app.state.c.status()
    lines = [f"triad_{k} {v}" for k, v in s["stats"].items()]
    lines += [f'triad_node_up{{node="{n["id"]}"}} {int(n["up"])}' for n in s["nodes"]]
    return PlainTextResponse("\n".join(lines) + "\n")

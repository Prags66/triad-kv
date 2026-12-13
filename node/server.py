"""One storage replica. Run: python -m node.server --id A --port 8001 --db data/node_a.db"""
import argparse, asyncio
from typing import Any
import uvicorn
from fastapi import FastAPI
from pydantic import BaseModel
from .storage import Storage


class Rec(BaseModel):
    key: str
    value: Any = None
    version: int
    deleted: bool = False
    force: bool = False


class Delay(BaseModel):
    ms: int = 0


def create_app(node_id: str, db_path: str) -> FastAPI:
    app = FastAPI(title=f"TRIAD KV node {node_id}")
    st = Storage(db_path)
    state = {"delay": 0}

    async def lag():  # simulated slow network / slow disk
        if state["delay"]:
            await asyncio.sleep(state["delay"] / 1000)

    @app.get("/internal/health")
    async def health():
        return {"node": node_id, "ok": True, "delay_ms": state["delay"], **st.stats()}

    @app.post("/internal/put")
    @app.post("/internal/repair")
    async def put(r: Rec):
        await lag()
        applied, cur = st.apply(r.key, r.value, r.version, r.deleted, r.force)
        return {"ok": True, "applied": applied, "version": cur}

    @app.get("/internal/get")
    async def get(key: str):
        await lag()
        return st.get(key)

    @app.get("/internal/snapshot")
    async def snapshot():
        return {"node": node_id, "records": st.snapshot()}

    @app.post("/control/delay")
    async def delay(d: Delay):
        state["delay"] = max(0, d.ms)
        return state

    return app


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True)
    a = ap.parse_args()
    uvicorn.run(create_app(a.id, a.db), host="127.0.0.1", port=a.port, log_level="warning")

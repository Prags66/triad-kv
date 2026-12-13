"""Coordinator: quorum reads/writes, versioning, read repair, anti-entropy, fault simulation.

Correctness rules
  * N=3, W=2, R=2 (R+W>N). One coordinator serialises writes and issues a persistent, monotonic version.
  * A write is COMMITTED only after W acks; only then is (key -> version) recorded durably.
  * A read needs R replica responses AND must see the committed version; anything newer than the
    committed version is an uncommitted orphan (failed write) and is never returned, then purged.
  * Deletes are tombstones (versioned), so stale replicas can never resurrect a deleted key.
  * Minority side of a partition refuses reads/writes instead of answering with unverified data.
"""
import asyncio, collections, os, sqlite3, subprocess, sys, time
import httpx

N, R, W = 3, 2, 2
TIMEOUT = 2.0
NODES = {"A": 8001, "B": 8002, "C": 8003}
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class QuorumError(Exception):
    def __init__(self, msg, detail=None):
        super().__init__(msg)
        self.msg, self.detail = msg, detail or {}


def why(e):
    return "timeout" if isinstance(e, (asyncio.TimeoutError, TimeoutError)) else (
        "unreachable" if isinstance(e, httpx.TransportError) else type(e).__name__)


def _consume(t):
    if not t.cancelled():
        t.exception()


class Coordinator:
    def __init__(self, data_dir="data"):
        self.data_dir = os.path.join(ROOT, data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.db = sqlite3.connect(os.path.join(self.data_dir, "coordinator.db"), check_same_thread=False)
        self.db.execute("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v INTEGER)")
        self.db.execute("CREATE TABLE IF NOT EXISTS committed(key TEXT PRIMARY KEY, version INTEGER, deleted INTEGER)")
        row = self.db.execute("SELECT v FROM meta WHERE k='counter'").fetchone()
        self.counter = row[0] if row else 0
        self.procs, self.groups, self.client = {}, None, None
        self.health = {n: {"up": False, "delay_ms": 0, "keys": 0, "latest": 0} for n in NODES}
        self.logs = collections.deque(maxlen=300)
        self.stats = dict(writes_ok=0, writes_failed=0, reads_ok=0, reads_failed=0, repairs=0, syncs=0)
        self.wlat, self.rlat = collections.deque(maxlen=200), collections.deque(maxlen=200)
        self.wlock = asyncio.Lock()
        self.task = None

    # ---------- infrastructure ----------
    def log(self, msg, level="info"):
        self.logs.append({"t": time.strftime("%H:%M:%S"), "msg": msg, "level": level})

    async def rpc(self, n, method, path, timeout=TIMEOUT, **kw):
        async def go():
            r = await self.client.request(method, f"http://127.0.0.1:{NODES[n]}{path}", **kw)
            r.raise_for_status()
            return r.json()
        return await asyncio.wait_for(go(), timeout)

    def spawn(self, n):
        p = self.procs.get(n)
        if p and p.poll() is None:
            return
        self.procs[n] = subprocess.Popen(
            [sys.executable, "-m", "node.server", "--id", n, "--port", str(NODES[n]),
             "--db", os.path.join(self.data_dir, f"node_{n.lower()}.db")],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    async def _ping(self, n):
        try:
            h = await self.rpc(n, "GET", "/internal/health", timeout=0.8)
            self.health[n] = {"up": True, "delay_ms": h["delay_ms"], "keys": h["keys"], "latest": h["latest"]}
        except Exception:
            self.health[n] = {**self.health[n], "up": False}

    async def start(self):
        self.client = httpx.AsyncClient()
        for n in NODES:
            self.spawn(n)
        for _ in range(60):
            await asyncio.gather(*[self._ping(n) for n in NODES])
            if all(h["up"] for h in self.health.values()):
                break
            await asyncio.sleep(0.25)
        mx = 0  # never reuse a version, even if coordinator state were lost
        for n in NODES:
            try:
                snap = await self.rpc(n, "GET", "/internal/snapshot")
                mx = max([mx] + [r["version"] for r in snap["records"]])
            except Exception:
                pass
        self.counter = max(self.counter, mx)
        self.log(f"TRIAD KV started — N={N}, W={W}, R={R}, version counter at {self.counter}", "ok")
        self.task = asyncio.create_task(self.monitor())

    async def stop(self):
        if self.task:
            self.task.cancel()
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()
        if self.client:
            await self.client.aclose()

    async def monitor(self):
        tick = 0
        while True:
            try:
                before = {n: h["up"] for n, h in self.health.items()}
                await asyncio.gather(*[self._ping(n) for n in NODES])
                back = [n for n in NODES if self.health[n]["up"] and not before[n]]
                for n in NODES:
                    if before[n] and not self.health[n]["up"]:
                        self.log(f"Node {n} detected OFFLINE", "err")
                for n in back:
                    self.log(f"Node {n} is back online — starting anti-entropy sync", "ok")
                tick += 1
                if back or tick % 5 == 0:
                    await self.sync("recovery" if back else "periodic")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.log(f"monitor error: {e!r}", "err")
            await asyncio.sleep(1)

    # ---------- partition view ----------
    def view(self, via=None):
        if not self.groups:
            return list(NODES)
        if via:
            g = next((g for g in self.groups if via in g), None)
            if g is None:
                return []
        else:
            g = max(self.groups, key=len)  # the coordinator sits on the majority side
        return [n for n in NODES if n in g]

    # ---------- writes ----------
    async def _write_quorum(self, reach, rec):
        tasks = {asyncio.create_task(self.rpc(n, "POST", "/internal/put", json=rec)): n for n in reach}
        pending, acks, fails = set(tasks), [], {}
        while pending and len(acks) < W and len(acks) + len(pending) >= W:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                try:
                    r = t.result()
                    if r["version"] >= rec["version"]:
                        acks.append(tasks[t])
                    else:
                        fails[tasks[t]] = "rejected"
                except Exception as e:
                    fails[tasks[t]] = why(e)
        for t in pending:
            t.add_done_callback(_consume)
        return acks, fails, [tasks[t] for t in pending]

    async def write(self, key, value, via=None, deleted=False):
        t0, op, reach = time.perf_counter(), ("DELETE" if deleted else "PUT"), self.view(via)
        if len(reach) < W:
            self.stats["writes_failed"] += 1
            self.log(f"{op} {key} REJECTED — only {len(reach)}/{N} node(s) reachable from this side (need {W})", "err")
            raise QuorumError(f"write quorum unavailable: only {len(reach)} node(s) reachable, need {W}", {"reachable": reach})
        async with self.wlock:
            self.counter += 1
            v = self.counter
            self.db.execute("INSERT OR REPLACE INTO meta VALUES('counter',?)", (v,))
            self.db.commit()
            rec = {"key": key, "value": None if deleted else value, "version": v, "deleted": deleted, "force": False}
            acks, fails, slow = await self._write_quorum(reach, rec)
            ok = len(acks) >= W
            if ok:
                self.db.execute("INSERT OR REPLACE INTO committed VALUES(?,?,?)", (key, v, int(deleted)))
                self.db.commit()
        ms = round((time.perf_counter() - t0) * 1000, 1)
        detail = {"key": key, "version": v, "acks": acks, "failed": fails, "slow": slow, "latency_ms": ms}
        if not ok:
            self.stats["writes_failed"] += 1
            self.log(f"{op} {key} v{v} NOT COMMITTED — {len(acks)}/{W} acks, failures {fails}", "err")
            raise QuorumError(f"write not committed: {len(acks)}/{W} acks (outcome on replicas uncertain, reads ignore it)", detail)
        self.stats["writes_ok"] += 1
        self.wlat.append(ms)
        extra = f" · not waiting for {slow}" if slow else (f" · failed {list(fails)}" if fails else "")
        self.log(f"{op} {key} v{v} committed — {len(acks)}/{N} acks {acks} in {ms} ms{extra}", "ok")
        return {"ok": True, **detail, "quorum": f"{len(acks)}/{N} acks (need {W})"}

    # ---------- reads ----------
    async def read(self, key, via=None):
        t0, reach = time.perf_counter(), self.view(via)
        if len(reach) < R:
            self.stats["reads_failed"] += 1
            self.log(f"GET {key} REJECTED — only {len(reach)}/{N} node(s) reachable from this side (need {R})", "err")
            raise QuorumError(f"read quorum unavailable: only {len(reach)} node(s) reachable, need {R}", {"reachable": reach})
        row = self.db.execute("SELECT version,deleted FROM committed WHERE key=?", (key,)).fetchone()
        cv, cdel = (row[0], bool(row[1])) if row else (0, False)
        tasks = {asyncio.create_task(self.rpc(n, "GET", "/internal/get", params={"key": key})): n for n in reach}
        pending, resp, fails = set(tasks), {}, {}
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                try:
                    resp[tasks[t]] = t.result()
                except Exception as e:
                    fails[tasks[t]] = why(e)
            if len(resp) >= R and (cv == 0 or any(x["version"] == cv for x in resp.values())):
                break
        for t in pending:
            t.add_done_callback(_consume)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        if len(resp) < R:
            self.stats["reads_failed"] += 1
            self.log(f"GET {key} FAILED — {len(resp)}/{R} replicas answered {fails}", "err")
            raise QuorumError(f"read quorum unavailable: {len(resp)}/{R} replicas answered", {"failed": fails})
        versions = {n: x["version"] for n, x in resp.items()}
        if cv == 0:
            self.stats["reads_ok"] += 1
            self.rlat.append(ms)
            self.log(f"GET {key} → not found ({len(resp)} replicas agree nothing is committed)", "info")
            return {"ok": True, "found": False, "key": key, "replicas": versions, "latency_ms": ms}
        best = next((x for x in resp.values() if x["version"] == cv), None)
        if best is None:
            self.stats["reads_failed"] += 1
            self.log(f"GET {key} refused — cannot verify committed v{cv} among {versions}", "err")
            raise QuorumError(f"cannot verify latest committed version v{cv}; refusing to guess", {"replicas": versions})
        repaired = await self._read_repair(key, cv, best, resp)
        self.stats["reads_ok"] += 1
        self.rlat.append(ms)
        self.log(f"GET {key} → v{cv} from {len(resp)} replicas {versions} in {ms} ms"
                 + (f" · read-repaired {repaired}" if repaired else ""), "ok")
        base = {"ok": True, "key": key, "version": cv, "replicas": versions, "repaired": repaired, "latency_ms": ms}
        return {**base, "found": False, "deleted": True} if cdel else {**base, "found": True, "value": best["value"]}

    async def _read_repair(self, key, cv, best, resp):
        stale = [n for n, x in resp.items() if x["version"] != cv]
        if not stale:
            return []
        done = []
        async with self.wlock:  # no concurrent write may be regressed by an old repair
            row = self.db.execute("SELECT version FROM committed WHERE key=?", (key,)).fetchone()
            if not row or row[0] != cv:
                return []
            for n in stale:
                body = {"key": key, "value": best["value"], "version": cv, "deleted": best["deleted"],
                        "force": resp[n]["version"] > cv}
                try:
                    await self.rpc(n, "POST", "/internal/repair", json=body)
                    done.append(n)
                    self.stats["repairs"] += 1
                except Exception:
                    pass
        return done

    # ---------- anti-entropy ----------
    async def sync(self, reason="manual"):
        async with self.wlock:
            reach = self.view(None)
            res = await asyncio.gather(*[self.rpc(n, "GET", "/internal/snapshot") for n in reach], return_exceptions=True)
            snaps = {n: {r["key"]: r for r in x["records"]} for n, x in zip(reach, res) if not isinstance(x, Exception)}
            fixed = 0
            for key, ver in self.db.execute("SELECT key,version FROM committed").fetchall():
                src = next((s[key] for s in snaps.values() if key in s and s[key]["version"] == ver), None)
                if not src:
                    continue
                for n, s in snaps.items():
                    cur = s.get(key)
                    if cur is None or cur["version"] != ver:
                        try:
                            await self.rpc(n, "POST", "/internal/repair",
                                           json={**src, "force": bool(cur and cur["version"] > ver)})
                            fixed += 1
                        except Exception:
                            pass
            self.stats["syncs"] += 1
            self.stats["repairs"] += fixed
            if fixed or reason == "manual":
                self.log(f"Anti-entropy sync ({reason}): {fixed} record(s) repaired across {list(snaps)}", "ok")
            return {"repaired": fixed, "nodes": list(snaps)}

    # ---------- fault simulation ----------
    def crash(self, n):
        p = self.procs.get(n)
        if p and p.poll() is None:
            p.kill()
            p.wait()
        self.health[n] = {**self.health[n], "up": False}
        self.log(f"Node {n} CRASHED (process killed)", "err")

    async def restart(self, n):
        self.spawn(n)
        for _ in range(40):
            await self._ping(n)
            if self.health[n]["up"]:
                break
            await asyncio.sleep(0.15)
        self.log(f"Node {n} process restarted — data reloaded from its own disk", "ok")

    async def set_delay(self, n, ms):
        await self.rpc(n, "POST", "/control/delay", json={"ms": ms})
        self.log(f"Node {n} artificial delay set to {ms} ms", "warn" if ms else "info")

    def partition(self, groups):
        flat = sorted(x for g in groups for x in g)
        if flat != sorted(NODES):
            raise ValueError("groups must cover every node exactly once")
        self.groups = [set(g) for g in groups]
        self.log("NETWORK PARTITION: " + " | ".join("{" + ",".join(sorted(g)) + "}" for g in self.groups), "err")

    def heal(self):
        self.groups = None
        self.log("Network healed — all nodes can communicate", "ok")

    # ---------- reporting ----------
    def status(self):
        default = self.view(None)
        alive = [n for n in default if self.health[n]["up"]]
        avg = lambda d: round(sum(d) / len(d), 1) if d else 0
        gi = lambda n: next((i for i, g in enumerate(self.groups or []) if n in g), None)
        return {
            "nodes": [{"id": n, "port": NODES[n], **self.health[n], "group": gi(n)} for n in NODES],
            "quorum": {"N": N, "R": R, "W": W, "alive": len(alive), "ok": len(alive) >= W},
            "partition": [sorted(g) for g in self.groups] if self.groups else None,
            "stats": {**self.stats, "avg_write_ms": avg(self.wlat), "avg_read_ms": avg(self.rlat)},
        }

    async def replicas(self):
        res = await asyncio.gather(*[self.rpc(n, "GET", "/internal/snapshot", timeout=1.0) for n in NODES],
                                   return_exceptions=True)
        nodes = {n: (None if isinstance(r, Exception) else {x["key"]: x for x in r["records"]})
                 for n, r in zip(NODES, res)}
        committed = {k: {"version": v, "deleted": bool(d)}
                     for k, v, d in self.db.execute("SELECT key,version,deleted FROM committed")}
        return {"nodes": nodes, "committed": committed}

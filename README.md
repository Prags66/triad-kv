# TRIAD KV: a distributed key-value store that never lies

Three independent replicas · quorum reads and writes (N=3, W=2, R=2) · versioned records · tombstones ·
read repair · anti-entropy recovery · live fault simulation · web dashboard. SDG 9.1 (resilient infrastructure).

## Quick start (Windows): run `start.bat`

One-time setup, from the project folder (Python 3 required):

```
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Then **double-click `start.bat`** (or type `.\start.bat` in the terminal). It starts the coordinator (:8000)
and three node processes (:8001-8003), then opens the dashboard at http://127.0.0.1:8000.
Keep that window open. Press `Ctrl + C` to stop.

## Run the tests: 20/20 checks pass

With the server running, open a second terminal in the project folder and type:

```
.venv\Scripts\python.exe tests\scenarios.py
```

The suite runs the failure scenarios T1 to T10 and a latency benchmark, and ends with `20/20 checks passed`.
In the run shown below, 30/30 writes succeeded with all nodes up (average 42.1 ms) and with one node down
(average 34.8 ms). Timings vary by machine. The tests leave their `t_...` keys in the store.

![Test suite output showing 20 of 20 checks passed](docs/screenshots/tests-passing.png)

### macOS / Linux

```
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python main.py
.venv/bin/python tests/scenarios.py    # in a second terminal
```

## Screenshots

**Quorum decision:** each request shows how the replicas voted.

![Committed write acknowledged by nodes A and B](docs/screenshots/quorum-decision.png)

**Cluster map and fault controls:** here node C has crashed while A and B stay online.

![Cluster map with node C crashed](docs/screenshots/cluster-controls.png)

**System overview, replica monitor and operation log**

![System statistics, replica table and operation log](docs/screenshots/monitor-and-log.png)

## Dashboard features

* **Quorum decision panel:** Committed, Verified answer or Refused, with each node's reply.
* **Live cluster map:** click a node to crash or restart it.
* **Fault controls:** crash, restart, 1 s or 5 s delay, clear delay, isolate, heal, force sync.
* **Read and write:** Put, Get and Delete, choosing which side of a partition the client is on.
* **Guided failure demo:** walks through crash, delay, partition and repair.
* **Load test and latency chart:** 30 writes with p50, p95 and max.
* **Replica monitor** with key filter, and an **operation log** with level filter and JSON export.
* Light and dark theme. Plain HTML, CSS and JavaScript with no build step.

## Architecture

Dashboard (HTML/JS) → Coordinator (FastAPI, :8000) → Nodes A, B, C (FastAPI, each with its own SQLite file,
running as real OS processes).

* `node/`: replica with version-guarded writes (an old message can never overwrite a newer record), tombstones and a delay flag.
* `coordinator/core.py`: quorum logic, persistent monotonic versions, read repair, anti-entropy, health monitor, fault simulator.
* `coordinator/api.py`: REST API and dashboard hosting.
* `tests/scenarios.py`: scenarios T1 to T10 and the latency benchmark.

## Why it "never lies"

1. A write is committed only after 2 of 3 acknowledgements, and the committed version is stored durably. Failed writes are never returned.
2. A read needs 2 replica answers and must see the committed version. Otherwise it refuses (503) instead of guessing.
3. Stale replicas are repaired on read and by anti-entropy (on node recovery and about every 5 s). Deletes are tombstones.
4. A minority partition refuses reads and writes, choosing consistency over availability.
5. Slow nodes don't block an operation once 2 replicas have answered. Per-request timeout is 2 s.

Partitions are simulated at the coordinator. Crashes and restarts act on real processes.

## API

| Method | Path | Purpose |
|---|---|---|
| PUT, GET, DELETE | `/api/kv/{key}` | Data operations (`?via=A\|B\|C` sets the client's side) |
| GET | `/api/status`, `/api/replicas`, `/api/logs` | Cluster state |
| POST | `/api/fault/crash\|restart\|delay/{node}` | Node faults |
| POST | `/api/fault/partition`, `/api/fault/heal`, `/api/sync` | Network and repair |
| GET | `/metrics` | Prometheus text format |

## Docker and CI

* `docker build -t triad-kv . && docker run -p 127.0.0.1:8000:8000 triad-kv`
  (fault endpoints have no authentication, so keep the port local).
* GitHub Actions (`.github/workflows/ci.yml`) runs the failure scenarios on every push and pull request.

## Known limits

* The single coordinator is a single point of failure and the only version authority.
* One unavailable replica is tolerated. With two, operations are refused.
* Partitions are simulated, not packet-level.
* A write that fails quorum has an uncertain outcome on replicas. Reads ignore it and repair purges it.
* No idempotency keys yet.
* Anti-entropy compares full snapshots. Merkle trees would be needed at scale.

## Demo order

Put and Get → crash B, Put still works → 5 s delay on C, Put is still fast → restart B and watch the sync in the log →
isolate C, set "Client connected to" to C, Put is refused → heal, then Get shows read repair → run the tests.

## Skills shown

Distributed systems (quorums, anti-entropy), backend (FastAPI, SQLite), frontend, testing, DevOps.

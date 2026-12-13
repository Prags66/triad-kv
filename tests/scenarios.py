"""End-to-end failure scenarios T1–T10 + latency benchmark.
Start the system first (python main.py), then: python tests/scenarios.py"""
import sys, time, httpx

c = httpx.Client(base_url="http://127.0.0.1:8000", timeout=20)
results = []
RUN = str(int(time.time()))


def check(name, cond, info=""):
    results.append(bool(cond))
    print(("PASS " if cond else "FAIL ") + name + (f"  [{info}]" if info else ""))


def put(k, v, via=None):
    return c.put(f"/api/kv/{k}", params={"via": via} if via else None, json={"value": v})


def get(k, via=None):
    return c.get(f"/api/kv/{k}", params={"via": via} if via else None)


def reps():
    return c.get("/api/replicas").json()


def wait(fn, t=15):
    end = time.time() + t
    while time.time() < end:
        if fn():
            return True
        time.sleep(0.3)
    return False


def has(n, k, v):
    r = reps()["nodes"][n]
    return bool(r) and k in r and not r[k]["deleted"] and r[k]["value"] == v


def tomb(n, k):
    r = reps()["nodes"][n]
    return bool(r) and k in r and r[k]["deleted"]


def reset():
    c.post("/api/fault/heal")
    for n in "ABC":
        c.post(f"/api/fault/restart/{n}")
    for n in "ABC":
        c.post(f"/api/fault/delay/{n}", params={"ms": 0})
    time.sleep(1.5)


reset()
k = f"t_{RUN}"

# T1/T2 normal write replicates to all three, read returns it
r = put(k + "a", "Pragati")
check("T1 write replicated to all 3 nodes", r.status_code == 200 and wait(lambda: all(has(n, k + "a", "Pragati") for n in "ABC"), 4))
g = get(k + "a").json()
check("T2 read returns correct value", g.get("value") == "Pragati", f"v{g.get('version')}")

# T3 one node down: still available
c.post("/api/fault/crash/B")
r = put(k + "b", "Rahul")
check("T3 write succeeds with one node crashed", r.status_code == 200 and sorted(r.json()["acks"]) == ["A", "C"])
check("T3 read succeeds with one node crashed", get(k + "b").json().get("value") == "Rahul")

# T4 two nodes down: must refuse (never guess)
c.post("/api/fault/crash/C")
check("T4 write refused without quorum", put(k + "c", "X").status_code == 503)
check("T4 read refused without quorum", get(k + "a").status_code == 503)
c.post("/api/fault/restart/B"); c.post("/api/fault/restart/C")
check("T7 restarted nodes receive missed data (anti-entropy)", wait(lambda: has("B", k + "b", "Rahul") and has("C", k + "b", "Rahul"), 12))
check("T4 refused write left no committed value", get(k + "c").status_code == 404)

# T5 slow node: quorum completes without waiting
c.post("/api/fault/delay/C", params={"ms": 5000})
t0 = time.time(); r = put(k + "d", "fast"); dt = time.time() - t0
check("T5 write with 5s-delayed node finishes fast", r.status_code == 200 and dt < 1.5, f"{dt*1000:.0f} ms, acks {r.json().get('acks')}")
t0 = time.time(); g = get(k + "d"); dt = time.time() - t0
check("T5 read with 5s-delayed node finishes fast", g.json().get("value") == "fast" and dt < 1.5, f"{dt*1000:.0f} ms")
c.post("/api/fault/delay/C", params={"ms": 0})
time.sleep(5.5)

# T6/T8 partition: minority refuses, majority continues, heal -> stale node repaired
c.post("/api/fault/partition", json={"groups": [["A", "B"], ["C"]]})
check("T8 minority side refuses writes", put(k + "e", "evil", via="C").status_code == 503)
check("T8 minority side refuses reads", get(k + "d", via="C").status_code == 503)
check("T8 majority side keeps working", put(k + "d", "v2").status_code == 200)
check("T8 isolated node stayed stale", has("C", k + "d", "fast"))
c.post("/api/fault/heal")
g = get(k + "d").json()
check("T6 read after heal returns newest value, never stale", g.get("value") == "v2", f"repaired {g.get('repaired')}")
check("T6 stale replica repaired", wait(lambda: has("C", k + "d", "v2"), 10))

# T9 tombstone prevents resurrection
put(k + "f", "alive"); wait(lambda: has("C", k + "f", "alive"), 4)
c.post("/api/fault/crash/C")
check("T9 delete succeeds with one node down", c.delete(f"/api/kv/{k}f").status_code == 200)
c.post("/api/fault/restart/C")
check("T9 deleted key not resurrected by stale replica", get(k + "f").status_code == 404)
check("T9 tombstone reaches restarted node", wait(lambda: tomb("C", k + "f"), 12))

# T10 durability: kill every node process, restart, data persists
for n in "ABC":
    c.post(f"/api/fault/crash/{n}")
for n in "ABC":
    c.post(f"/api/fault/restart/{n}")
time.sleep(1.5)
check("T10 committed data survives full restart", get(k + "d").json().get("value") == "v2")

# Benchmark (real measurements)
def bench(label, n=30):
    ok, lat = 0, []
    for i in range(n):
        t0 = time.time(); r = put(f"{k}_b{label}{i}", i); lat.append((time.time() - t0) * 1000); ok += r.status_code == 200
    print(f"BENCH {label}: {ok}/{n} writes ok, avg {sum(lat)/len(lat):.1f} ms, max {max(lat):.1f} ms")
bench("all-up")
c.post("/api/fault/crash/B"); bench("one-down")
c.post("/api/fault/restart/B")
wait(lambda: all(r for r in [reps()["nodes"]["B"]]), 5)

print(f"\n{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)

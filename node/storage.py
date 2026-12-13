"""Per-node persistent storage (its own SQLite file). Version-guarded writes."""
import json, sqlite3, threading


class Storage:
    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY, value TEXT, "
                        "version INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0)")
        self.db.commit()

    def get(self, key):
        row = self.db.execute("SELECT value,version,deleted FROM kv WHERE key=?", (key,)).fetchone()
        if not row:
            return {"key": key, "found": False, "value": None, "version": 0, "deleted": False}
        return {"key": key, "found": True, "value": json.loads(row[0]), "version": row[1], "deleted": bool(row[2])}

    def apply(self, key, value, version, deleted, force=False):
        """Apply only if newer (an old replication message can never overwrite a newer record).
        force=True is used solely by the coordinator to replace an uncommitted orphan write."""
        with self.lock:
            row = self.db.execute("SELECT version FROM kv WHERE key=?", (key,)).fetchone()
            cur = row[0] if row else 0
            if force or version > cur:
                self.db.execute(
                    "INSERT INTO kv(key,value,version,deleted) VALUES(?,?,?,?) ON CONFLICT(key) DO UPDATE SET "
                    "value=excluded.value,version=excluded.version,deleted=excluded.deleted",
                    (key, json.dumps(value), version, int(deleted)))
                self.db.commit()
                return True, version
            return False, cur

    def snapshot(self):
        return [{"key": k, "value": json.loads(v), "version": ver, "deleted": bool(d)}
                for k, v, ver, d in self.db.execute("SELECT key,value,version,deleted FROM kv ORDER BY key")]

    def stats(self):
        n, mx = self.db.execute("SELECT COUNT(*),COALESCE(MAX(version),0) FROM kv").fetchone()
        return {"keys": n, "latest": mx}

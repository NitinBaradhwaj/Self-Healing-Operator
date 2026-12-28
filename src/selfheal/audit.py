"""Audit log and write-ahead log: every decision and action, with its reasons.

SQLite for local development; the same table moves to Postgres when the
operator runs in the cluster.

States: PLANNED -> APPLIED -> VERIFYING -> SUCCEEDED | ROLLED_BACK | FAILED
        OBSERVED and ESCALATED for decisions that change nothing.
"""
import json
import sqlite3
import threading
import time
import uuid
from typing import Any

ACTIVE = ("PLANNED", "APPLIED", "VERIFYING")
JSON_FIELDS = ("reasons", "original", "target")

SCHEMA = """
CREATE TABLE IF NOT EXISTS records (
    id          TEXT PRIMARY KEY,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL,
    namespace   TEXT NOT NULL,
    workload    TEXT NOT NULL,
    container   TEXT NOT NULL,
    failure     TEXT NOT NULL,
    action      TEXT NOT NULL,
    state       TEXT NOT NULL,
    confidence  REAL,
    reasons     TEXT,
    original    TEXT,
    target      TEXT,
    verify_at   REAL,
    detail      TEXT
)
"""


class AuditStore:
    def __init__(self, path: str) -> None:
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        self._db.execute(SCHEMA)

    def _rows(self, sql: str, args: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(sql, args).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            for k in JSON_FIELDS:
                if d.get(k) is not None:
                    d[k] = json.loads(d[k])
            out.append(d)
        return out

    def create(self, **fields: Any) -> str:
        rid = uuid.uuid4().hex[:12]
        now = time.time()
        row = {"id": rid, "created_at": now, "updated_at": now, **fields}
        for k in JSON_FIELDS:
            if k in row:
                row[k] = json.dumps(row[k])
        cols = ", ".join(row)
        marks = ", ".join("?" for _ in row)
        with self._lock:
            self._db.execute(f"INSERT INTO records ({cols}) VALUES ({marks})", tuple(row.values()))
        return rid

    def update(self, rid: str, **fields: Any) -> None:
        fields["updated_at"] = time.time()
        for k in JSON_FIELDS:
            if k in fields:
                fields[k] = json.dumps(fields[k])
        sets = ", ".join(f"{k} = ?" for k in fields)
        with self._lock:
            self._db.execute(f"UPDATE records SET {sets} WHERE id = ?", (*fields.values(), rid))

    def get(self, rid: str) -> dict[str, Any]:
        return self._rows("SELECT * FROM records WHERE id = ?", (rid,))[0]

    def unfinished(self) -> list[dict[str, Any]]:
        return self._rows(f"SELECT * FROM records WHERE state IN {ACTIVE} ORDER BY created_at")

    def active_for(self, ns: str, workload: str) -> bool:
        return bool(self._rows(
            f"SELECT id FROM records WHERE namespace=? AND workload=? AND state IN {ACTIVE}", (ns, workload)))

    def recent_decision(self, ns: str, workload: str, container: str, failure: str, within_s: float) -> bool:
        """Any decision for this exact incident recently? Used to log each incident once."""
        return bool(self._rows(
            "SELECT id FROM records WHERE namespace=? AND workload=? AND container=? AND failure=? "
            "AND action != 'auto-fix' AND created_at >= ?",
            (ns, workload, container, failure, time.time() - within_s)))

    def attempts_since(self, ns: str, workload: str, since: float) -> int:
        return len(self._rows(
            "SELECT id FROM records WHERE namespace=? AND workload=? AND action='auto-fix' "
            "AND state != 'FAILED' AND created_at >= ?", (ns, workload, since)))

    def actions_since_ns(self, ns: str, since: float) -> int:
        return len(self._rows(
            "SELECT id FROM records WHERE namespace=? AND action='auto-fix' AND created_at >= ?", (ns, since)))

    def last_action_ts(self, ns: str, workload: str) -> float | None:
        rows = self._rows(
            "SELECT created_at FROM records WHERE namespace=? AND workload=? AND action='auto-fix' "
            "ORDER BY created_at DESC LIMIT 1", (ns, workload))
        return rows[0]["created_at"] if rows else None

    def has_success(self, ns: str, workload: str) -> bool:
        return bool(self._rows(
            "SELECT id FROM records WHERE namespace=? AND workload=? AND state='SUCCEEDED'", (ns, workload)))

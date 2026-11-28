# db.py
"""
Slate's job journal: ~/DIT_Projects/slate.db (SQLite).

Every copy job is written down when it is queued and again when it ends.
If Slate is killed part way through, the jobs still marked as unfinished
are offered again on the next launch. Finished jobs stay in each project's
own project_state.json, so a project's history travels with its folder.

There is deliberately no checksum cache. A cached checksum would let a
re-run skip reading a copy back from the drive, and reading it back is the
whole point of verification.
"""
import json
import os
import sqlite3
import threading
from datetime import datetime

from config import PROJECTS_BASE_DIR

DB_PATH = os.path.join(PROJECTS_BASE_DIR, "slate.db")

# A job in one of these states when Slate starts was cut off by a crash or a kill.
UNFINISHED = ("Scanning", "Queued", "Running")

_lock = threading.RLock()
_conn = None
_conn_path = None

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_uid TEXT NOT NULL,
    project_path TEXT NOT NULL,
    job_type TEXT DEFAULT 'copy',
    status TEXT,
    payload_json TEXT,
    report_json TEXT,
    total_size INTEGER DEFAULT 0,
    created_at TEXT,
    updated_at TEXT,
    UNIQUE(job_uid, project_path)
);
CREATE INDEX IF NOT EXISTS idx_jobs_project_status ON jobs(project_path, status);
"""


def _connect():
    global _conn, _conn_path
    if _conn is None or _conn_path != DB_PATH:
        if _conn is not None:
            _conn.close()
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.execute("PRAGMA journal_mode=WAL")
        _conn.execute("PRAGMA busy_timeout=5000")
        _conn.row_factory = sqlite3.Row
        _conn.executescript(_SCHEMA)
        _conn.commit()
        _conn_path = DB_PATH
    return _conn


def close():
    global _conn, _conn_path
    with _lock:
        if _conn is not None:
            _conn.close()
        _conn, _conn_path = None, None


def _dump(obj):
    return json.dumps(obj, default=str)


def _load_report(raw):
    if not raw:
        return {}
    data = json.loads(raw)
    for key in ("start_time", "end_time"):
        if isinstance(data.get(key), str):
            try:
                data[key] = datetime.fromisoformat(data[key])
            except ValueError:
                pass
    return data


def upsert_job(job_dict, project_path):
    with _lock:
        conn = _connect()
        now = datetime.now().isoformat()
        report = job_dict.get("report") or {}
        conn.execute(
            """INSERT INTO jobs (job_uid, project_path, job_type, status, payload_json, report_json, total_size, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(job_uid, project_path) DO UPDATE SET
                 job_type=excluded.job_type, status=excluded.status,
                 payload_json=excluded.payload_json, report_json=excluded.report_json,
                 total_size=excluded.total_size, updated_at=excluded.updated_at""",
            (
                job_dict.get("id"), project_path, job_dict.get("job_type", "copy"),
                job_dict.get("status", "Queued"), _dump({k: v for k, v in job_dict.items() if k != "report"}),
                _dump(report), report.get("total_size", 0) or 0, now, now,
            ),
        )
        conn.commit()


def update_job_status(job_uid, status_label, project_path, report=None):
    with _lock:
        conn = _connect()
        sets = ["status=?", "updated_at=?"]
        params = [status_label, datetime.now().isoformat()]
        if report is not None:
            sets.append("report_json=?")
            params.append(_dump(report))
            if "total_size" in report:
                sets.append("total_size=?")
                params.append(report.get("total_size", 0) or 0)
        params.extend([job_uid, project_path])
        conn.execute(f"UPDATE jobs SET {', '.join(sets)} WHERE job_uid=? AND project_path=?", params)
        conn.commit()


def delete_job(job_uid, project_path):
    with _lock:
        conn = _connect()
        conn.execute("DELETE FROM jobs WHERE job_uid=? AND project_path=?", (job_uid, project_path))
        conn.commit()


def _interrupted_rows(project_path):
    marks = ",".join("?" * len(UNFINISHED))
    return _connect().execute(
        f"SELECT * FROM jobs WHERE project_path=? AND status IN ({marks}) ORDER BY id",
        (project_path, *UNFINISHED),
    ).fetchall()


def _row_to_job_dict(row):
    payload = json.loads(row["payload_json"]) if row["payload_json"] else {}
    payload["id"] = row["job_uid"]
    payload["status"] = row["status"]
    payload["job_type"] = row["job_type"]
    payload["report"] = _load_report(row["report_json"])
    return payload


def count_interrupted_jobs(project_path):
    with _lock:
        return len(_interrupted_rows(project_path))


def get_interrupted_jobs(project_path):
    with _lock:
        return [_row_to_job_dict(r) for r in _interrupted_rows(project_path)]


def mark_jobs_status(status_label, project_path, job_uids=None):
    with _lock:
        conn = _connect()
        now = datetime.now().isoformat()
        uids = job_uids or [r["job_uid"] for r in _interrupted_rows(project_path)]
        conn.executemany(
            "UPDATE jobs SET status=?, updated_at=? WHERE job_uid=? AND project_path=?",
            [(status_label, now, u, project_path) for u in uids],
        )
        conn.commit()

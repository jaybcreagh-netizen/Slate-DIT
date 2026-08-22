# db.py
import json
import os
import sqlite3
import threading
from datetime import datetime

from config import PROJECTS_BASE_DIR

DB_PATH = os.path.join(PROJECTS_BASE_DIR, "slate.db")

_lock = threading.RLock()
_conn = None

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

CREATE TABLE IF NOT EXISTS file_hashes (
    path TEXT NOT NULL,
    size INTEGER NOT NULL,
    mtime REAL NOT NULL,
    hash_type TEXT NOT NULL,
    hash_value TEXT NOT NULL,
    computed_at TEXT,
    PRIMARY KEY (path, size, mtime, hash_type)
);
"""


def _connect():
    global _conn
    if _conn is None:
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.execute("PRAGMA journal_mode=WAL")
        _conn.execute("PRAGMA busy_timeout=5000")
        _conn.row_factory = sqlite3.Row
        _conn.executescript(_SCHEMA)
        _conn.commit()
    return _conn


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


def update_job_status(job_uid, project_path, status_label, report=None):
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
    conn = _connect()
    if project_path:
        rows = conn.execute(
            "SELECT * FROM jobs WHERE project_path=? AND status IN ('Queued','Running') ORDER BY id",
            (project_path,),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM jobs WHERE status IN ('Queued','Running') ORDER BY id"
        ).fetchall()
    return rows


def _row_to_job_dict(row):
    payload = json.loads(row["payload_json"]) if row["payload_json"] else {}
    payload["id"] = row["job_uid"]
    payload["status"] = row["status"]
    payload["job_type"] = row["job_type"]
    payload["report"] = _load_report(row["report_json"])
    return payload


def count_interrupted_jobs(project_path=None):
    with _lock:
        return len(_interrupted_rows(project_path))


def get_interrupted_jobs(project_path=None):
    with _lock:
        return [_row_to_job_dict(r) for r in _interrupted_rows(project_path)]


def mark_jobs_status(status_label, project_path, job_uids=None):
    with _lock:
        conn = _connect()
        now = datetime.now().isoformat()
        if job_uids:
            marks = [(status_label, now, u, project_path) for u in job_uids]
        else:
            marks = [(status_label, now, r["job_uid"], project_path) for r in _interrupted_rows(project_path)]
        conn.executemany(
            "UPDATE jobs SET status=?, updated_at=? WHERE job_uid=? AND project_path=?", marks
        )
        conn.commit()


def import_completed_jobs(job_dicts, project_path):
    imported = 0
    with _lock:
        conn = _connect()
        now = datetime.now().isoformat()
        for jd in job_dicts:
            cur = conn.execute(
                "SELECT 1 FROM jobs WHERE job_uid=? AND project_path=?", (jd.get("id"), project_path)
            )
            if cur.fetchone():
                continue
            report = jd.get("report") or {}
            conn.execute(
                """INSERT OR IGNORE INTO jobs (job_uid, project_path, job_type, status, payload_json, report_json, total_size, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    jd.get("id"), project_path, jd.get("job_type", "copy"), jd.get("status", "Completed"),
                    _dump({k: v for k, v in jd.items() if k != "report"}), _dump(report),
                    report.get("total_size", 0) or 0, now, now,
                ),
            )
            imported += 1
        conn.commit()
    return imported


def get_completed_jobs(project_path):
    with _lock:
        conn = _connect()
        rows = conn.execute(
            "SELECT * FROM jobs WHERE project_path=? AND status NOT IN ('Queued','Running') ORDER BY id",
            (project_path,),
        ).fetchall()
        return [_row_to_job_dict(r) for r in rows]


def cache_get_hash(path, size, mtime, hash_type):
    with _lock:
        conn = _connect()
        row = conn.execute(
            "SELECT hash_value FROM file_hashes WHERE path=? AND size=? AND mtime=? AND hash_type=?",
            (path, size, mtime, hash_type),
        ).fetchone()
        return row["hash_value"] if row else None


def cache_put_hash(path, size, mtime, hash_type, hash_value):
    with _lock:
        conn = _connect()
        conn.execute(
            """INSERT OR REPLACE INTO file_hashes (path, size, mtime, hash_type, hash_value, computed_at)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (path, size, mtime, hash_type, hash_value, datetime.now().isoformat()),
        )
        conn.commit()

"""SQLite connection helpers and schema management."""
from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator

# One re-entrant lock per live connection. sqlite3.Connection supports neither
# attribute assignment nor weak references, so key by id() and clean up on
# close(). Connections in this project are long-lived singletons.
_LOCKS: dict[int, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()

SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS events (
    fingerprint TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('firing', 'recovery')),
    summary     TEXT NOT NULL,
    received_at REAL NOT NULL,
    PRIMARY KEY (fingerprint, seq)
);

CREATE TABLE IF NOT EXISTS alerts (
    fingerprint     TEXT PRIMARY KEY,
    current_seq     INTEGER NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('firing', 'recovered')),
    summary         TEXT NOT NULL,
    round           INTEGER NOT NULL DEFAULT 0,
    last_event_at   REAL NOT NULL,
    updated_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS notifications (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    notification_no TEXT NOT NULL UNIQUE,
    fingerprint     TEXT NOT NULL,
    round           INTEGER NOT NULL,
    kind            TEXT NOT NULL
                    CHECK (kind IN ('firing', 'recovery', 'escalation')),
    summary         TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'in_transit', 'delivered', 'failed')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_retry_at   REAL NOT NULL DEFAULT 0,
    enqueued_at     REAL NOT NULL,
    delivered_at    REAL,
    last_error      TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_notifications_fp_round_kind
    ON notifications(fingerprint, round, kind);
CREATE INDEX IF NOT EXISTS ix_notifications_dispatch
    ON notifications(status, next_retry_at);

CREATE TABLE IF NOT EXISTS silences (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    until_ts   REAL NOT NULL,
    reason     TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);

-- On-call acknowledgements, scoped per fingerprint AND round. An ack for an old
-- round can never touch a later round's escalation state.
CREATE TABLE IF NOT EXISTS acknowledgments (
    fingerprint     TEXT NOT NULL,
    round           INTEGER NOT NULL,
    acknowledged_at REAL NOT NULL,
    PRIMARY KEY (fingerprint, round)
);

-- Backup-on-call escalation lifecycle. The deadline is fixed only once the
-- firing notification has been delivered and the alert is still firing. Once
-- the escalation enters 'in_flight' (outbox row created) neither a late ack
-- nor a recovery may erase or mutate the record.
CREATE TABLE IF NOT EXISTS escalations (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    fingerprint   TEXT NOT NULL,
    round         INTEGER NOT NULL,
    status        TEXT NOT NULL
                  CHECK (status IN ('scheduled', 'in_flight', 'delivered',
                                    'cancelled_ack', 'cancelled_recovery')),
    deadline_ts   REAL,
    notification_no TEXT,
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL,
    UNIQUE (fingerprint, round)
);

CREATE INDEX IF NOT EXISTS ix_escalations_sweep
    ON escalations(status, deadline_ts);

-- Global runtime settings (single row). ack_timeout_seconds applies to all
-- subsequent firing rounds; <= 0 disables overdue escalation.
CREATE TABLE IF NOT EXISTS settings (
    id                  INTEGER PRIMARY KEY CHECK (id = 1),
    ack_timeout_seconds REAL NOT NULL DEFAULT 60,
    updated_at          REAL NOT NULL
);
"""

DEFAULT_ACK_TIMEOUT_SECONDS = 60.0


def _migrate_legacy_schema(conn: sqlite3.Connection) -> None:
    """Upgrade databases created before escalation support existed.

    Older builds constrained notifications.kind to ('firing','recovery') and
    lacked the new tables. SQLite cannot ALTER a CHECK constraint, so when the
    old constraint is detected the notifications table is rebuilt with the
    widened constraint while preserving every row and its primary key id
    (dispatch ordering and per-fingerprint head-of-line logic depend on ids).
    """
    sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='notifications'"
    ).fetchone()
    if sql is not None and "'escalation'" not in (sql["sql"] or ""):
        conn.executescript(
            """
            CREATE TABLE notifications_new (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                notification_no TEXT NOT NULL UNIQUE,
                fingerprint     TEXT NOT NULL,
                round           INTEGER NOT NULL,
                kind            TEXT NOT NULL
                                CHECK (kind IN ('firing', 'recovery', 'escalation')),
                summary         TEXT NOT NULL,
                status          TEXT NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending', 'in_transit', 'delivered', 'failed')),
                attempts        INTEGER NOT NULL DEFAULT 0,
                next_retry_at   REAL NOT NULL DEFAULT 0,
                enqueued_at     REAL NOT NULL,
                delivered_at    REAL,
                last_error      TEXT
            );
            INSERT INTO notifications_new
                SELECT id, notification_no, fingerprint, round, kind, summary, status,
                       attempts, next_retry_at, enqueued_at, delivered_at, last_error
                FROM notifications;
            DROP TABLE notifications;
            ALTER TABLE notifications_new RENAME TO notifications;
            CREATE UNIQUE INDEX ux_notifications_fp_round_kind
                ON notifications(fingerprint, round, kind);
            CREATE INDEX ix_notifications_dispatch
                ON notifications(status, next_retry_at);
            """
        )


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # WAL keeps readers working while the worker writes; foreign keys and
    # explicit transactions give us the atomicity guarantees we rely on.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    with _LOCKS_GUARD:
        _LOCKS[id(conn)] = threading.RLock()
    return conn


def close(conn: sqlite3.Connection) -> None:
    with _LOCKS_GUARD:
        _LOCKS.pop(id(conn), None)
    conn.close()


def init_db(db_path: str) -> None:
    # Import lazily: config reads environment variables, and keeping the import
    # local avoids a config<->db import cycle at module load time.
    from .config import AppConfig

    seed_timeout = AppConfig().ack_timeout_seconds
    conn = connect(db_path)
    try:
        conn.executescript(SCHEMA)
        _migrate_legacy_schema(conn)
        conn.execute(
            "INSERT INTO settings(id, ack_timeout_seconds, updated_at) "
            "VALUES (1, ?, ?) ON CONFLICT(id) DO NOTHING",
            (seed_timeout, time.time()),
        )
        conn.commit()
    finally:
        close(conn)


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Serialized write transaction with lock-retry.

    The connection's RLock makes multi-threaded ingestion on one connection
    safe; BEGIN IMMEDIATE plus the busy timeout/retry backstop handles
    multi-process contention. Application-level checks stay inside the
    transaction, making each read-check-write sequence atomic.
    """
    lock = _LOCKS.get(id(conn))
    if lock is not None:
        lock.acquire()
    attempt = 0
    try:
        while True:
            try:
                conn.execute("BEGIN IMMEDIATE")
                break
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or attempt >= 50:
                    raise
                attempt += 1
                time.sleep(0.02 * attempt)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    finally:
        if lock is not None:
            lock.release()

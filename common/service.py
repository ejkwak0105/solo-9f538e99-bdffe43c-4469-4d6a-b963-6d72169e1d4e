"""Core alerting logic: event ingestion, silences and the notification outbox."""
from __future__ import annotations

import sqlite3
import time
from typing import Any, Callable, Optional

from .db import DEFAULT_ACK_TIMEOUT_SECONDS, transaction

VALID_KINDS = ("firing", "recovery", "escalation")
ESCALATION_KIND = "escalation"


class Reject(Exception):
    """A request that violates the ordering/idempotency rules (HTTP 409)."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


# --------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------- #
def validate_event(payload: Any) -> dict:
    if not isinstance(payload, dict):
        raise Reject("invalid_payload", "event body must be a JSON object")
    fingerprint = payload.get("fingerprint")
    if not isinstance(fingerprint, str) or not fingerprint.strip():
        raise Reject("invalid_payload", "fingerprint must be a non-empty string")
    seq = payload.get("seq")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
        raise Reject("invalid_payload", "seq must be a non-negative integer")
    kind = payload.get("kind")
    if kind not in VALID_KINDS:
        raise Reject(
            "invalid_payload", "kind must be 'firing', 'recovery' or 'escalation'"
        )
    summary = payload.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        raise Reject("invalid_payload", "summary must be a non-empty string")
    return {"fingerprint": fingerprint, "seq": seq, "kind": kind, "summary": summary}


def notification_no(fingerprint: str, round_no: int, kind: str) -> str:
    # Stable and human-readable: retries reuse the exact same number, and the
    # unique index on (fingerprint, round, kind) guarantees global uniqueness.
    return f"{fingerprint}#r{round_no}:{kind}"


# --------------------------------------------------------------------------- #
# Event ingestion
# --------------------------------------------------------------------------- #
def ingest_event(conn: sqlite3.Connection, payload: dict, now: Optional[float] = None) -> dict:
    """Apply one trigger/recovery event.

    Returns a result dictionary. Raises Reject for stale/conflicting events.
    Same (fingerprint, seq, body) replays the original result; same seq with a
    different body is rejected; an older seq can never rewrite current state.
    """
    event = validate_event(payload)
    now = time.time() if now is None else now
    fp, seq, kind, summary = event["fingerprint"], event["seq"], event["kind"], event["summary"]

    with transaction(conn):
        existing = conn.execute(
            "SELECT kind, summary FROM events WHERE fingerprint=? AND seq=?", (fp, seq)
        ).fetchone()
        if existing is not None:
            if existing["kind"] != kind or existing["summary"] != summary:
                raise Reject(
                    "conflicting_event",
                    f"event {fp} seq={seq} was already recorded with a different body",
                )
            # Identical retry: the original application stands, no state change.
            return {"result": "duplicate_replayed", "event": event, "alert": _get_alert(conn, fp)}

        alert_row = conn.execute(
            "SELECT * FROM alerts WHERE fingerprint=?", (fp,)
        ).fetchone()

        if alert_row is None:
            if kind == "recovery":
                raise Reject("stale_event", "recovery event has no active alert")
            round_no = 1
            conn.execute(
                "INSERT INTO alerts(fingerprint, current_seq, status, summary, round, "
                "last_event_at, updated_at) VALUES (?,?, 'firing', ?, ?, ?, ?)",
                (fp, seq, summary, round_no, now, now),
            )
        else:
            if seq <= alert_row["current_seq"]:
                raise Reject(
                    "stale_event",
                    f"seq={seq} is not newer than current seq={alert_row['current_seq']}",
                )
            if kind == "firing":
                if alert_row["status"] == "recovered":
                    # Re-trigger after recovery starts a brand-new round.
                    round_no = alert_row["round"] + 1
                    conn.execute(
                        "UPDATE alerts SET status='firing', round=?, summary=?, "
                        "current_seq=?, last_event_at=?, updated_at=? WHERE fingerprint=?",
                        (round_no, summary, seq, now, now, fp),
                    )
                else:
                    # Newer trigger while still firing: same round, text refresh only.
                    round_no = alert_row["round"]
                    conn.execute(
                        "UPDATE alerts SET summary=?, current_seq=?, last_event_at=?, "
                        "updated_at=? WHERE fingerprint=?",
                        (summary, seq, now, now, fp),
                    )
            else:  # recovery
                round_no = alert_row["round"]
                conn.execute(
                    "UPDATE alerts SET status='recovered', summary=?, current_seq=?, "
                    "last_event_at=?, updated_at=? WHERE fingerprint=?",
                    (summary, seq, now, now, fp),
                )

        conn.execute(
            "INSERT INTO events(fingerprint, seq, kind, summary, received_at) "
            "VALUES (?,?,?,?,?)",
            (fp, seq, kind, summary, now),
        )

        notifications = _apply_notification_policy(conn, fp, round_no, kind, summary, now)
        if kind == "recovery":
            # Recovery stops the pending escalation clock. Cancellation never
            # touches an already in-flight escalation and never blocks the
            # recovery notification (the outbox keeps per-fingerprint order).
            _cancel_scheduled_escalation(conn, fp, round_no, "cancelled_recovery", now)
        alert = _get_alert(conn, fp)

    return {
        "result": "accepted",
        "event": event,
        "alert": alert,
        "notifications_enqueued": notifications,
    }


def _silence_active(conn: sqlite3.Connection, now: float) -> bool:
    row = conn.execute("SELECT until_ts FROM silences WHERE id=1").fetchone()
    return row is not None and row["until_ts"] > now


def _enqueue_notification(
    conn: sqlite3.Connection, fp: str, round_no: int, kind: str, summary: str, now: float
) -> bool:
    """Insert an outbox row. Returns False if an identical one already exists."""
    no = notification_no(fp, round_no, kind)
    cur = conn.execute(
        "INSERT OR IGNORE INTO notifications(notification_no, fingerprint, round, kind, "
        "summary, status, next_retry_at, enqueued_at) VALUES (?,?,?,?,?, 'pending', ?, ?)",
        (no, fp, round_no, kind, summary, now, now),
    )
    return cur.rowcount > 0


def _apply_notification_policy(
    conn: sqlite3.Connection, fp: str, round_no: int, kind: str, summary: str, now: float
) -> list[dict]:
    """Decide which notifications a newly applied event produces."""
    enqueued: list[dict] = []
    silenced = _silence_active(conn, now)

    if kind == "firing":
        # During a silence a new trigger only updates the alert; it is parked in
        # the outbox later when the silence expires (see sweep_silences).
        if not silenced:
            if _enqueue_notification(conn, fp, round_no, "firing", summary, now):
                enqueued.append(
                    {"notification_no": notification_no(fp, round_no, "firing"),
                     "kind": "firing"}
                )
    else:  # recovery
        # If the fault was ever announced (a firing notification exists for this
        # round, even if delivery is still pending), its recovery MUST be sent —
        # silence does not suppress it. The outbox worker preserves order.
        firing_row = conn.execute(
            "SELECT 1 FROM notifications WHERE fingerprint=? AND round=? AND kind='firing'",
            (fp, round_no),
        ).fetchone()
        if firing_row is not None:
            if _enqueue_notification(conn, fp, round_no, "recovery", summary, now):
                enqueued.append(
                    {"notification_no": notification_no(fp, round_no, "recovery"),
                     "kind": "recovery"}
                )
    return enqueued


def _get_alert(conn: sqlite3.Connection, fp: str) -> Optional[dict]:
    row = conn.execute("SELECT * FROM alerts WHERE fingerprint=?", (fp,)).fetchone()
    return dict(row) if row else None


# --------------------------------------------------------------------------- #
# Acknowledgement settings (confirmation deadline for subsequent alerts)
# --------------------------------------------------------------------------- #
def get_settings(conn: sqlite3.Connection) -> dict:
    row = conn.execute("SELECT * FROM settings WHERE id=1").fetchone()
    if row is None:
        return {"ack_timeout_seconds": DEFAULT_ACK_TIMEOUT_SECONDS}
    return {"ack_timeout_seconds": row["ack_timeout_seconds"]}


def update_settings(
    conn: sqlite3.Connection, ack_timeout_seconds: float, now: Optional[float] = None
) -> dict:
    """Set the confirmation time limit applied to subsequent alerts.

    Existing (already fixed) deadlines are never retroactively changed.
    A value <= 0 disables overdue escalation for future rounds.
    """
    now = time.time() if now is None else now
    with transaction(conn):
        conn.execute(
            "INSERT INTO settings(id, ack_timeout_seconds, updated_at) VALUES (1, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET ack_timeout_seconds=excluded.ack_timeout_seconds, "
            "updated_at=excluded.updated_at",
            (float(ack_timeout_seconds), now),
        )
    return get_settings(conn)


# --------------------------------------------------------------------------- #
# Acknowledgement and backup-on-call escalation
# --------------------------------------------------------------------------- #
def _acknowledged(conn: sqlite3.Connection, fp: str, round_no: int) -> bool:
    return conn.execute(
        "SELECT 1 FROM acknowledgments WHERE fingerprint=? AND round=?",
        (fp, round_no),
    ).fetchone() is not None


def acknowledge(
    conn: sqlite3.Connection,
    fingerprint: str,
    round_no: Optional[int] = None,
    now: Optional[float] = None,
) -> dict:
    """Mark one (fingerprint, round) as handled by the on-call engineer.

    Acknowledging a round cancels only a *scheduled* (not yet delivered)
    escalation of that round. Once delivery has begun the record is immutable:
    a late acknowledgement is still stored but can never erase the escalation.
    Acks are round-scoped, so an old round's ack never affects a new round.
    When no round is given the alert's current round is used.
    """
    now = time.time() if now is None else now
    if not isinstance(fingerprint, str) or not fingerprint.strip():
        raise Reject("invalid_payload", "fingerprint must be a non-empty string")
    if round_no is not None and (
        isinstance(round_no, bool) or not isinstance(round_no, int) or round_no < 1
    ):
        raise Reject("invalid_payload", "round must be a positive integer")

    with transaction(conn):
        alert = conn.execute(
            "SELECT * FROM alerts WHERE fingerprint=?", (fingerprint,)
        ).fetchone()
        if alert is None:
            raise Reject("unknown_alert", f"no alert for fingerprint {fingerprint!r}")
        if round_no is None:
            round_no = alert["round"]
        if round_no > alert["round"]:
            raise Reject(
                "unknown_round",
                f"round {round_no} does not exist yet (current round {alert['round']})",
            )

        cur = conn.execute(
            "INSERT OR IGNORE INTO acknowledgments(fingerprint, round, acknowledged_at) "
            "VALUES (?,?,?)",
            (fingerprint, round_no, now),
        )
        already = cur.rowcount == 0
        cancelled = _cancel_scheduled_escalation(
            conn, fingerprint, round_no, "cancelled_ack", now
        )
        esc = conn.execute(
            "SELECT * FROM escalations WHERE fingerprint=? AND round=?",
            (fingerprint, round_no),
        ).fetchone()
        result = {
            "result": "already_acknowledged" if already else "acknowledged",
            "fingerprint": fingerprint,
            "round": round_no,
            "escalation": dict(esc) if esc is not None else None,
            "cancelled": cancelled,
        }
    return result


def _cancel_scheduled_escalation(
    conn: sqlite3.Connection, fp: str, round_no: int, reason_status: str, now: float
) -> bool:
    """Cancel an escalation that has not started delivery. Returns True on cancel."""
    cur = conn.execute(
        "UPDATE escalations SET status=?, updated_at=? "
        "WHERE fingerprint=? AND round=? AND status='scheduled'",
        (reason_status, now, fp, round_no),
    )
    return cur.rowcount > 0


def _arm_escalation_on_delivery(
    conn: sqlite3.Connection, fp: str, round_no: int, now: float
) -> None:
    """Fix the round's escalation deadline when its firing notification lands.

    The clock starts only after the outbox confirms delivery AND the alert is
    still firing in the same round. Silenced/never-announced faults never reach
    this point, so they are never timed. Recovered/acked rounds get no deadline.
    Runs inside the delivery transaction.
    """
    alert = conn.execute(
        "SELECT status, round FROM alerts WHERE fingerprint=?", (fp,)
    ).fetchone()
    if alert is None or alert["status"] != "firing" or alert["round"] != round_no:
        return
    if _acknowledged(conn, fp, round_no):
        return
    timeout = get_settings(conn)["ack_timeout_seconds"]
    if timeout <= 0:
        return
    # INSERT OR IGNORE: a row already exists if the round was previously armed
    # (e.g. a duplicated delivery path); scheduled/cancelled rows stay as-is.
    conn.execute(
        "INSERT OR IGNORE INTO escalations(fingerprint, round, status, deadline_ts, "
        "notification_no, created_at, updated_at) VALUES (?,?,'scheduled', ?, NULL, ?, ?)",
        (fp, round_no, now + timeout, now, now),
    )


def _reflect_escalation_delivery(
    conn: sqlite3.Connection, fp: str, round_no: int, now: float
) -> None:
    """Mark an in-flight escalation delivered once its outbox row is delivered."""
    conn.execute(
        "UPDATE escalations SET status='delivered', updated_at=? "
        "WHERE fingerprint=? AND round=? AND status='in_flight'",
        (now, fp, round_no),
    )


def sweep_escalations(
    conn: sqlite3.Connection, now: Optional[float] = None
) -> list[dict]:
    """Due escalation sweep, run on every worker tick.

    A scheduled escalation whose deadline passed while the alert is still
    firing and unacknowledged is converted into an outbox notification
    (kind='escalation'); from that moment it is in_flight and immutable —
    neither a late ack nor a recovery can cancel or rewrite it. If the alert
    has since recovered or been acknowledged, the schedule is cancelled.
    """
    now = time.time() if now is None else now
    fired: list[dict] = []
    while True:
        with transaction(conn):
            row = conn.execute(
                "SELECT * FROM escalations WHERE status='scheduled' AND deadline_ts<=? "
                "ORDER BY id",
                (now,),
            ).fetchone()
            if row is None:
                break
            fp, round_no = row["fingerprint"], row["round"]
            alert = conn.execute(
                "SELECT status, round FROM alerts WHERE fingerprint=?", (fp,)
            ).fetchone()
            # State changed before delivery began: stop the pending clock.
            if alert is None or alert["status"] != "firing" or alert["round"] != round_no:
                conn.execute(
                    "UPDATE escalations SET status='cancelled_recovery', updated_at=? "
                    "WHERE id=?",
                    (now, row["id"]),
                )
                continue
            if _acknowledged(conn, fp, round_no):
                conn.execute(
                    "UPDATE escalations SET status='cancelled_ack', updated_at=? WHERE id=?",
                    (now, row["id"]),
                )
                continue

            no = notification_no(fp, round_no, ESCALATION_KIND)
            summary = (
                f"【备班升级】故障 {fp} 第 {round_no} 轮触发后超过确认时限仍未确认，"
                f"升级通知备班工程师处理（原通知号 {notification_no(fp, round_no, 'firing')}）"
            )
            # Enqueue through the normal outbox: same ordering, retry and
            # persistence guarantees as firing/recovery notifications.
            conn.execute(
                "INSERT OR IGNORE INTO notifications(notification_no, fingerprint, round, "
                "kind, summary, status, next_retry_at, enqueued_at) "
                "VALUES (?,?,?,?,?, 'pending', ?, ?)",
                (no, fp, round_no, ESCALATION_KIND, summary, now, now),
            )
            conn.execute(
                "UPDATE escalations SET status='in_flight', notification_no=?, "
                "updated_at=? WHERE id=?",
                (no, now, row["id"]),
            )
            fired.append({"fingerprint": fp, "round": round_no, "notification_no": no})
    return fired


def list_escalations(conn: sqlite3.Connection, limit: int = 200) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM escalations ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    return [dict(r) for r in rows]


# --------------------------------------------------------------------------- #
# Silence management
# --------------------------------------------------------------------------- #
def set_silence(
    conn: sqlite3.Connection, until_ts: float, reason: str, now: Optional[float] = None
) -> dict:
    now = time.time() if now is None else now
    with transaction(conn):
        conn.execute(
            "INSERT INTO silences(id, until_ts, reason, updated_at) VALUES (1, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET until_ts=excluded.until_ts, "
            "reason=excluded.reason, updated_at=excluded.updated_at",
            (until_ts, reason, now),
        )
    return get_silence(conn, now)


def clear_silence(conn: sqlite3.Connection, now: Optional[float] = None) -> dict:
    now = time.time() if now is None else now
    with transaction(conn):
        conn.execute("DELETE FROM silences WHERE id=1")
    return {"active": False, "until_ts": None, "reason": None, "now": now}


def get_silence(conn: sqlite3.Connection, now: Optional[float] = None) -> dict:
    now = time.time() if now is None else now
    row = conn.execute("SELECT * FROM silences WHERE id=1").fetchone()
    if row is None or row["until_ts"] <= now:
        return {"active": False, "until_ts": None, "reason": None, "now": now}
    return {
        "active": True,
        "until_ts": row["until_ts"],
        "reason": row["reason"],
        "now": now,
        "remaining_seconds": round(row["until_ts"] - now, 3),
    }


def sweep_silences(conn: sqlite3.Connection, now: Optional[float] = None) -> list[dict]:
    """Expire silences: re-issue parked firing notifications.

    When the silence window ends, every alert that is *still firing* and whose
    current round was never announced gets its firing notification enqueued.
    Alerts that already recovered stay silent for that round.
    """
    now = time.time() if now is None else now
    released: list[dict] = []
    with transaction(conn):
        if _silence_active(conn, now):
            return released
        rows = conn.execute(
            "SELECT a.fingerprint, a.round, a.summary FROM alerts a "
            "WHERE a.status='firing'"
        ).fetchall()
        for row in rows:
            exists = conn.execute(
                "SELECT 1 FROM notifications WHERE fingerprint=? AND round=? AND kind='firing'",
                (row["fingerprint"], row["round"]),
            ).fetchone()
            if exists is None:
                if _enqueue_notification(
                    conn, row["fingerprint"], row["round"], "firing", row["summary"], now
                ):
                    released.append(
                        {"fingerprint": row["fingerprint"], "round": row["round"]}
                    )
    return released


# --------------------------------------------------------------------------- #
# Reads
# --------------------------------------------------------------------------- #
def list_alerts(conn: sqlite3.Connection) -> list[dict]:
    rows = conn.execute(
        """
        SELECT a.*,
               fn.status AS firing_notify_status,
               fn.notification_no AS firing_notification_no,
               rn.status AS recovery_notify_status,
               rn.notification_no AS recovery_notification_no,
               en.notification_no AS escalation_notification_no,
               en.status AS escalation_notify_status,
               es.status AS escalation_status,
               es.deadline_ts AS escalation_deadline_ts,
               ack.acknowledged_at
        FROM alerts a
        LEFT JOIN notifications fn
            ON fn.fingerprint=a.fingerprint AND fn.round=a.round AND fn.kind='firing'
        LEFT JOIN notifications rn
            ON rn.fingerprint=a.fingerprint AND rn.round=a.round AND rn.kind='recovery'
        LEFT JOIN notifications en
            ON en.fingerprint=a.fingerprint AND en.round=a.round AND en.kind='escalation'
        LEFT JOIN escalations es
            ON es.fingerprint=a.fingerprint AND es.round=a.round
        LEFT JOIN acknowledgments ack
            ON ack.fingerprint=a.fingerprint AND ack.round=a.round
        ORDER BY a.updated_at DESC
        """
    ).fetchall()
    return [dict(r) for r in rows]


def list_notifications(conn: sqlite3.Connection, limit: int = 200) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM notifications ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    return [dict(r) for r in rows]


def list_events(conn: sqlite3.Connection, fingerprint: str, limit: int = 100) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM events WHERE fingerprint=? ORDER BY seq DESC LIMIT ?",
        (fingerprint, limit),
    ).fetchall()
    return [dict(r) for r in rows]


# --------------------------------------------------------------------------- #
# Outbox delivery worker
# --------------------------------------------------------------------------- #
SendFunc = Callable[[dict], tuple[bool, Optional[str]]]


def _backoff_seconds(attempts: int) -> float:
    return min(float(attempts), 30.0)


def dispatch_pending(
    conn: sqlite3.Connection, send: SendFunc, now: Optional[float] = None
) -> list[dict]:
    """Deliver due outbox rows, preserving per-fingerprint ordering.

    A notification is only sent when every earlier notification of the same
    fingerprint has already been delivered. Lost receipts keep the row in
    'in_transit' and the same notification number is retried later. HTTP calls
    happen *outside* write transactions so ingestion never blocks on the wire.
    """
    now = time.time() if now is None else now
    results: list[dict] = []

    while True:
        with transaction(conn):
            row = conn.execute(
                "SELECT * FROM notifications WHERE status IN ('pending','in_transit') "
                "AND next_retry_at<=? ORDER BY id",
                (now,),
            ).fetchone()
            if row is None:
                break
            blocker = conn.execute(
                "SELECT 1 FROM notifications WHERE fingerprint=? AND id<? AND "
                "status!='delivered' LIMIT 1",
                (row["fingerprint"], row["id"]),
            ).fetchone()
            if blocker is not None:
                # Head-of-line for this fingerprint: park it briefly; rows of
                # other fingerprints are picked up on the next worker tick.
                conn.execute(
                    "UPDATE notifications SET next_retry_at=? WHERE id=?",
                    (now + 0.2, row["id"]),
                )
                break
            conn.execute(
                "UPDATE notifications SET status='in_transit', attempts=attempts+1, "
                "last_error=NULL WHERE id=?",
                (row["id"],),
            )
            payload = {
                "notification_no": row["notification_no"],
                "fingerprint": row["fingerprint"],
                "round": row["round"],
                "kind": row["kind"],
                "summary": row["summary"],
            }

        # Network I/O happens outside any write transaction so event ingestion
        # never blocks waiting on the notification endpoint.
        ok, error = send(payload)

        with transaction(conn):
            if ok:
                conn.execute(
                    "UPDATE notifications SET status='delivered', delivered_at=?, "
                    "last_error=NULL WHERE id=?",
                    (now, row["id"]),
                )
                if row["kind"] == "firing":
                    # Delivery confirmed: only now does the confirmation clock
                    # start, and only while this round is still firing.
                    _arm_escalation_on_delivery(conn, row["fingerprint"], row["round"], now)
                elif row["kind"] == ESCALATION_KIND:
                    _reflect_escalation_delivery(conn, row["fingerprint"], row["round"], now)
                results.append({"notification_no": row["notification_no"], "delivered": True})
            else:
                retry_at = now + _backoff_seconds(row["attempts"] + 1)
                conn.execute(
                    "UPDATE notifications SET next_retry_at=?, last_error=? WHERE id=?",
                    (retry_at, error, row["id"]),
                )
                results.append(
                    {
                        "notification_no": row["notification_no"],
                        "delivered": False,
                        "error": error,
                        "next_retry_at": retry_at,
                    }
                )
    return results

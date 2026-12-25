"""SQLite WAL state store, dual state machine, symmetric recipient serialization, and OS lock."""
from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import tempfile
import time
from typing import Any, Iterator
import uuid

from config import (
    DEFAULT_CALLBACK_TIMEOUT_SEC,
    DEFAULT_QUEUE_TIMEOUT_SEC,
    DEFAULT_REPLY_MAX_CHARS,
    DEFAULT_TIMEOUT_SEC,
    HEARTBEAT_STALE_SEC,
    get_callback_timeout_sec,
    get_db_path,
    get_lock_path,
    get_max_hops,
    get_queue_timeout_sec,
    get_rate_limit_max_sends,
    get_rate_limit_window_sec,
    get_replies_dir,
)


TERMINAL_STATUSES = frozenset(
    {"delivered", "completed", "ambiguous", "no_reply", "timed_out", "failed", "delivery_unknown", "cancelled"}
)
RETRYABLE_CALLBACK_PRIMARY_STATUSES = frozenset({"completed", "ambiguous", "no_reply", "timed_out"})


def validate_delivery_mode(
    delivery_mode: str, *, auto_reply: bool, as_user: bool, model: str,
    require_completion_marker: bool, replace_waiting_message_id: str,
) -> None:
    if delivery_mode not in ("task", "notify"):
        raise ValueError("delivery_mode must be 'task' or 'notify'")
    if delivery_mode == "notify":
        if auto_reply:
            raise ValueError("delivery_mode=notify requires auto_reply=false")
        if as_user:
            raise ValueError("delivery_mode=notify requires as_user=false")
        if model:
            raise ValueError("delivery_mode=notify does not support model")
        if require_completion_marker:
            raise ValueError("delivery_mode=notify requires require_completion_marker=false")
        if replace_waiting_message_id:
            raise ValueError("delivery_mode=notify does not support replace_waiting_message_id")


def now_ms() -> int:
    return int(time.time() * 1000)


def format_outbound_marker(relay_id: str) -> str:
    return f"[agy-chat-control req={relay_id}]"


def format_callback_marker(relay_id: str) -> str:
    return f"[agy-chat-control cb={relay_id}]"


def format_completion_marker(relay_id: str) -> str:
    return f"[agy-chat-control done={relay_id}]"


def build_outbound_wire_text(
    relay_id: str, raw_message: str, *, require_completion_marker: bool = False
) -> tuple[str, str, str]:
    """Return (outbound_marker, completion_marker, outbound_wire_text)."""
    marker = format_outbound_marker(relay_id)
    if not require_completion_marker:
        return marker, "", f"{marker}\n{raw_message}"
    done_marker = format_completion_marker(relay_id)
    wire = (
        f"{marker}\n{raw_message}\n\n"
        f"[agy-chat-control completion contract]: When the entire task (including any background commands, "
        f"subagents, or external dispatches) is truly finished, place `{done_marker}` alone on the final line "
        f"of your closing reply. Do not output this marker in intermediate progress updates."
    )
    return marker, done_marker, wire


class InstanceLock:
    """OS-backed non-blocking single-instance file lock."""

    def __init__(self, lock_path: Path | None = None) -> None:
        self.lock_path = lock_path or get_lock_path()
        self._fd: int | None = None

    def acquire(self) -> bool:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR)
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            return False
        self._fd = fd
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        except OSError:
            pass
        return True

    def release(self) -> None:
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass

    def __enter__(self) -> "InstanceLock":
        if not self.acquire():
            raise RuntimeError(f"Another agy-chat-control sidecar instance holds lock: {self.lock_path}")
        return self

    def __exit__(self, *_: Any) -> None:
        self.release()


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS relays (
    id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL DEFAULT '',
    chain_id TEXT NOT NULL,
    parent_message_id TEXT NOT NULL DEFAULT '',
    hop_count INTEGER NOT NULL DEFAULT 1,

    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    from_project_id TEXT NOT NULL DEFAULT '',
    to_project_id TEXT NOT NULL DEFAULT '',
    cross_project INTEGER NOT NULL DEFAULT 0,

    delivery_mode TEXT NOT NULL DEFAULT 'task',
    as_user INTEGER NOT NULL DEFAULT 1,
    model TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    auto_reply INTEGER NOT NULL DEFAULT 1,
    timeout_sec INTEGER NOT NULL DEFAULT 600,
    callback_timeout_sec INTEGER NOT NULL DEFAULT 1800,
    callback_retry_timeout_sec INTEGER,
    queue_timeout_sec INTEGER NOT NULL DEFAULT 1800,
    if_target_busy TEXT NOT NULL DEFAULT 'queue',
    replace_waiting_message_id TEXT NOT NULL DEFAULT '',
    require_completion_marker INTEGER NOT NULL DEFAULT 0,
    completion_marker TEXT NOT NULL DEFAULT '',
    idle_grace_sec INTEGER,
    reply_max_chars INTEGER NOT NULL DEFAULT 4000,

    raw_message TEXT NOT NULL,
    outbound_marker TEXT NOT NULL,
    outbound_wire_text TEXT NOT NULL,
    callback_marker TEXT NOT NULL DEFAULT '',
    callback_wire_text TEXT NOT NULL DEFAULT '',

    baseline_step_index INTEGER NOT NULL DEFAULT -1,
    baseline_transcript_lines INTEGER NOT NULL DEFAULT 0,
    input_step_index INTEGER,
    reply_step_index INTEGER,
    reply_complete INTEGER NOT NULL DEFAULT 0,
    host_truncated INTEGER NOT NULL DEFAULT 0,
    inline_truncated INTEGER NOT NULL DEFAULT 0,
    reply_file TEXT NOT NULL DEFAULT '',
    reply_preview TEXT NOT NULL DEFAULT '',
    reply_model TEXT NOT NULL DEFAULT '',

    status TEXT NOT NULL,
    callback_status TEXT NOT NULL DEFAULT 'none',
    saw_running INTEGER NOT NULL DEFAULT 0,
    target_occupied INTEGER NOT NULL DEFAULT 0,
    callback_occupied INTEGER NOT NULL DEFAULT 0,
    callback_baseline_step INTEGER NOT NULL DEFAULT -1,
    callback_saw_running INTEGER NOT NULL DEFAULT 0,

    send_attempted_ms INTEGER NOT NULL DEFAULT 0,
    accepted_ms INTEGER NOT NULL DEFAULT 0,
    completed_ms INTEGER NOT NULL DEFAULT 0,
    callback_pending_since_ms INTEGER NOT NULL DEFAULT 0,
    callback_attempted_ms INTEGER NOT NULL DEFAULT 0,
    callback_accepted_ms INTEGER NOT NULL DEFAULT 0,

    error TEXT NOT NULL DEFAULT '',
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_relays_from_request
    ON relays(from_id, request_id)
    WHERE request_id != '';

CREATE INDEX IF NOT EXISTS idx_relays_status ON relays(status, created_ms);
CREATE INDEX IF NOT EXISTS idx_relays_callback ON relays(callback_status, updated_ms);
CREATE INDEX IF NOT EXISTS idx_relays_to_occ ON relays(to_id, target_occupied, status);
CREATE INDEX IF NOT EXISTS idx_relays_from_rate ON relays(from_id, to_id, created_ms);

CREATE TABLE IF NOT EXISTS daemon_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    pid INTEGER NOT NULL,
    started_ms INTEGER NOT NULL,
    heartbeat_ms INTEGER NOT NULL,
    agentapi_exe TEXT NOT NULL DEFAULT ''
);
"""

_MIGRATIONS = (
    ("delivery_mode", "ALTER TABLE relays ADD COLUMN delivery_mode TEXT NOT NULL DEFAULT 'task'"),
    ("callback_occupied", "ALTER TABLE relays ADD COLUMN callback_occupied INTEGER NOT NULL DEFAULT 0"),
    ("callback_baseline_step", "ALTER TABLE relays ADD COLUMN callback_baseline_step INTEGER NOT NULL DEFAULT -1"),
    ("callback_saw_running", "ALTER TABLE relays ADD COLUMN callback_saw_running INTEGER NOT NULL DEFAULT 0"),
    ("queue_timeout_sec", "ALTER TABLE relays ADD COLUMN queue_timeout_sec INTEGER NOT NULL DEFAULT 1800"),
    ("if_target_busy", "ALTER TABLE relays ADD COLUMN if_target_busy TEXT NOT NULL DEFAULT 'queue'"),
    ("replace_waiting_message_id", "ALTER TABLE relays ADD COLUMN replace_waiting_message_id TEXT NOT NULL DEFAULT ''"),
    ("require_completion_marker", "ALTER TABLE relays ADD COLUMN require_completion_marker INTEGER NOT NULL DEFAULT 0"),
    ("completion_marker", "ALTER TABLE relays ADD COLUMN completion_marker TEXT NOT NULL DEFAULT ''"),
    ("idle_grace_sec", "ALTER TABLE relays ADD COLUMN idle_grace_sec INTEGER"),
    ("callback_pending_since_ms", "ALTER TABLE relays ADD COLUMN callback_pending_since_ms INTEGER NOT NULL DEFAULT 0"),
    ("callback_retry_timeout_sec", "ALTER TABLE relays ADD COLUMN callback_retry_timeout_sec INTEGER"),
)


class RelayStore:
    """Short-transaction SQLite WAL store for agy-chat-control."""

    def __init__(self, db_path: Path | None = None, replies_dir: Path | None = None) -> None:
        self.db_path = db_path or get_db_path()
        self.replies_dir = replies_dir or get_replies_dir(self.db_path.parent)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=5.0, isolation_level=None)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA busy_timeout = 5000")
        con.execute("PRAGMA synchronous = NORMAL")
        return con

    @contextmanager
    def _tx(self, write: bool = False) -> Iterator[sqlite3.Connection]:
        con = self._connect()
        try:
            if write:
                con.execute("BEGIN IMMEDIATE")
            yield con
            if write:
                con.execute("COMMIT")
        except BaseException:
            if write:
                try:
                    con.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
        finally:
            con.close()

    def _init_db(self) -> None:
        statements = [stmt.strip() for stmt in SCHEMA_SQL.split(";") if stmt.strip()]
        last_err: sqlite3.OperationalError | None = None
        for attempt in range(5):
            con = self._connect()
            try:
                mode = con.execute("PRAGMA journal_mode").fetchone()
                if not mode or str(mode[0]).lower() != "wal":
                    con.execute("PRAGMA journal_mode = WAL")
                con.execute("BEGIN IMMEDIATE")
                try:
                    for stmt in statements:
                        con.execute(stmt)
                    cols = {r[1] for r in con.execute("PRAGMA table_info(relays)").fetchall()}
                    for col_name, alter_sql in _MIGRATIONS:
                        if col_name not in cols:
                            con.execute(alter_sql)
                    con.execute(
                        "CREATE INDEX IF NOT EXISTS idx_relays_from_occ ON relays(from_id, callback_occupied, callback_status)"
                    )
                    con.execute("COMMIT")
                except BaseException:
                    try:
                        con.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
                return
            except sqlite3.OperationalError as exc:
                last_err = exc
                if "locked" not in str(exc).lower() or attempt == 4:
                    raise
                time.sleep(0.15 * (attempt + 1))
            finally:
                con.close()
        if last_err is not None:
            raise last_err

    def update_heartbeat(self, pid: int, agentapi_exe: str, ts_ms: int | None = None) -> None:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            existing = con.execute(
                "SELECT started_ms FROM daemon_state WHERE singleton = 1 AND pid = ?", (pid,)
            ).fetchone()
            started = int(existing["started_ms"]) if existing else now
            con.execute(
                """INSERT INTO daemon_state(singleton, pid, started_ms, heartbeat_ms, agentapi_exe)
                   VALUES (1, ?, ?, ?, ?)
                   ON CONFLICT(singleton) DO UPDATE SET
                     pid = excluded.pid,
                     started_ms = excluded.started_ms,
                     heartbeat_ms = excluded.heartbeat_ms,
                     agentapi_exe = excluded.agentapi_exe""",
                (pid, started, now, agentapi_exe),
            )

    def get_daemon_health(
        self, stale_sec: float = HEARTBEAT_STALE_SEC, ts_ms: int | None = None
    ) -> dict[str, Any]:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=False) as con:
            row = con.execute("SELECT * FROM daemon_state WHERE singleton = 1").fetchone()
        if row is None:
            return {
                "alive": False,
                "pid": None,
                "heartbeat_age_sec": None,
                "agentapi_exe": "",
            }
        age_sec = max(0.0, (now - int(row["heartbeat_ms"])) / 1000.0)
        return {
            "alive": age_sec <= stale_sec,
            "pid": int(row["pid"]),
            "heartbeat_age_sec": round(age_sec, 2),
            "agentapi_exe": str(row["agentapi_exe"] or ""),
        }

    @staticmethod
    def _is_recipient_occupied(con: sqlite3.Connection, recipient_id: str) -> bool:
        """Symmetric unified occupancy across outbound targets AND callback recipients."""
        row = con.execute(
            """SELECT 1 FROM relays
               WHERE (to_id = ? AND (target_occupied = 1 OR status IN ('sending', 'waiting_reply')))
                  OR (from_id = ? AND (callback_occupied = 1 OR callback_status = 'sending'))
               LIMIT 1""",
            (recipient_id, recipient_id),
        ).fetchone()
        return row is not None

    @staticmethod
    def _has_queued_for_target(con: sqlite3.Connection, target_id: str) -> bool:
        row = con.execute(
            "SELECT 1 FROM relays WHERE to_id = ? AND status = 'queued' LIMIT 1",
            (target_id,),
        ).fetchone()
        return row is not None

    def is_recipient_occupied(self, recipient_id: str) -> bool:
        with self._tx(write=False) as con:
            return self._is_recipient_occupied(con, recipient_id)

    def get_occupied_recipients(self, recipient_ids: list[str]) -> set[str]:
        if not recipient_ids:
            return set()
        placeholders = ",".join("?" for _ in recipient_ids)
        sql = f"""SELECT to_id FROM relays WHERE to_id IN ({placeholders})
                    AND (target_occupied = 1 OR status IN ('sending', 'waiting_reply'))
                  UNION ALL
                  SELECT from_id FROM relays WHERE from_id IN ({placeholders})
                    AND (callback_occupied = 1 OR callback_status = 'sending')"""
        with self._tx(write=False) as con:
            return {row[0] for row in con.execute(sql, recipient_ids + recipient_ids)}

    def get_known_callback_ids_for_owner(self, owner_id: str) -> set[str]:
        """Return relay IDs owned by owner_id that have or had callback notifications."""
        with self._tx(write=False) as con:
            rows = con.execute(
                "SELECT id FROM relays WHERE from_id = ? AND callback_status != 'none'",
                (owner_id,),
            ).fetchall()
            return {str(r["id"]) for r in rows}

    def get_latest_relays_for_targets(
        self, from_id: str, target_ids: list[str]
    ) -> dict[str, dict[str, Any]]:
        """Single batched lookup of latest relay owned by from_id for each target_id."""
        unique_ids = [tid.strip() for tid in dict.fromkeys(target_ids) if tid and tid.strip()]
        if not unique_ids:
            return {}
        placeholders = ",".join("?" for _ in unique_ids)
        sql = f"""SELECT * FROM relays
                  WHERE from_id = ? AND to_id IN ({placeholders})
                  ORDER BY created_ms DESC, rowid DESC"""
        latest: dict[str, dict[str, Any]] = {}
        with self._tx(write=False) as con:
            for row in con.execute(sql, [from_id, *unique_ids]):
                tid = str(row["to_id"])
                if tid not in latest:
                    latest[tid] = dict(row)
        return latest

    def has_request_id(self, from_id: str, request_id: str) -> bool:
        """Only used to skip replacement preflight. Enqueue checks semantics under the write lock."""
        with self._tx() as con:
            return con.execute(
                "SELECT 1 FROM relays WHERE from_id = ? AND request_id = ?",
                (from_id, request_id),
            ).fetchone() is not None

    @staticmethod
    def _has_queued_ahead(
        con: sqlite3.Connection, to_id: str, relay_id: str, created_ms: int, rowid: int
    ) -> bool:
        row = con.execute(
            """SELECT 1 FROM relays
               WHERE to_id = ? AND id != ? AND status = 'queued'
                 AND (created_ms < ? OR (created_ms = ? AND rowid < ?))
               LIMIT 1""",
            (to_id, relay_id, created_ms, created_ms, rowid),
        ).fetchone()
        return row is not None

    @staticmethod
    def _get_caller_blocking_relays(
        con: sqlite3.Connection,
        from_id: str,
        to_id: str,
        *,
        current_row: sqlite3.Row | dict[str, Any] | None = None,
        current_rowid: int | None = None,
        now: int,
    ) -> list[dict[str, Any]]:
        """Return caller-owned relays actually blocking this request (respecting queue order)."""
        if current_row is None:
            rows = con.execute(
                """SELECT id, status, delivery_mode, require_completion_marker, target_occupied, accepted_ms, created_ms
                   FROM relays WHERE from_id = ? AND to_id = ?
                     AND (target_occupied = 1 OR status IN ('queued', 'sending', 'waiting_reply'))
                   ORDER BY created_ms ASC, rowid ASC""",
                (from_id, to_id),
            )
        else:
            if str(current_row["status"]) != "queued":
                return []
            cur_id = str(current_row["id"])
            cur_created = int(current_row["created_ms"])
            cur_rowid = (
                int(current_rowid)
                if current_rowid is not None
                else int(con.execute("SELECT rowid FROM relays WHERE id = ?", (cur_id,)).fetchone()[0])
            )
            rows = con.execute(
                """SELECT id, status, delivery_mode, require_completion_marker, target_occupied, accepted_ms, created_ms
                   FROM relays WHERE from_id = ? AND to_id = ? AND id != ?
                     AND (
                         target_occupied = 1
                         OR status IN ('sending', 'waiting_reply')
                         OR (status = 'queued' AND (created_ms < ? OR (created_ms = ? AND rowid < ?)))
                     )
                   ORDER BY created_ms ASC, rowid ASC""",
                (from_id, to_id, cur_id, cur_created, cur_created, cur_rowid),
            )
        return [
            {
                "message_id": row["id"],
                "status": row["status"],
                "delivery_mode": row["delivery_mode"],
                "require_completion_marker": bool(row["require_completion_marker"]),
                "target_occupied": bool(row["target_occupied"]),
                "blocking_kind": "queued_ahead" if row["status"] == "queued" else "active_or_occupied",
                "age_sec": max(0, now - (row["accepted_ms"] or row["created_ms"])) / 1000,
            }
            for row in rows
        ]

    def enqueue_relay(
        self,
        *,
        from_id: str,
        to_id: str,
        from_project_id: str,
        to_project_id: str,
        cross_project: bool,
        raw_message: str,
        delivery_mode: str = "task",
        as_user: bool | None = None,
        model: str = "",
        title: str = "",
        auto_reply: bool = True,
        timeout_sec: int = DEFAULT_TIMEOUT_SEC,
        callback_timeout_sec: int | None = None,
        queue_timeout_sec: int | None = None,
        if_target_busy: str = "queue",
        replace_waiting_message_id: str = "",
        replace_observed_input_step: int | None = None,
        require_completion_marker: bool = False,
        idle_grace_sec: int | None = None,
        reply_max_chars: int = DEFAULT_REPLY_MAX_CHARS,
        request_id: str = "",
        parent_message_id: str = "",
        host_busy_reasons: list[str] | None = None,
        max_hops: int | None = None,
        rate_window_sec: int | None = None,
        rate_max_sends: int | None = None,
        ts_ms: int | None = None,
    ) -> tuple[dict[str, Any] | None, bool, int, list[str], list[dict[str, Any]]]:
        """Atomically enqueue a relay with strict idempotency, busy-policy, hop budget, and pair rate limit.

        Returns (row_or_None, deduplicated, queue_position, busy_reasons, blocking_relays).
        """
        now = ts_ms if ts_ms is not None else now_ms()
        if as_user is None:
            as_user = delivery_mode == "task"
        validate_delivery_mode(
            delivery_mode, auto_reply=auto_reply, as_user=as_user, model=model,
            require_completion_marker=require_completion_marker,
            replace_waiting_message_id=replace_waiting_message_id,
        )
        req_id = (request_id or "").strip()
        parent_id = (parent_message_id or "").strip()
        replace_id = replace_waiting_message_id.strip()
        cb_timeout = (
            int(callback_timeout_sec) if callback_timeout_sec is not None else get_callback_timeout_sec()
        )
        q_timeout = int(queue_timeout_sec) if queue_timeout_sec is not None else get_queue_timeout_sec()
        busy_policy = (if_target_busy or "queue").strip()
        hop_cap = max_hops if max_hops is not None else get_max_hops()
        win_sec = rate_window_sec if rate_window_sec is not None else get_rate_limit_window_sec()
        max_sends = rate_max_sends if rate_max_sends is not None else get_rate_limit_max_sends()

        with self._tx(write=True) as con:
            if req_id:
                dup = con.execute(
                    "SELECT rowid AS _rowid, * FROM relays WHERE from_id = ? AND request_id = ?",
                    (from_id, req_id),
                ).fetchone()
                if dup is not None:
                    same_semantics = (
                        str(dup["to_id"]) == to_id
                        and str(dup["raw_message"]) == raw_message
                        and str(dup["delivery_mode"]) == delivery_mode
                        and bool(int(dup["as_user"])) == bool(as_user)
                        and str(dup["model"]) == model
                        and str(dup["title"]) == title
                        and bool(int(dup["auto_reply"])) == bool(auto_reply)
                        and bool(int(dup["cross_project"])) == bool(cross_project)
                        and str(dup["parent_message_id"]) == parent_id
                        and int(dup["timeout_sec"]) == int(timeout_sec)
                        and int(dup["callback_timeout_sec"]) == cb_timeout
                        and int(dup["queue_timeout_sec"]) == q_timeout
                        and str(dup["if_target_busy"]) == busy_policy
                        and str(dup["replace_waiting_message_id"]) == replace_id
                        and bool(int(dup["require_completion_marker"])) == bool(require_completion_marker)
                        and dup["idle_grace_sec"] == idle_grace_sec
                        and int(dup["reply_max_chars"]) == int(reply_max_chars)
                    )
                    if not same_semantics:
                        raise ValueError(
                            f"request_id conflict: '{req_id}' was already used with different target or parameters "
                            f"(existing message_id={dup['id']}). Use a fresh request_id."
                        )
                    dup_dict = {k: dup[k] for k in dup.keys() if k != "_rowid"}
                    dup_rowid = int(dup["_rowid"])
                    pos = self._queue_position(con, str(dup["to_id"]), str(dup["id"]))
                    dup_reasons: list[str] = []
                    if str(dup["status"]) == "queued":
                        dup_reasons.extend(host_busy_reasons or [])
                        if self._is_recipient_occupied(con, to_id):
                            dup_reasons.append("relay_occupied")
                        if self._has_queued_ahead(con, to_id, str(dup["id"]), int(dup["created_ms"]), dup_rowid):
                            dup_reasons.append("relay_queued")
                    blockers = self._get_caller_blocking_relays(
                        con, from_id, to_id, current_row=dup_dict, current_rowid=dup_rowid, now=now
                    )
                    return dup_dict, True, pos, dup_reasons, blockers

            if busy_policy == "reject":
                if replace_id:
                    raise ValueError("replace_waiting_message_id is only supported with if_target_busy='queue'")
                reasons = list(host_busy_reasons or [])
                if self._is_recipient_occupied(con, to_id):
                    reasons.append("relay_occupied")
                if self._has_queued_for_target(con, to_id):
                    reasons.append("relay_queued")
                if reasons:
                    # Do NOT insert row and do NOT consume pair rate limit!
                    return None, False, 0, reasons, self._get_caller_blocking_relays(con, from_id, to_id, now=now)

            chain_id = uuid.uuid4().hex[:16]
            hop_count = 1
            if parent_id:
                parent = con.execute("SELECT * FROM relays WHERE id = ?", (parent_id,)).fetchone()
                if parent is None:
                    raise ValueError(f"parent_message_id not found: {parent_id}")
                if from_id not in (str(parent["from_id"]), str(parent["to_id"])):
                    raise ValueError("parent_message_id does not belong to this conversation")
                chain_id = str(parent["chain_id"])
                hop_count = int(parent["hop_count"]) + 1
                if hop_count > hop_cap:
                    raise ValueError(
                        f"Relay hop limit exceeded ({hop_count} > {hop_cap}) for chain {chain_id}"
                    )

            cutoff_ms = now - (win_sec * 1000)
            recent_count = int(
                con.execute(
                    """SELECT COUNT(*) FROM relays
                       WHERE from_id = ? AND to_id = ? AND created_ms >= ?
                         AND NOT (status = 'cancelled' AND send_attempted_ms = 0)""",
                    (from_id, to_id, cutoff_ms),
                ).fetchone()[0]
            )
            if recent_count >= max_sends:
                raise ValueError(
                    f"Rate limit exceeded: {recent_count} relays from {from_id} to {to_id} in last {win_sec}s"
                )

            if replace_id:
                # Logical cancellation only. Preserve observed input evidence so Sidecar drain fails closed on regression.
                updated = con.execute(
                    """UPDATE relays
                       SET status = 'cancelled', callback_status = 'none',
                           input_step_index = COALESCE(input_step_index, ?),
                           error = 'cancelled_by_caller_replaced', updated_ms = ?
                       WHERE id = ? AND from_id = ? AND to_id = ?
                         AND status = 'waiting_reply' AND target_occupied = 1""",
                    (replace_observed_input_step, now, replace_id, from_id, to_id),
                )
                if updated.rowcount != 1:
                    raise ValueError(
                        "replace_waiting_message_id must identify an occupied waiting_reply for this caller and target"
                    )

            relay_id = uuid.uuid4().hex[:16]
            marker, done_marker, wire_text = build_outbound_wire_text(
                relay_id, raw_message, require_completion_marker=require_completion_marker
            )
            con.execute(
                """INSERT INTO relays(
                    id, request_id, chain_id, parent_message_id, hop_count,
                    from_id, to_id, from_project_id, to_project_id, cross_project,
                    delivery_mode, as_user, model, title, auto_reply, timeout_sec, callback_timeout_sec,
                    queue_timeout_sec, if_target_busy, replace_waiting_message_id, require_completion_marker,
                    completion_marker, idle_grace_sec, reply_max_chars,
                    raw_message, outbound_marker, outbound_wire_text,
                    status, callback_status, target_occupied, callback_occupied, created_ms, updated_ms
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    relay_id,
                    req_id,
                    chain_id,
                    parent_id,
                    hop_count,
                    from_id,
                    to_id,
                    from_project_id,
                    to_project_id,
                    1 if cross_project else 0,
                    delivery_mode,
                    1 if as_user else 0,
                    model,
                    title,
                    1 if auto_reply else 0,
                    int(timeout_sec),
                    cb_timeout,
                    q_timeout,
                    busy_policy,
                    replace_id,
                    1 if require_completion_marker else 0,
                    done_marker,
                    idle_grace_sec,
                    int(reply_max_chars),
                    raw_message,
                    marker,
                    wire_text,
                    "queued",
                    "none",
                    0,
                    0,
                    now,
                    now,
                ),
            )
            row = con.execute("SELECT rowid AS _rowid, * FROM relays WHERE id = ?", (relay_id,)).fetchone()
            row_dict = {k: row[k] for k in row.keys() if k != "_rowid"}
            row_rowid = int(row["_rowid"])
            pos = self._queue_position(con, to_id, relay_id)
            queued_reasons = list(host_busy_reasons or [])
            if self._is_recipient_occupied(con, to_id):
                queued_reasons.append("relay_occupied")
            if self._has_queued_ahead(con, to_id, relay_id, int(row["created_ms"]), row_rowid):
                queued_reasons.append("relay_queued")
            blockers = self._get_caller_blocking_relays(
                con, from_id, to_id, current_row=row_dict, current_rowid=row_rowid, now=now
            )
            return row_dict, False, pos, queued_reasons, blockers

    @staticmethod
    def _queue_position(con: sqlite3.Connection, to_id: str, relay_id: str) -> int:
        rows = con.execute(
            "SELECT id FROM relays WHERE to_id = ? AND status = 'queued' ORDER BY created_ms, rowid",
            (to_id,),
        ).fetchall()
        for idx, r in enumerate(rows, start=1):
            if str(r["id"]) == relay_id:
                return idx
        return 0

    def get_relay(self, from_id: str, message_id: str) -> dict[str, Any] | None:
        with self._tx(write=False) as con:
            row = con.execute(
                "SELECT * FROM relays WHERE id = ? AND from_id = ?", (message_id, from_id)
            ).fetchone()
            return dict(row) if row else None

    def get_relay_internal(self, message_id: str) -> dict[str, Any] | None:
        with self._tx(write=False) as con:
            row = con.execute("SELECT * FROM relays WHERE id = ?", (message_id,)).fetchone()
            return dict(row) if row else None

    def list_relays(self, from_id: str, limit: int = 10) -> list[dict[str, Any]]:
        lim = max(1, min(int(limit), 100))
        with self._tx(write=False) as con:
            rows = con.execute(
                "SELECT * FROM relays WHERE from_id = ? ORDER BY created_ms DESC, rowid DESC LIMIT ?",
                (from_id, lim),
            ).fetchall()
            return [dict(r) for r in rows]

    def cancel_relay(
        self, from_id: str, message_id: str, ts_ms: int | None = None
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """Cancel a caller-owned queued or waiting_reply relay atomically."""
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            row = con.execute(
                "SELECT * FROM relays WHERE id = ? AND from_id = ?", (message_id, from_id)
            ).fetchone()
            if row is None:
                return False, "not_found", None
            status = str(row["status"])
            if status == "queued":
                updated = con.execute(
                    """UPDATE relays
                       SET status = 'cancelled', target_occupied = 0, callback_status = 'none',
                           error = 'cancelled_by_caller', updated_ms = ?
                       WHERE id = ? AND from_id = ? AND status = 'queued'""",
                    (now, message_id, from_id),
                ).rowcount
            elif status == "waiting_reply":
                updated = con.execute(
                    """UPDATE relays
                       SET status = 'cancelled', callback_status = 'none',
                           error = 'cancelled_by_caller', updated_ms = ?
                       WHERE id = ? AND from_id = ? AND status = 'waiting_reply'""",
                    (now, message_id, from_id),
                ).rowcount
            else:
                return False, f"cannot_cancel_in_status:{status}", dict(row)
            fresh = con.execute("SELECT * FROM relays WHERE id = ?", (message_id,)).fetchone()
            return (updated == 1), ("cancelled" if updated == 1 else "race_lost"), (dict(fresh) if fresh else None)

    def retry_callback(
        self,
        from_id: str,
        message_id: str,
        *,
        callback_timeout_sec: int | None = None,
        ts_ms: int | None = None,
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """Safely re-queue a failed callback ONLY if it was never attempted (callback_attempted_ms == 0).

        Strictly refuses accepted/sending/unknown or already-attempted callbacks; preserves
        primary status, completed_ms, reply_file, and reply_preview.
        """
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            row = con.execute(
                "SELECT * FROM relays WHERE id = ? AND from_id = ?", (message_id, from_id)
            ).fetchone()
            if row is None:
                return False, "not_found", None
            status = str(row["status"])
            cb_status = str(row["callback_status"])
            cb_attempted = int(row["callback_attempted_ms"] or 0)
            if status not in RETRYABLE_CALLBACK_PRIMARY_STATUSES:
                return False, f"primary_status_not_retryable:{status}", dict(row)
            if cb_status != "failed":
                return False, f"callback_status_not_failed:{cb_status}", dict(row)
            if cb_attempted != 0:
                return False, "callback_already_attempted_cannot_retry", dict(row)

            err_text = str(row["error"] or "")
            if "callback_delivery_timeout_origin_busy" not in err_text:
                return False, f"callback_failure_not_retryable:{err_text}", dict(row)

            # Remove only the retryable timeout error token while preserving any primary error
            parts = [p.strip() for p in err_text.split(";") if p.strip() and p.strip() != "callback_delivery_timeout_origin_busy"]
            cleaned_error = "; ".join(parts)
            # Keep original callback_timeout_sec immutable so (from_id, request_id) idempotency never drifts
            retry_cb_timeout = int(callback_timeout_sec) if callback_timeout_sec is not None else None
            updated = con.execute(
                """UPDATE relays
                   SET callback_status = 'pending',
                       callback_pending_since_ms = ?,
                       callback_retry_timeout_sec = ?,
                       error = ?,
                       updated_ms = ?
                   WHERE id = ? AND from_id = ?
                     AND callback_status = 'failed'
                     AND callback_attempted_ms = 0""",
                (now, retry_cb_timeout, cleaned_error, now, message_id, from_id),
            ).rowcount
            fresh = con.execute("SELECT * FROM relays WHERE id = ?", (message_id,)).fetchone()
            return (updated == 1), ("requeued" if updated == 1 else "race_lost"), (dict(fresh) if fresh else None)

    # --- Sidecar daemon queries & atomic conditional transitions ---

    def get_sending_outbounds(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as con:
            return [
                dict(r)
                for r in con.execute(
                    "SELECT * FROM relays WHERE status = 'sending' ORDER BY send_attempted_ms, rowid"
                )
            ]

    def get_sending_callbacks(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as con:
            return [
                dict(r)
                for r in con.execute(
                    "SELECT * FROM relays WHERE callback_status = 'sending' ORDER BY callback_attempted_ms, rowid"
                )
            ]

    def get_occupied_terminal_targets(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as con:
            return [
                dict(r)
                for r in con.execute(
                    """SELECT * FROM relays
                       WHERE target_occupied = 1 AND status NOT IN ('queued', 'sending', 'waiting_reply')
                       ORDER BY updated_ms, rowid"""
                )
            ]

    def get_occupied_callbacks(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as con:
            return [
                dict(r)
                for r in con.execute(
                    """SELECT * FROM relays
                       WHERE callback_occupied = 1 AND callback_status != 'sending'
                       ORDER BY updated_ms, rowid"""
                )
            ]

    def get_waiting_reply_relays(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as con:
            return [
                dict(r)
                for r in con.execute(
                    "SELECT * FROM relays WHERE status = 'waiting_reply' ORDER BY accepted_ms, rowid"
                )
            ]

    def get_pending_callbacks(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as con:
            return [
                dict(r)
                for r in con.execute(
                    """SELECT * FROM relays
                       WHERE callback_status = 'pending'
                       ORDER BY CASE WHEN callback_pending_since_ms > 0 THEN callback_pending_since_ms ELSE completed_ms END, rowid"""
                )
            ]

    def get_queued_outbounds(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as con:
            return [
                dict(r)
                for r in con.execute(
                    "SELECT * FROM relays WHERE status = 'queued' ORDER BY created_ms, rowid"
                )
            ]

    def claim_outbound_sending(
        self,
        relay_id: str,
        baseline_step_index: int,
        baseline_transcript_lines: int,
        ts_ms: int | None = None,
    ) -> dict[str, Any] | None:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            row = con.execute("SELECT * FROM relays WHERE id = ? AND status = 'queued'", (relay_id,)).fetchone()
            if row is None:
                return None
            if self._is_recipient_occupied(con, str(row["to_id"])):
                return None
            updated = con.execute(
                """UPDATE relays
                   SET status = 'sending', target_occupied = 1,
                       baseline_step_index = ?, baseline_transcript_lines = ?,
                       send_attempted_ms = ?, updated_ms = ?
                   WHERE id = ? AND status = 'queued'""",
                (baseline_step_index, baseline_transcript_lines, now, now, relay_id),
            ).rowcount
            if updated != 1:
                return None
            return dict(con.execute("SELECT * FROM relays WHERE id = ?", (relay_id,)).fetchone())

    def mark_outbound_accepted(self, relay_id: str, auto_reply: bool, ts_ms: int | None = None) -> bool:
        now = ts_ms if ts_ms is not None else now_ms()
        next_status = "waiting_reply" if auto_reply else "delivered"
        completed = 0 if auto_reply else now
        with self._tx(write=True) as con:
            return (
                con.execute(
                    """UPDATE relays
                       SET status = ?, accepted_ms = ?, completed_ms = ?, updated_ms = ?
                       WHERE id = ? AND status = 'sending'""",
                    (next_status, now, completed, now, relay_id),
                ).rowcount
                == 1
            )

    def mark_outbound_terminal(
        self,
        relay_id: str,
        expected_status: str,
        new_status: str,
        error: str = "",
        release_occupancy: bool = True,
        enqueue_callback: bool = False,
        ts_ms: int | None = None,
    ) -> bool:
        now = ts_ms if ts_ms is not None else now_ms()
        occ = 0 if release_occupancy else 1
        cb = "pending" if enqueue_callback else "none"
        cb_since = now if enqueue_callback else 0
        with self._tx(write=True) as con:
            return (
                con.execute(
                    """UPDATE relays
                       SET status = ?, target_occupied = ?, callback_status = ?,
                           callback_pending_since_ms = ?, error = ?, completed_ms = ?, updated_ms = ?
                       WHERE id = ? AND status = ?""",
                    (new_status, occ, cb, cb_since, error, now, now, relay_id, expected_status),
                ).rowcount
                == 1
            )

    def mark_saw_running(
        self, relay_id: str, input_step_index: int | None = None, ts_ms: int | None = None
    ) -> None:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            if input_step_index is not None:
                con.execute(
                    """UPDATE relays
                       SET saw_running = 1, input_step_index = COALESCE(input_step_index, ?), updated_ms = ?
                       WHERE id = ? AND (status = 'waiting_reply' OR target_occupied = 1)""",
                    (input_step_index, now, relay_id),
                )
            else:
                con.execute(
                    """UPDATE relays SET saw_running = 1, updated_ms = ?
                       WHERE id = ? AND (status = 'waiting_reply' OR target_occupied = 1)""",
                    (now, relay_id),
                )

    def mark_callback_saw_running(self, relay_id: str, ts_ms: int | None = None) -> None:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            con.execute(
                "UPDATE relays SET callback_saw_running = 1, updated_ms = ? WHERE id = ? AND callback_occupied = 1",
                (now, relay_id),
            )

    def record_input_step(self, relay_id: str, input_step_index: int, ts_ms: int | None = None) -> None:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            con.execute(
                """UPDATE relays SET input_step_index = ?, updated_ms = ?
                   WHERE id = ? AND (status = 'waiting_reply' OR target_occupied = 1) AND input_step_index IS NULL""",
                (input_step_index, now, relay_id),
            )

    def finalize_waiting_reply(
        self,
        relay_id: str,
        *,
        new_status: str,
        input_step_index: int | None = None,
        reply_step_index: int | None = None,
        reply_complete: bool = False,
        host_truncated: bool = False,
        inline_truncated: bool = False,
        reply_file: str = "",
        reply_preview: str = "",
        reply_model: str = "",
        error: str = "",
        enqueue_callback: bool = True,
        keep_occupied: bool = False,
        ts_ms: int | None = None,
    ) -> bool:
        now = ts_ms if ts_ms is not None else now_ms()
        cb_status = "pending" if enqueue_callback else "none"
        cb_since = now if enqueue_callback else 0
        occ = 1 if keep_occupied else 0
        with self._tx(write=True) as con:
            return (
                con.execute(
                    """UPDATE relays
                       SET status = ?,
                           callback_status = ?,
                           callback_pending_since_ms = ?,
                           target_occupied = ?,
                           input_step_index = COALESCE(?, input_step_index),
                           reply_step_index = ?,
                           reply_complete = ?,
                           host_truncated = ?,
                           inline_truncated = ?,
                           reply_file = ?,
                           reply_preview = ?,
                           reply_model = ?,
                           error = ?,
                           completed_ms = ?,
                           updated_ms = ?
                       WHERE id = ? AND status = 'waiting_reply'""",
                    (
                        new_status,
                        cb_status,
                        cb_since,
                        occ,
                        input_step_index,
                        reply_step_index,
                        1 if reply_complete else 0,
                        1 if host_truncated else 0,
                        1 if inline_truncated else 0,
                        reply_file,
                        reply_preview,
                        reply_model,
                        error,
                        now,
                        now,
                        relay_id,
                    ),
                ).rowcount
                == 1
            )

    def release_target_occupancy(self, relay_id: str, ts_ms: int | None = None) -> bool:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            return (
                con.execute(
                    """UPDATE relays SET target_occupied = 0, updated_ms = ?
                       WHERE id = ? AND target_occupied = 1
                         AND status NOT IN ('queued', 'sending', 'waiting_reply')""",
                    (now, relay_id),
                ).rowcount
                == 1
            )

    def release_callback_occupancy(self, relay_id: str, ts_ms: int | None = None) -> bool:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            return (
                con.execute(
                    """UPDATE relays SET callback_occupied = 0, updated_ms = ?
                       WHERE id = ? AND callback_occupied = 1 AND callback_status != 'sending'""",
                    (now, relay_id),
                ).rowcount
                == 1
            )

    def claim_callback_sending(
        self,
        relay_id: str,
        callback_marker: str,
        callback_wire_text: str,
        callback_baseline_step: int = -1,
        ts_ms: int | None = None,
    ) -> dict[str, Any] | None:
        now = ts_ms if ts_ms is not None else now_ms()
        with self._tx(write=True) as con:
            row = con.execute(
                "SELECT * FROM relays WHERE id = ? AND callback_status = 'pending'", (relay_id,)
            ).fetchone()
            if row is None:
                return None
            if self._is_recipient_occupied(con, str(row["from_id"])):
                return None
            updated = con.execute(
                """UPDATE relays
                   SET callback_status = 'sending',
                       callback_occupied = 1,
                       callback_baseline_step = ?,
                       callback_saw_running = 0,
                       callback_marker = ?,
                       callback_wire_text = ?,
                       callback_attempted_ms = ?,
                       updated_ms = ?
                   WHERE id = ? AND callback_status = 'pending'""",
                (callback_baseline_step, callback_marker, callback_wire_text, now, now, relay_id),
            ).rowcount
            if updated != 1:
                return None
            return dict(con.execute("SELECT * FROM relays WHERE id = ?", (relay_id,)).fetchone())

    def mark_callback_result(
        self,
        relay_id: str,
        expected_cb_status: str,
        new_cb_status: str,
        error: str = "",
        keep_occupied: bool = False,
        ts_ms: int | None = None,
    ) -> bool:
        now = ts_ms if ts_ms is not None else now_ms()
        accepted = now if new_cb_status == "accepted" else 0
        occ = 1 if keep_occupied else 0
        with self._tx(write=True) as con:
            if error:
                return (
                    con.execute(
                        """UPDATE relays
                           SET callback_status = ?, callback_occupied = ?, callback_accepted_ms = ?,
                               error = CASE WHEN error = '' THEN ? ELSE error || '; ' || ? END,
                               updated_ms = ?
                           WHERE id = ? AND callback_status = ?""",
                        (new_cb_status, occ, accepted, error, error, now, relay_id, expected_cb_status),
                    ).rowcount
                    == 1
                )
            return (
                con.execute(
                    """UPDATE relays
                       SET callback_status = ?, callback_occupied = ?, callback_accepted_ms = ?, updated_ms = ?
                       WHERE id = ? AND callback_status = ?""",
                    (new_cb_status, occ, accepted, now, relay_id, expected_cb_status),
                ).rowcount
                == 1
            )

    def save_reply_file(self, relay_id: str, content: str) -> Path:
        """Atomically persist the single authoritative reply archive file."""
        self.replies_dir.mkdir(parents=True, exist_ok=True)
        target = self.replies_dir / f"{relay_id}.md"
        fd, tmp_name = tempfile.mkstemp(prefix=f".{relay_id}.", suffix=".tmp", dir=str(self.replies_dir))
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(content)
            os.replace(tmp_name, target)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return target

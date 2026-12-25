"""Read-only inspection of Antigravity host DB, transcripts, and sidecar event logs."""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from enum import Enum
import json
from pathlib import Path
import re
import sqlite3
from typing import Any

from config import get_app_data_dir, get_brain_dir, get_summaries_db_path


IDLE_STATUS = "CASCADE_RUN_STATUS_IDLE"
RUNNING_STATUS = "CASCADE_RUN_STATUS_RUNNING"
INPUT_STEP_TYPES = frozenset({"USER_INPUT", "SYSTEM_MESSAGE"})

# Strict anchored envelope parsers (never fuzzy-search arbitrary message body text)
_SYS_TAG_ENVELOPE_RE = re.compile(
    r"\A(?:The following is a <SYSTEM_MESSAGE>[^\n]*\n\s*)?<SYSTEM_MESSAGE>\s*\n"
    r"\[Message\]\s+timestamp=\S+\s+sender=(\S+)\s+priority=\S+\s+content=(.*)",
    re.DOTALL,
)
_SYS_RAW_ENVELOPE_RE = re.compile(
    r"\A\[Message\]\s+timestamp=\S+\s+sender=(\S+)\s+priority=\S+\s+content=(.*)",
    re.DOTALL,
)
_USER_REQUEST_RE = re.compile(r"\A<USER_REQUEST>\s*\n(.*?)\n</USER_REQUEST>", re.DOTALL)
_ANY_RELAY_REQ_RE = re.compile(r"\A\[(?:agy-chat-control|chat-relay)\s+req=([0-9a-f]+)\]")
_ANY_RELAY_CB_RE = re.compile(r"\A\[(?:agy-chat-control|chat-relay)\s+cb=([0-9a-f]+)\]")
_MONITOR_EVENT_RE = re.compile(r"\A(?:Monitor event [0-9a-f]{16,}\b|Monitor-Dispatch:)")
_UUID_RE = re.compile(r"\A[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z", re.IGNORECASE)
_TASK_SENDER_SUFFIX_RE = re.compile(r"/task-(\d+)\Z")


class InputKind(Enum):
    OWN_RELAY = "own_relay"
    EXTERNAL = "external"
    INTERNAL = "internal"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class ParsedSystemEnvelope:
    sender: str
    payload: str
    has_header: bool


@dataclass(frozen=True)
class ConversationInfo:
    conversation_id: str
    title: str
    preview: str
    step_count: int
    last_modified_time: str
    status: str
    project_id: str
    parent_conversation_id: str
    nesting_depth: int
    not_fully_idle: bool
    killed: bool
    last_user_input_step_index: int | None
    app_data_dir: str
    archived: bool = False


@dataclass(frozen=True)
class HostLookupResult:
    """Distinguishes found vs not_found vs transient read_error."""

    state: str  # found | not_found | read_error
    info: ConversationInfo | None = None
    error: str = ""


@dataclass(frozen=True)
class ReplyInspection:
    """Result of attributing and extracting a target conversation's reply."""

    state: str  # waiting_input | waiting_reply | candidate_ready | ambiguous | read_error
    input_step_index: int | None = None
    reply_step_index: int | None = None
    reply_content: str = ""
    reply_complete: bool = True
    host_truncated: bool = False
    model_used: str = ""
    transcript_size: int = 0
    interleaved_input: bool = False
    has_pending_async: bool = False
    latest_async_wake_step: int | None = None
    latest_activity_step: int | None = None
    reason: str = ""


def normalize_project_id(project_id: str | None) -> str:
    return (project_id or "").strip()


def is_same_project(from_project_id: str | None, to_project_id: str | None) -> bool:
    """Strict same-project check: both must be non-empty and equal after stripping."""
    fp = normalize_project_id(from_project_id)
    tp = normalize_project_id(to_project_id)
    return bool(fp and tp and fp == tp)


def is_conversation_idle(info: ConversationInfo | None) -> bool:
    if info is None or info.killed:
        return False
    return info.status == IDLE_STATUS and not info.not_fully_idle


def is_conversation_ready_for_reactive_turn(info: ConversationInfo | None) -> bool:
    """Callbacks and notifications may start an idle turn with a pending schedule."""
    return info is not None and not info.killed and info.status == IDLE_STATUS


is_conversation_ready_for_callback = is_conversation_ready_for_reactive_turn


def parse_system_message_envelope(content: str) -> ParsedSystemEnvelope:
    """Strictly parse the host <SYSTEM_MESSAGE> wrapper and its FIRST [Message] header."""
    text = (content or "").lstrip("\ufeff")
    for regex in (_SYS_TAG_ENVELOPE_RE, _SYS_RAW_ENVELOPE_RE):
        m = regex.match(text)
        if m:
            sender = m.group(1).strip()
            payload = m.group(2)
            # Strip closing wrapper tag at tail if present
            payload = re.sub(r"\s*</SYSTEM_MESSAGE>\s*\Z", "", payload)
            return ParsedSystemEnvelope(sender=sender, payload=payload, has_header=True)
    return ParsedSystemEnvelope(sender="", payload=text, has_header=False)


def extract_user_input_payload(content: str) -> str:
    """Extract inner payload of <USER_REQUEST>...</USER_REQUEST>, falling back to raw text."""
    text = (content or "").lstrip("\ufeff")
    m = _USER_REQUEST_RE.match(text)
    if m:
        return m.group(1)
    return text


def _open_summaries_ro(app_data_dir: Path | None = None) -> tuple[sqlite3.Connection | None, str]:
    db_path = get_summaries_db_path(app_data_dir)
    if not db_path.is_file():
        return None, f"summaries_db_missing:{db_path}"
    try:
        con = sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=1.0)
        con.row_factory = sqlite3.Row
        return con, ""
    except sqlite3.Error as exc:
        return None, f"summaries_db_open_error:{exc}"


def _is_archived(con: sqlite3.Connection, conversation_id: str) -> bool:
    try:
        row = con.execute(
            "SELECT archived FROM conversations_fts WHERE conversation_id = ? LIMIT 1",
            (conversation_id,),
        ).fetchone()
    except sqlite3.Error:
        return False
    if row is None:
        return False
    return str(row["archived"]).strip().lower() in ("1", "true")


def _row_to_info(row: sqlite3.Row, archived: bool = False) -> ConversationInfo:
    return ConversationInfo(
        conversation_id=str(row["conversation_id"] or ""),
        title=str(row["title"] or ""),
        preview=str(row["preview"] or ""),
        step_count=int(row["step_count"] or 0),
        last_modified_time=str(row["last_modified_time"] or ""),
        status=str(row["status"] or ""),
        project_id=normalize_project_id(row["project_id"]),
        parent_conversation_id=str(row["parent_conversation_id"] or ""),
        nesting_depth=int(row["nesting_depth"] or 0),
        not_fully_idle=bool(row["not_fully_idle"]),
        killed=bool(row["killed"]),
        last_user_input_step_index=(
            int(row["last_user_input_step_index"])
            if row["last_user_input_step_index"] is not None
            else None
        ),
        app_data_dir=str(row["app_data_dir"] or ""),
        archived=archived,
    )


def lookup_conversation(
    conversation_id: str, app_data_dir: Path | None = None
) -> HostLookupResult:
    """Read-only lookup distinguishing found, not_found, and transient read_error."""
    cid = (conversation_id or "").strip()
    if not cid:
        return HostLookupResult(state="not_found", error="empty_conversation_id")
    con, open_err = _open_summaries_ro(app_data_dir)
    if con is None:
        return HostLookupResult(state="read_error", error=open_err)
    try:
        with closing(con):
            row = con.execute(
                """SELECT conversation_id, title, preview, step_count, last_modified_time,
                          status, project_id, parent_conversation_id, nesting_depth,
                          not_fully_idle, killed, last_user_input_step_index, app_data_dir
                   FROM conversation_summaries
                   WHERE conversation_id = ?""",
                (cid,),
            ).fetchone()
            if row is None:
                return HostLookupResult(state="not_found")
            return HostLookupResult(state="found", info=_row_to_info(row, archived=_is_archived(con, cid)))
    except sqlite3.Error as exc:
        return HostLookupResult(state="read_error", error=f"summaries_db_query_error:{exc}")


def lookup_conversations_batch(
    conversation_ids: list[str], app_data_dir: Path | None = None
) -> tuple[dict[str, ConversationInfo], str]:
    """Single batched read-only lookup for up to N conversation IDs.

    Returns (mapping_of_found_id_to_info, error_string_if_db_unreadable).
    """
    unique_ids = [cid.strip() for cid in dict.fromkeys(conversation_ids) if cid and cid.strip()]
    if not unique_ids:
        return {}, ""
    con, open_err = _open_summaries_ro(app_data_dir)
    if con is None:
        return {}, open_err
    placeholders = ",".join("?" for _ in unique_ids)
    sql = f"""SELECT conversation_id, title, preview, step_count, last_modified_time,
                     status, project_id, parent_conversation_id, nesting_depth,
                     not_fully_idle, killed, last_user_input_step_index, app_data_dir
              FROM conversation_summaries
              WHERE conversation_id IN ({placeholders})"""
    found: dict[str, ConversationInfo] = {}
    try:
        with closing(con):
            archived_ids: set[str] = set()
            try:
                for arow in con.execute(
                    f"SELECT DISTINCT conversation_id FROM conversations_fts "
                    f"WHERE conversation_id IN ({placeholders}) AND archived IN (1, '1', 'true', 'True')",
                    unique_ids,
                ):
                    archived_ids.add(str(arow[0]))
            except sqlite3.Error:
                pass
            for row in con.execute(sql, unique_ids):
                cid = str(row["conversation_id"] or "")
                found[cid] = _row_to_info(row, archived=(cid in archived_ids))
        return found, ""
    except sqlite3.Error as exc:
        return {}, f"summaries_batch_query_error:{exc}"


def is_child_conversation(
    parent_id: str, child_id: str, app_data_dir: Path | None = None
) -> bool | None:
    """Verify whether child_id is a direct or descendant subagent of parent_id.

    Returns True/False on clean DB lookup, or None on transient DB read error.
    """
    pid = (parent_id or "").strip()
    cid = (child_id or "").strip()
    if not pid or not cid or pid == cid:
        return False
    con, _ = _open_summaries_ro(app_data_dir)
    if con is None:
        return None
    try:
        with closing(con):
            current = cid
            visited: set[str] = {current}
            for _ in range(6):
                row = con.execute(
                    "SELECT parent_conversation_id FROM conversation_summaries WHERE conversation_id = ?",
                    (current,),
                ).fetchone()
                parent_val = str(row["parent_conversation_id"] or "").strip() if row else ""
                if not parent_val:
                    try:
                        prow = con.execute(
                            "SELECT parent_id FROM conversation_parents WHERE conversation_id = ? LIMIT 1",
                            (current,),
                        ).fetchone()
                        parent_val = str(prow["parent_id"] or "").strip() if prow else ""
                    except sqlite3.Error:
                        parent_val = ""
                if not parent_val:
                    return False
                if parent_val == pid:
                    return True
                if parent_val in visited:
                    return False
                visited.add(parent_val)
                current = parent_val
            return False
    except sqlite3.Error:
        return None


def get_conversation(
    conversation_id: str, app_data_dir: Path | None = None
) -> ConversationInfo | None:
    res = lookup_conversation(conversation_id, app_data_dir=app_data_dir)
    return res.info if res.state == "found" else None


def list_conversations(
    from_conversation_id: str,
    query: str = "",
    include_cross_project: bool = False,
    include_subagents: bool = False,
    include_archived: bool = False,
    limit: int = 20,
    app_data_dir: Path | None = None,
) -> tuple[HostLookupResult, list[ConversationInfo]]:
    """List conversations visible to from_conversation_id."""
    caller_res = lookup_conversation(from_conversation_id, app_data_dir=app_data_dir)
    if caller_res.state != "found" or caller_res.info is None:
        return caller_res, []
    caller = caller_res.info

    con, open_err = _open_summaries_ro(app_data_dir)
    if con is None:
        return HostLookupResult(state="read_error", error=open_err), []

    lim = max(1, min(int(limit), 100))
    q = (query or "").strip().lower()
    clauses: list[str] = ["COALESCE(killed, 0) = 0"]
    params: list[Any] = []

    if not include_cross_project:
        if not caller.project_id:
            return caller_res, []
        clauses.append("TRIM(COALESCE(project_id, '')) = ?")
        params.append(caller.project_id)

    if not include_subagents:
        clauses.append("COALESCE(parent_conversation_id, '') = ''")
        clauses.append("COALESCE(nesting_depth, 0) = 0")

    where_sql = " AND ".join(clauses)
    sql = f"""SELECT conversation_id, title, preview, step_count, last_modified_time,
                     status, project_id, parent_conversation_id, nesting_depth,
                     not_fully_idle, killed, last_user_input_step_index, app_data_dir
              FROM conversation_summaries
              WHERE {where_sql}
              ORDER BY last_modified_time DESC"""

    results: list[ConversationInfo] = []
    try:
        with closing(con):
            archived_ids: set[str] = set()
            try:
                for arow in con.execute(
                    "SELECT DISTINCT conversation_id FROM conversations_fts WHERE archived IN (1, '1', 'true', 'True')"
                ):
                    archived_ids.add(str(arow[0]))
            except sqlite3.Error:
                pass

            for row in con.execute(sql, params):
                cid = str(row["conversation_id"] or "")
                is_arch = cid in archived_ids
                if not include_archived and is_arch:
                    continue
                info = _row_to_info(row, archived=is_arch)
                if q:
                    haystack = f"{info.conversation_id}\n{info.title}\n{info.preview}".lower()
                    if q not in haystack:
                        continue
                results.append(info)
                if len(results) >= lim:
                    break
    except sqlite3.Error as exc:
        return HostLookupResult(state="read_error", error=f"summaries_list_error:{exc}"), []
    return caller_res, results


def get_transcript_paths(
    conversation_id: str,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
) -> tuple[Path, Path]:
    base = (
        Path(conversation_app_data_dir)
        if conversation_app_data_dir and Path(conversation_app_data_dir).is_dir()
        else (app_data_dir or get_app_data_dir())
    )
    logs_dir = get_brain_dir(base) / conversation_id / ".system_generated" / "logs"
    return logs_dir / "transcript.jsonl", logs_dir / "transcript_full.jsonl"


@dataclass(frozen=True)
class ParsedJsonl:
    entries: list[tuple[int, dict[str, Any]]]
    size: int
    exists: bool
    read_error: bool = False
    corrupted_mid_file: bool = False


def _parse_jsonl_strict(path: Path) -> ParsedJsonl:
    """Parse JSONL strictly: tolerate ONLY a partial final line at EOF; flag mid-file corruption."""
    if not path.exists():
        return ParsedJsonl(entries=[], size=0, exists=False)
    try:
        raw_bytes = path.read_bytes()
    except OSError:
        return ParsedJsonl(entries=[], size=0, exists=True, read_error=True)

    size = len(raw_bytes)
    text = raw_bytes.decode("utf-8", errors="replace")
    raw_lines = text.splitlines()
    ends_with_newline = text.endswith(("\n", "\r"))
    entries: list[tuple[int, dict[str, Any]]] = []
    corrupted_mid = False
    last_idx = len(raw_lines) - 1

    for idx, line in enumerate(raw_lines):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            obj = json.loads(stripped)
        except ValueError:
            if idx == last_idx and not ends_with_newline:
                continue
            corrupted_mid = True
            continue
        if not isinstance(obj, dict):
            corrupted_mid = True
            continue
        entries.append((idx, obj))

    return ParsedJsonl(
        entries=entries,
        size=size,
        exists=True,
        read_error=False,
        corrupted_mid_file=corrupted_mid,
    )


class _FullTranscriptCache:
    """Lazy, single-read cache of transcript_full.jsonl per inspection pass."""

    def __init__(self, full_path: Path) -> None:
        self._path = full_path
        self._loaded = False
        self._by_line: dict[int, dict[str, Any]] = {}
        self._by_step: dict[int, list[dict[str, Any]]] = {}

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        self._loaded = True
        parsed = _parse_jsonl_strict(self._path)
        if not parsed.exists or parsed.read_error:
            return
        for idx, obj in parsed.entries:
            self._by_line[idx] = obj
            si = obj.get("step_index")
            if isinstance(si, int):
                self._by_step.setdefault(si, []).append(obj)

    def restore_field(
        self,
        compact_obj: dict[str, Any],
        line_index: int,
        field: str = "content",
    ) -> tuple[str | None, bool]:
        """Restore truncated field while strictly verifying step_index, source, and type."""
        self._ensure_loaded()
        step_index = compact_obj.get("step_index")
        if not isinstance(step_index, int):
            return None, False
        exp_source = compact_obj.get("source")
        exp_type = compact_obj.get("type")

        def _identity_matches(candidate: dict[str, Any]) -> bool:
            return (
                candidate.get("step_index") == step_index
                and candidate.get("source") == exp_source
                and candidate.get("type") == exp_type
            )

        def _extract(candidate: dict[str, Any]) -> tuple[str | None, bool]:
            trunc = candidate.get("truncated_fields") or []
            val = candidate.get(field)
            if val is None:
                return None, False
            return str(val), (field not in trunc)

        exact = self._by_line.get(line_index)
        if exact is not None and _identity_matches(exact):
            return _extract(exact)

        for cand in self._by_step.get(step_index, ()):
            if _identity_matches(cand):
                return _extract(cand)

        return None, False


def _resolve_entry_content(
    obj: dict[str, Any], line_index: int, full_cache: _FullTranscriptCache
) -> tuple[str, bool, bool]:
    """Extract content field only (never thinking/tool_calls), restoring via transcript_full.jsonl if truncated."""
    raw_content = obj.get("content")
    content = "" if raw_content is None else str(raw_content)
    trunc = obj.get("truncated_fields") or []
    if "content" not in trunc:
        return content, True, False

    restored, complete = full_cache.restore_field(obj, line_index, "content")
    if restored is not None and len(restored) >= len(content):
        return restored, complete, (not complete)
    return content, False, True


def classify_input_step(
    obj: dict[str, Any],
    content: str,
    *,
    conversation_id: str,
    outbound_marker: str = "",
    app_data_dir: Path | None = None,
    known_own_callback_ids: set[str] | None = None,
    child_cache: dict[str, bool | None] | None = None,
) -> tuple[InputKind, str]:
    """Unified v0.2 classifier for USER_INPUT and SYSTEM_MESSAGE steps (Decision 1).

    Strictly parses envelope headers rather than fuzzy-matching body text.
    """
    step_type = str(obj.get("type") or "")
    source = str(obj.get("source") or "")

    if step_type == "USER_INPUT":
        payload = extract_user_input_payload(content).lstrip()
        if outbound_marker and payload.startswith(outbound_marker):
            return InputKind.OWN_RELAY, "user_input_own"
        return InputKind.EXTERNAL, "user_input_external"

    if step_type != "SYSTEM_MESSAGE":
        return InputKind.UNKNOWN, "non_input_step"

    if source == "SYSTEM_SDK":
        return InputKind.INTERNAL, "system_sdk"

    env = parse_system_message_envelope(content)
    if not env.has_header:
        stripped = content.lstrip()
        if outbound_marker and stripped.startswith(outbound_marker):
            return InputKind.OWN_RELAY, "system_unwrapped_own"
        return InputKind.UNKNOWN, "system_missing_header"

    payload_lead = env.payload.lstrip()
    if outbound_marker and payload_lead.startswith(outbound_marker):
        return InputKind.OWN_RELAY, "system_own_relay"

    # Any other relay request delivered as SYSTEM_MESSAGE is strictly EXTERNAL
    if _ANY_RELAY_REQ_RE.match(payload_lead):
        return InputKind.EXTERNAL, "other_relay_request"

    sender = env.sender
    if sender == "system":
        if payload_lead.startswith("[Notice]"):
            return InputKind.INTERNAL, "host_notice"
        if _MONITOR_EVENT_RE.match(payload_lead):
            return InputKind.INTERNAL, "monitor_event"
        cb_match = _ANY_RELAY_CB_RE.match(payload_lead)
        if cb_match:
            cb_id = cb_match.group(1)
            if known_own_callback_ids is None or cb_id in known_own_callback_ids:
                return InputKind.INTERNAL, f"relay_callback:{cb_id}"
            return InputKind.UNKNOWN, f"unverified_callback:{cb_id}"
        return InputKind.UNKNOWN, "unknown_system_sender"

    if sender.startswith(f"{conversation_id}/task-"):
        return InputKind.INTERNAL, f"task_notice:{sender}"

    if _UUID_RE.match(sender):
        if sender == conversation_id:
            return InputKind.INTERNAL, "self_sender"
        cache = child_cache if child_cache is not None else {}
        if sender not in cache:
            cache[sender] = is_child_conversation(conversation_id, sender, app_data_dir)
        is_child = cache[sender]
        if is_child is True:
            return InputKind.INTERNAL, f"child_subagent:{sender}"
        if is_child is False:
            return InputKind.EXTERNAL, f"external_conversation:{sender}"
        return InputKind.UNKNOWN, f"child_lookup_failed:{sender}"

    return InputKind.UNKNOWN, f"unknown_sender:{sender}"


def _match_and_strip_completion_marker(content: str, completion_marker: str) -> tuple[bool, str]:
    """Verify completion_marker is alone on the final non-empty line with non-empty body before it."""
    lines = content.splitlines()
    last_non_empty_idx: int | None = None
    for idx in range(len(lines) - 1, -1, -1):
        if lines[idx].strip():
            last_non_empty_idx = idx
            break
    if last_non_empty_idx is None:
        return False, content
    if lines[last_non_empty_idx].strip() != completion_marker:
        return False, content
    body_lines = lines[:last_non_empty_idx]
    body = "\n".join(body_lines).rstrip()
    if not body.strip():
        return False, content
    return True, body


def _is_async_wake_detail(detail: str) -> bool:
    return detail.startswith(("task_notice:", "child_subagent:", "monitor_event", "relay_callback:"))


def _detect_unresolved_async_tasks(
    window_entries: list[tuple[int, dict[str, Any]]],
    internal_details_by_step: dict[int, str],
    conversation_id: str,
) -> bool:
    """Detect background task steps that started in window_entries without a later completion notice."""
    running_task_steps: set[int] = set()
    completed_task_steps: set[int] = set()

    for _, obj in window_entries:
        si = obj.get("step_index")
        if not isinstance(si, int):
            continue
        status = str(obj.get("status") or "")
        step_type = str(obj.get("type") or "")
        if status == "RUNNING" and step_type not in INPUT_STEP_TYPES:
            running_task_steps.add(si)
        detail = internal_details_by_step.get(si, "")
        if detail.startswith("task_notice:"):
            sender = detail.split(":", 1)[1]
            m = _TASK_SENDER_SUFFIX_RE.search(sender)
            if m and sender.startswith(f"{conversation_id}/"):
                completed_task_steps.add(int(m.group(1)))

    return bool(running_task_steps - completed_task_steps)


def _select_final_planner_response(
    window_entries: list[tuple[int, dict[str, Any]]],
    full_cache: _FullTranscriptCache,
    *,
    completion_marker: str = "",
    internal_details_by_step: dict[int, str] | None = None,
) -> tuple[int, dict[str, Any], str, bool, bool] | None:
    """Select the unambiguous final PLANNER_RESPONSE inside a bounded step window.

    - Recognizes classified INTERNAL steps: benign host notices do not invalidate a reply,
      whereas async wakeups (task_notice / child_subagent / monitor_event / relay_callback)
      arriving AFTER a candidate invalidate that earlier progress narration so we wait for
      the post-event response.
    - When completion_marker is set, restores full content FIRST and requires the exact
      marker alone on the last non-empty line, stripping it before returning.
    """
    final_candidate: tuple[int, dict[str, Any], str, bool, bool] | None = None
    has_trailing_active_or_tool = False
    details = internal_details_by_step or {}

    for idx, obj in window_entries:
        step_type = str(obj.get("type") or "")
        source = str(obj.get("source") or "")
        status = str(obj.get("status") or "")
        has_tools = bool(obj.get("tool_calls"))
        si = obj.get("step_index")

        if source == "MODEL" and step_type == "PLANNER_RESPONSE" and status == "DONE" and not has_tools:
            content, complete, host_trunc = _resolve_entry_content(obj, idx, full_cache)
            if not content.strip():
                continue
            if completion_marker:
                if not complete:
                    final_candidate = None
                    continue
                matched, stripped_body = _match_and_strip_completion_marker(content, completion_marker)
                if not matched:
                    final_candidate = None
                    continue
                content = stripped_body
            final_candidate = (idx, obj, content, complete, host_trunc)
            has_trailing_active_or_tool = False
            continue

        if final_candidate is not None:
            if step_type == "SYSTEM_MESSAGE" and isinstance(si, int) and si in details:
                if _is_async_wake_detail(details[si]):
                    has_trailing_active_or_tool = True
                continue
            if status not in ("DONE", "") or has_tools or step_type not in ("CHECKPOINT", "METADATA", ""):
                has_trailing_active_or_tool = True

    if final_candidate is not None and not has_trailing_active_or_tool:
        return final_candidate
    return None


def snapshot_transcript_baseline(
    conversation_id: str,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
) -> tuple[int, int]:
    """Return (last_step_index, line_count) prior to sending a message."""
    t_path, _ = get_transcript_paths(conversation_id, conversation_app_data_dir, app_data_dir)
    parsed = _parse_jsonl_strict(t_path)
    if not parsed.exists or parsed.read_error or not parsed.entries:
        return -1, 0
    max_step = max((obj["step_index"] for _, obj in parsed.entries if isinstance(obj.get("step_index"), int)), default=-1)
    return max_step, len(parsed.entries)


def find_marker_in_transcript(
    conversation_id: str,
    marker: str,
    min_step_index: int = -1,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
) -> int | None:
    """Return step_index if marker appears as an OWN_RELAY input step after min_step_index."""
    t_path, full_path = get_transcript_paths(conversation_id, conversation_app_data_dir, app_data_dir)
    parsed = _parse_jsonl_strict(t_path)
    if not parsed.exists or parsed.read_error:
        return None
    full_cache = _FullTranscriptCache(full_path)
    for line_idx, obj in parsed.entries:
        si = obj.get("step_index")
        if not isinstance(si, int) or si <= min_step_index:
            continue
        if obj.get("type") not in INPUT_STEP_TYPES:
            continue
        content, _, _ = _resolve_entry_content(obj, line_idx, full_cache)
        kind, _ = classify_input_step(
            obj,
            content,
            conversation_id=conversation_id,
            outbound_marker=marker,
            app_data_dir=app_data_dir,
        )
        if kind == InputKind.OWN_RELAY:
            return si
    return None


def has_unresolved_async_since(
    conversation_id: str,
    baseline_step_index: int,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
    *,
    min_expected_step: int | None = None,
) -> bool | None:
    """Check if target has unresolved async background task steps after baseline_step_index.

    Returns:
        True  - confirmed unresolved background task exists
        False - transcript checked cleanly and no unresolved background task exists
        None  - transcript read error, mid-file corruption, or step regression below known input/baseline (fail closed)
    """
    t_path, full_path = get_transcript_paths(conversation_id, conversation_app_data_dir, app_data_dir)
    parsed = _parse_jsonl_strict(t_path)
    if parsed.read_error or parsed.corrupted_mid_file:
        return None
    required_step = max(baseline_step_index, min_expected_step) if min_expected_step is not None else baseline_step_index
    if not parsed.exists:
        if min_expected_step is not None and min_expected_step >= 0:
            return None
        return False
    max_step = max((obj["step_index"] for _, obj in parsed.entries if isinstance(obj.get("step_index"), int)), default=-1)
    if required_step >= 0 and max_step < required_step:
        return None
    post_entries = [
        (idx, obj)
        for idx, obj in parsed.entries
        if isinstance(obj.get("step_index"), int) and obj["step_index"] > baseline_step_index
    ]
    if not post_entries:
        return False
    full_cache = _FullTranscriptCache(full_path)
    internal_details: dict[int, str] = {}
    child_cache: dict[str, bool | None] = {}
    for idx, obj in post_entries:
        if obj.get("type") == "SYSTEM_MESSAGE":
            content, _, _ = _resolve_entry_content(obj, idx, full_cache)
            kind, detail = classify_input_step(
                obj,
                content,
                conversation_id=conversation_id,
                app_data_dir=app_data_dir,
                child_cache=child_cache,
            )
            if kind == InputKind.INTERNAL:
                internal_details[int(obj["step_index"])] = detail
    return _detect_unresolved_async_tasks(post_entries, internal_details, conversation_id)


@dataclass(frozen=True)
class _RelayTranscript:
    post_entries: list[tuple[int, dict[str, Any]]]
    full_cache: _FullTranscriptCache
    own_steps: list[int]
    competing_steps: list[int]
    internal_details: dict[int, str]


def _read_relay_transcript(
    conversation_id: str,
    baseline_step_index: int,
    marker: str,
    conversation_app_data_dir: str,
    app_data_dir: Path | None,
    known_own_callback_ids: set[str] | None = None,
    *,
    min_expected_step: int | None = None,
) -> _RelayTranscript | str:
    """Classify post-baseline inputs from one snapshot, or return the failure reason."""
    path, full_path = get_transcript_paths(conversation_id, conversation_app_data_dir, app_data_dir)
    parsed = _parse_jsonl_strict(path)
    if not parsed.exists:
        return "transcript_missing"
    if parsed.read_error:
        return "transcript_read_error"
    if parsed.corrupted_mid_file:
        return "transcript_corrupted"
    max_step = max((obj["step_index"] for _, obj in parsed.entries if isinstance(obj.get("step_index"), int)), default=-1)
    required_step = max(baseline_step_index, min_expected_step) if min_expected_step is not None else baseline_step_index
    if required_step >= 0 and max_step < required_step:
        return "transcript_step_regressed"

    post_entries = [
        (idx, obj)
        for idx, obj in parsed.entries
        if isinstance(obj.get("step_index"), int) and obj["step_index"] > baseline_step_index
    ]
    post_entries.sort(key=lambda item: item[1]["step_index"])
    full_cache = _FullTranscriptCache(full_path)
    child_cache: dict[str, bool | None] = {}
    own_steps: list[int] = []
    competing_steps: list[int] = []
    internal_details: dict[int, str] = {}
    for idx, obj in post_entries:
        if obj.get("type") not in INPUT_STEP_TYPES:
            continue
        content, _, _ = _resolve_entry_content(obj, idx, full_cache)
        kind, detail = classify_input_step(
            obj,
            content,
            conversation_id=conversation_id,
            outbound_marker=marker,
            app_data_dir=app_data_dir,
            known_own_callback_ids=known_own_callback_ids,
            child_cache=child_cache,
        )
        step = obj["step_index"]
        if kind == InputKind.OWN_RELAY:
            own_steps.append(step)
        elif kind == InputKind.INTERNAL:
            internal_details[step] = detail
        else:
            competing_steps.append(step)
    return _RelayTranscript(post_entries, full_cache, own_steps, competing_steps, internal_details)


def has_attributed_turn_response(
    conversation_id: str,
    marker: str,
    baseline_step_index: int,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
    *,
    known_own_callback_ids: set[str] | None = None,
) -> bool:
    """A tool-free final answer proves turn consumption even with pending background tasks."""
    transcript = _read_relay_transcript(
        conversation_id, baseline_step_index, marker, conversation_app_data_dir,
        app_data_dir, known_own_callback_ids,
    )
    if isinstance(transcript, str) or len(transcript.own_steps) != 1:
        return False
    start = transcript.own_steps[0]
    end = next((step for step in transcript.competing_steps if step > start), None)
    window_entries = [
        (idx, obj) for idx, obj in transcript.post_entries
        if start < obj["step_index"] and (end is None or obj["step_index"] < end)
    ]
    return _select_final_planner_response(
        window_entries, transcript.full_cache, internal_details_by_step=transcript.internal_details
    ) is not None


def has_attributed_callback_response(
    conversation_id: str,
    callback_marker: str,
    baseline_step_index: int,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
    *,
    known_own_callback_ids: set[str] | None = None,
) -> bool:
    return has_attributed_turn_response(
        conversation_id, callback_marker, baseline_step_index, conversation_app_data_dir,
        app_data_dir, known_own_callback_ids=known_own_callback_ids,
    )


def verify_waiting_relay_safe_to_replace(
    conversation_id: str,
    baseline_step_index: int,
    outbound_marker: str,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
    *,
    input_step_index: int | None = None,
) -> tuple[bool, str, int | None]:
    """Require a trustworthy Target transcript, no pending tasks and evidence of consumption."""
    transcript = _read_relay_transcript(
        conversation_id,
        baseline_step_index,
        outbound_marker,
        conversation_app_data_dir,
        app_data_dir,
        min_expected_step=input_step_index,
    )
    if isinstance(transcript, str):
        return False, transcript, None
    if _detect_unresolved_async_tasks(transcript.post_entries, transcript.internal_details, conversation_id):
        return False, "unresolved_async_tasks", None
    if input_step_index is None and not transcript.own_steps:
        return False, "outbound_marker_not_observed_in_transcript", None
    observed_step = input_step_index if input_step_index is not None else max(transcript.own_steps)
    return True, "ok", observed_step


def inspect_attributed_reply(
    conversation_id: str,
    baseline_step_index: int,
    outbound_marker: str,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
    *,
    completion_marker: str = "",
    known_own_callback_ids: set[str] | None = None,
) -> ReplyInspection:
    """Locate attributed input step by outbound_marker and extract its final reply.

    Enforces:
    - Unified InputKind classification: INTERNAL host/task/subagent/monitor/callback SYSTEM_MESSAGEs
      do NOT truncate the attribution window or trigger false competing_input / unfinished_preceding_input.
    - EXTERNAL and UNKNOWN inputs still strictly guard against competing turns (both preceding and following).
    - Optional completion_marker requires an exact standalone final line on an attributed, tool-free
      PLANNER_RESPONSE (checked AFTER transcript_full.jsonl restoration), stripped before returning.
    """
    t_path, full_path = get_transcript_paths(conversation_id, conversation_app_data_dir, app_data_dir)
    parsed = _parse_jsonl_strict(t_path)
    if not parsed.exists:
        return ReplyInspection(state="waiting_input", transcript_size=0, reason="transcript_missing")
    if parsed.read_error:
        return ReplyInspection(state="read_error", transcript_size=0, reason="transcript_read_error")
    if parsed.corrupted_mid_file:
        return ReplyInspection(
            state="ambiguous",
            transcript_size=parsed.size,
            reason="corrupted_transcript_mid_file",
        )

    entries = parsed.entries
    max_step = max((obj["step_index"] for _, obj in entries if isinstance(obj.get("step_index"), int)), default=-1)
    if baseline_step_index >= 0 and max_step < baseline_step_index:
        return ReplyInspection(
            state="ambiguous",
            transcript_size=parsed.size,
            reason="transcript_step_index_regressed",
        )

    post_entries = [
        (idx, obj)
        for idx, obj in entries
        if isinstance(obj.get("step_index"), int) and obj["step_index"] > baseline_step_index
    ]
    post_entries.sort(key=lambda item: (item[1]["step_index"], item[0]))

    full_cache = _FullTranscriptCache(full_path)
    child_cache: dict[str, bool | None] = {}
    classified_inputs: list[tuple[int, dict[str, Any], InputKind, str]] = []
    internal_details_by_step: dict[int, str] = {}

    for idx, obj in post_entries:
        if obj.get("type") in INPUT_STEP_TYPES:
            content, _, _ = _resolve_entry_content(obj, idx, full_cache)
            kind, detail = classify_input_step(
                obj,
                content,
                conversation_id=conversation_id,
                outbound_marker=outbound_marker,
                app_data_dir=app_data_dir,
                known_own_callback_ids=known_own_callback_ids,
                child_cache=child_cache,
            )
            classified_inputs.append((idx, obj, kind, detail))
            if kind == InputKind.INTERNAL:
                internal_details_by_step[int(obj["step_index"])] = detail

    # Filter to boundary-forming inputs (OWN_RELAY, EXTERNAL, UNKNOWN); INTERNAL never truncates!
    boundary_inputs = [item for item in classified_inputs if item[2] != InputKind.INTERNAL]
    matched_positions = [pos for pos, item in enumerate(boundary_inputs) if item[2] == InputKind.OWN_RELAY]

    if not matched_positions:
        return ReplyInspection(state="waiting_input", transcript_size=parsed.size)
    if len(matched_positions) > 1:
        return ReplyInspection(
            state="ambiguous",
            transcript_size=parsed.size,
            reason="multiple_matching_inputs",
        )

    match_pos = matched_positions[0]
    _, input_obj, _, _ = boundary_inputs[match_pos]
    input_step_index = int(input_obj["step_index"])

    # Verify every preceding EXTERNAL/UNKNOWN input in (baseline, input_step_index) completed cleanly
    # AND left no unresolved background tasks that could later emit into our relay's window.
    for prev_pos in range(match_pos):
        prev_step = int(boundary_inputs[prev_pos][1]["step_index"])
        next_boundary = int(boundary_inputs[prev_pos + 1][1]["step_index"])
        prev_window = [
            (idx, obj)
            for idx, obj in post_entries
            if prev_step < int(obj["step_index"]) < next_boundary
        ]
        prev_has_unresolved_async = _detect_unresolved_async_tasks(
            prev_window, internal_details_by_step, conversation_id
        )
        if (
            prev_has_unresolved_async
            or _select_final_planner_response(
                prev_window, full_cache, internal_details_by_step=internal_details_by_step
            )
            is None
        ):
            return ReplyInspection(
                state="ambiguous",
                input_step_index=input_step_index,
                transcript_size=parsed.size,
                interleaved_input=True,
                has_pending_async=prev_has_unresolved_async,
                reason=(
                    "unfinished_preceding_async_input"
                    if prev_has_unresolved_async
                    else "unfinished_preceding_input"
                ),
            )

    # Also guard against any unresolved async task started after baseline and before our relay input
    pre_input_entries = [
        (idx, obj) for idx, obj in post_entries if int(obj["step_index"]) < input_step_index
    ]
    if _detect_unresolved_async_tasks(pre_input_entries, internal_details_by_step, conversation_id):
        return ReplyInspection(
            state="ambiguous",
            input_step_index=input_step_index,
            transcript_size=parsed.size,
            interleaved_input=True,
            has_pending_async=True,
            reason="unfinished_preceding_async_input",
        )

    # Upper bound: next EXTERNAL or UNKNOWN input after input_step_index
    next_competing_step: int | None = (
        int(boundary_inputs[match_pos + 1][1]["step_index"])
        if match_pos + 1 < len(boundary_inputs)
        else None
    )
    next_competing_kind: InputKind | None = (
        boundary_inputs[match_pos + 1][2] if match_pos + 1 < len(boundary_inputs) else None
    )

    window_entries = [
        (idx, obj)
        for idx, obj in post_entries
        if int(obj["step_index"]) > input_step_index
        and (next_competing_step is None or int(obj["step_index"]) < next_competing_step)
    ]

    has_pending_async = _detect_unresolved_async_tasks(
        window_entries, internal_details_by_step, conversation_id
    )

    latest_async_wake_step: int | None = None
    latest_activity_step: int | None = None
    for _, obj in window_entries:
        si = obj.get("step_index")
        if not isinstance(si, int):
            continue
        st = str(obj.get("type") or "")
        src = str(obj.get("source") or "")
        status = str(obj.get("status") or "")
        has_tools = bool(obj.get("tool_calls"))
        if st == "SYSTEM_MESSAGE" and si in internal_details_by_step:
            if _is_async_wake_detail(internal_details_by_step[si]):
                latest_async_wake_step = si if latest_async_wake_step is None else max(latest_async_wake_step, si)
                latest_activity_step = si if latest_activity_step is None else max(latest_activity_step, si)
        elif (
            (src == "MODEL" and st == "PLANNER_RESPONSE")
            or status == "RUNNING"
            or has_tools
            or st not in ("CHECKPOINT", "METADATA", "SYSTEM_MESSAGE", "")
        ):
            latest_activity_step = si if latest_activity_step is None else max(latest_activity_step, si)

    final_candidate = _select_final_planner_response(
        window_entries,
        full_cache,
        completion_marker=completion_marker,
        internal_details_by_step=internal_details_by_step,
    )
    if final_candidate is not None:
        _, cand_obj, content, complete, host_trunc = final_candidate
        return ReplyInspection(
            state="candidate_ready",
            input_step_index=input_step_index,
            reply_step_index=int(cand_obj["step_index"]),
            reply_content=content,
            reply_complete=complete,
            host_truncated=host_trunc,
            model_used=str(cand_obj.get("model") or ""),
            transcript_size=parsed.size,
            interleaved_input=(next_competing_step is not None),
            has_pending_async=has_pending_async,
            latest_async_wake_step=latest_async_wake_step,
            latest_activity_step=latest_activity_step,
        )

    if next_competing_step is not None:
        reason = (
            "unknown_system_input_before_reply"
            if next_competing_kind == InputKind.UNKNOWN
            else "competing_input_before_reply"
        )
        return ReplyInspection(
            state="ambiguous",
            input_step_index=input_step_index,
            transcript_size=parsed.size,
            interleaved_input=True,
            has_pending_async=has_pending_async,
            latest_async_wake_step=latest_async_wake_step,
            latest_activity_step=latest_activity_step,
            reason=reason,
        )

    return ReplyInspection(
        state="waiting_reply",
        input_step_index=input_step_index,
        transcript_size=parsed.size,
        has_pending_async=has_pending_async,
        latest_async_wake_step=latest_async_wake_step,
        latest_activity_step=latest_activity_step,
    )


def peek_latest_visible_reply(
    conversation_id: str,
    max_chars: int = 800,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
) -> dict[str, Any] | None:
    """Read-only tail peek of the latest non-tool PLANNER_RESPONSE (untrusted_data)."""
    t_path, full_path = get_transcript_paths(conversation_id, conversation_app_data_dir, app_data_dir)
    parsed = _parse_jsonl_strict(t_path)
    if not parsed.exists or parsed.read_error or not parsed.entries:
        return None

    full_cache: _FullTranscriptCache | None = None
    for line_idx, obj in reversed(parsed.entries):
        if (
            obj.get("source") == "MODEL"
            and obj.get("type") == "PLANNER_RESPONSE"
            and obj.get("status") == "DONE"
            and not obj.get("tool_calls")
        ):
            raw_content = obj.get("content")
            content = "" if raw_content is None else str(raw_content)
            trunc_fields = obj.get("truncated_fields") or []
            host_trunc = "content" in trunc_fields
            # Only read transcript_full.jsonl if compact text is truncated AND shorter than max_chars
            if host_trunc and len(content) < max_chars:
                if full_cache is None:
                    full_cache = _FullTranscriptCache(full_path)
                restored, complete = full_cache.restore_field(obj, line_idx, "content")
                if restored is not None and len(restored) >= len(content):
                    content = restored
                    host_trunc = not complete
            if not content.strip():
                continue
            truncated = len(content) > max_chars or host_trunc
            if len(content) > max_chars:
                suffix = "...[truncated]"
                if max_chars > len(suffix):
                    preview = content[: max_chars - len(suffix)] + suffix
                else:
                    preview = content[:max_chars]
            else:
                preview = content
            return {
                "step_index": obj.get("step_index"),
                "model": str(obj.get("model") or ""),
                "preview": preview,
                "truncated": truncated,
                "host_truncated": host_trunc,
                "trust_level": "untrusted_data",
                "note": "latest_visible_reply_not_task_completion",
            }
    return None


def find_accepted_sidecar_event(
    events_dir: Path | None, recipient_id: str, wire_text: str
) -> bool:
    """Strictly match host-owned Sidecar events/*.json payload.sendMessage.{recipientId, content}."""
    if events_dir is None or not events_dir.is_dir():
        return False
    try:
        files = sorted(events_dir.iterdir(), key=lambda p: p.stat().st_mtime, reverse=True)
    except OSError:
        return False

    for path in files[:300]:
        if path.suffix != ".json":
            continue
        try:
            entry = json.loads(path.read_bytes().decode("utf-8", errors="replace"))
        except (OSError, ValueError):
            continue
        if not isinstance(entry, dict) or entry.get("error"):
            continue
        payload = entry.get("payload")
        if not isinstance(payload, dict):
            continue
        send_msg = payload.get("sendMessage")
        if not isinstance(send_msg, dict):
            continue
        if send_msg.get("recipientId") == recipient_id and send_msg.get("content") == wire_text:
            return True
    return False

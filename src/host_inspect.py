"""Read-only inspection of Antigravity host DB, transcripts, and sidecar event logs."""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from typing import Any

from config import get_app_data_dir, get_brain_dir, get_summaries_db_path


IDLE_STATUS = "CASCADE_RUN_STATUS_IDLE"
RUNNING_STATUS = "CASCADE_RUN_STATUS_RUNNING"
INPUT_STEP_TYPES = frozenset({"USER_INPUT", "SYSTEM_MESSAGE"})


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
    """Distinguishes found vs not_found vs transient read_error (P0-4)."""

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
            # Always query archived IDs so the archived flag is accurate even when include_archived=True (P2-3)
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
    """Parse JSONL strictly: tolerate ONLY a partial final line at EOF; flag mid-file corruption (P1-4)."""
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
            # Tolerate ONLY an incomplete trailing line at EOF (no trailing newline or very last line)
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
    """Lazy, single-read cache of transcript_full.jsonl per inspection pass (P2-2)."""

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
        """Restore truncated field while strictly verifying step_index, source, and type (P1-4)."""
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


def _select_final_planner_response(
    window_entries: list[tuple[int, dict[str, Any]]],
    full_cache: _FullTranscriptCache,
) -> tuple[int, dict[str, Any], str, bool, bool] | None:
    """Select the unambiguous final PLANNER_RESPONSE inside a bounded step window."""
    final_candidate: tuple[int, dict[str, Any], str, bool, bool] | None = None
    has_trailing_active_or_tool = False

    for idx, obj in window_entries:
        step_type = str(obj.get("type") or "")
        source = str(obj.get("source") or "")
        status = str(obj.get("status") or "")
        has_tools = bool(obj.get("tool_calls"))

        if source == "MODEL" and step_type == "PLANNER_RESPONSE" and status == "DONE" and not has_tools:
            content, complete, host_trunc = _resolve_entry_content(obj, idx, full_cache)
            if content.strip():
                final_candidate = (idx, obj, content, complete, host_trunc)
                has_trailing_active_or_tool = False
                continue

        if final_candidate is not None:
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
    """Return step_index if marker appears in an input step after min_step_index."""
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
        if marker in content:
            return si
    return None


def inspect_attributed_reply(
    conversation_id: str,
    baseline_step_index: int,
    outbound_marker: str,
    conversation_app_data_dir: str = "",
    app_data_dir: Path | None = None,
) -> ReplyInspection:
    """Locate attributed input step by outbound_marker and extract its final reply.

    Enforces:
    - P0-1: Checks BOTH preceding unfinished competing inputs (baseline..input_step) AND
      following competing inputs before reply; marks ambiguous on any overlap.
    - P0-4 & P1-4: Strict final PLANNER_RESPONSE filter, mid-file JSONL corruption rejection,
      and identity-verified transcript_full.jsonl restoration.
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
    input_steps: list[tuple[int, dict[str, Any], bool]] = []
    for idx, obj in post_entries:
        if obj.get("type") in INPUT_STEP_TYPES:
            content, _, _ = _resolve_entry_content(obj, idx, full_cache)
            matched = outbound_marker in content
            input_steps.append((idx, obj, matched))

    matched_indices = [pos for pos, (_, _, m) in enumerate(input_steps) if m]
    if not matched_indices:
        return ReplyInspection(state="waiting_input", transcript_size=parsed.size)
    if len(matched_indices) > 1:
        return ReplyInspection(
            state="ambiguous",
            transcript_size=parsed.size,
            reason="multiple_matching_inputs",
        )

    match_pos = matched_indices[0]
    _, input_obj, _ = input_steps[match_pos]
    input_step_index = int(input_obj["step_index"])

    # P0-1 fix: verify EVERY preceding independent input in (baseline_step_index, input_step_index)
    # already had its own completed final PLANNER_RESPONSE before our input arrived!
    for prev_pos in range(match_pos):
        prev_step = int(input_steps[prev_pos][1]["step_index"])
        next_boundary = int(input_steps[prev_pos + 1][1]["step_index"])
        prev_window = [
            (idx, obj)
            for idx, obj in post_entries
            if prev_step < int(obj["step_index"]) < next_boundary
        ]
        if _select_final_planner_response(prev_window, full_cache) is None:
            return ReplyInspection(
                state="ambiguous",
                input_step_index=input_step_index,
                transcript_size=parsed.size,
                interleaved_input=True,
                reason="unfinished_preceding_input",
            )

    # Upper bound: next independent input step after input_step_index (if any)
    next_input_step: int | None = (
        int(input_steps[match_pos + 1][1]["step_index"])
        if match_pos + 1 < len(input_steps)
        else None
    )

    window_entries = [
        (idx, obj)
        for idx, obj in post_entries
        if int(obj["step_index"]) > input_step_index
        and (next_input_step is None or int(obj["step_index"]) < next_input_step)
    ]

    final_candidate = _select_final_planner_response(window_entries, full_cache)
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
            interleaved_input=(next_input_step is not None),
        )

    if next_input_step is not None:
        return ReplyInspection(
            state="ambiguous",
            input_step_index=input_step_index,
            transcript_size=parsed.size,
            interleaved_input=True,
            reason="competing_input_before_reply",
        )

    return ReplyInspection(
        state="waiting_reply",
        input_step_index=input_step_index,
        transcript_size=parsed.size,
    )


def find_accepted_sidecar_event(
    events_dir: Path | None, recipient_id: str, wire_text: str
) -> bool:
    """Strictly match host-owned Sidecar events/*.json payload.sendMessage.{recipientId, content} (P1-1)."""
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

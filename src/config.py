"""Shared paths, constants, and native agentapi resolution for agy-chat-control."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import re
import shutil
import subprocess


PLUGIN_NAME = "agy-chat-control"
SERVER_VERSION = "0.2.1"
SIDECAR_NAME = "control"

# Tunable operational constants
POLL_INTERVAL_SEC = 0.5
HEARTBEAT_INTERVAL_SEC = 10.0
HEARTBEAT_STALE_SEC = 35.0
IDLE_DEBOUNCE_SEND_SEC = 0.75
IDLE_DEBOUNCE_REPLY_SEC = 1.0
NO_REPLY_IDLE_GRACE_SEC = 3.0
OCCUPANCY_RELEASE_IDLE_SEC = 1.0
OCCUPANCY_DRAIN_FALLBACK_SEC = 60.0
RECOVERY_GRACE_SEC = 60.0
CLI_TIMEOUT_SEC = 60.0

DEFAULT_TIMEOUT_SEC = 600
MIN_TIMEOUT_SEC = 15
MAX_TIMEOUT_SEC = 3600

DEFAULT_QUEUE_TIMEOUT_SEC = 1800
MIN_QUEUE_TIMEOUT_SEC = 30
MAX_QUEUE_TIMEOUT_SEC = 7200

DEFAULT_CALLBACK_TIMEOUT_SEC = 1800
MIN_CALLBACK_TIMEOUT_SEC = 30
MAX_CALLBACK_TIMEOUT_SEC = 7200

MIN_IDLE_GRACE_SEC = 1
MAX_IDLE_GRACE_SEC = 300

DEFAULT_REPLY_MAX_CHARS = 4000
MAX_REPLY_MAX_CHARS = 20000
MIN_REPLY_MAX_CHARS = 200

PEEK_MAX_CONVERSATIONS = 30
PEEK_DEFAULT_REPLY_CHARS = 800
PEEK_MIN_REPLY_CHARS = 100
PEEK_MAX_REPLY_CHARS = 2000
PEEK_TOTAL_CHARS_BUDGET = 24000

DEFAULT_MAX_HOPS = 2
RATE_LIMIT_WINDOW_SEC = 300
RATE_LIMIT_MAX_SENDS = 10

# Conservative cap well below Windows CreateProcessW 32,767 UTF-16 code-unit limit.
MAX_CMDLINE_UTF16 = 24000

_BAT_EXE_RE = re.compile(r'"([^"]+\.exe)"\s+agentapi\b', re.IGNORECASE)
_BAT_UNQUOTED_EXE_RE = re.compile(r'([^\s"]+\.exe)\s+agentapi\b', re.IGNORECASE)


@dataclass(frozen=True)
class AgentApiCommand:
    """Resolved native executable and fixed prefix arguments for agentapi."""

    exe: str
    prefix: tuple[str, ...] = ()

    def build_argv(self, *args: str) -> list[str]:
        return [self.exe, *self.prefix, *args]


def _env_int(name: str, default: int, minimum: int = 1, maximum: int | None = None) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        val = max(minimum, int(raw))
        return min(maximum, val) if maximum is not None else val
    except ValueError:
        return default


def get_max_hops() -> int:
    return _env_int("AGY_CHAT_CONTROL_MAX_HOPS", DEFAULT_MAX_HOPS, minimum=1)


def get_queue_timeout_sec() -> int:
    return _env_int(
        "AGY_CHAT_CONTROL_QUEUE_TIMEOUT_SEC",
        DEFAULT_QUEUE_TIMEOUT_SEC,
        minimum=MIN_QUEUE_TIMEOUT_SEC,
        maximum=MAX_QUEUE_TIMEOUT_SEC,
    )


def get_callback_timeout_sec() -> int:
    return _env_int(
        "AGY_CHAT_CONTROL_CALLBACK_TIMEOUT_SEC",
        DEFAULT_CALLBACK_TIMEOUT_SEC,
        minimum=MIN_CALLBACK_TIMEOUT_SEC,
        maximum=MAX_CALLBACK_TIMEOUT_SEC,
    )


def get_rate_limit_window_sec() -> int:
    return _env_int("AGY_CHAT_CONTROL_RATE_LIMIT_WINDOW_SEC", RATE_LIMIT_WINDOW_SEC, minimum=10)


def get_rate_limit_max_sends() -> int:
    return _env_int("AGY_CHAT_CONTROL_RATE_LIMIT_MAX_SENDS", RATE_LIMIT_MAX_SENDS, minimum=1)


def get_app_data_dir() -> Path:
    override = os.environ.get("ANTIGRAVITY_APP_DATA_DIR", "").strip()
    if override:
        return Path(override)
    return Path.home() / ".gemini" / "antigravity"


def get_data_dir() -> Path:
    override = os.environ.get("AGY_CHAT_CONTROL_DATA_DIR", "").strip()
    if override:
        return Path(override)
    return get_app_data_dir() / PLUGIN_NAME


def get_db_path(data_dir: Path | None = None) -> Path:
    return (data_dir or get_data_dir()) / "relay.db"


def get_replies_dir(data_dir: Path | None = None) -> Path:
    return (data_dir or get_data_dir()) / "replies"


def get_lock_path(data_dir: Path | None = None) -> Path:
    return (data_dir or get_data_dir()) / ".control-daemon.lock"


def get_summaries_db_path(app_data_dir: Path | None = None) -> Path:
    return (app_data_dir or get_app_data_dir()) / "conversation_summaries.db"


def get_brain_dir(app_data_dir: Path | None = None) -> Path:
    return (app_data_dir or get_app_data_dir()) / "brain"


def get_sidecar_events_dir() -> Path | None:
    exec_data = os.environ.get("ANTIGRAVITY_EXECUTABLE_DATA_DIR", "").strip()
    if not exec_data:
        return None
    path = Path(exec_data)
    if not path.is_absolute():
        return None
    return path.parent / "events"


def _is_batch_file(path_str: str) -> bool:
    return Path(path_str).suffix.lower() in (".bat", ".cmd")


def _extract_native_from_batch(batch_path: Path) -> AgentApiCommand | None:
    try:
        text = batch_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    for regex in (_BAT_EXE_RE, _BAT_UNQUOTED_EXE_RE):
        match = regex.search(text)
        if match:
            candidate = Path(match.group(1))
            if candidate.is_file() and not _is_batch_file(str(candidate)):
                return AgentApiCommand(exe=str(candidate), prefix=("agentapi",))
    return None


def resolve_native_agentapi() -> AgentApiCommand | None:
    """Resolve the native agentapi executable, avoiding Windows .bat/cmd.exe wrappers.

    Never falls back to a .bat/.cmd wrapper.
    """
    env_exe = os.environ.get("ANTIGRAVITY_AGENTAPI_EXE", "").strip()
    if env_exe:
        p = Path(env_exe)
        if p.is_file() and not _is_batch_file(str(p)):
            prefix = ("agentapi",) if "language_server" in p.name.lower() else ()
            return AgentApiCommand(exe=str(p), prefix=prefix)

    which_path = shutil.which("agentapi")
    if which_path:
        p = Path(which_path)
        if _is_batch_file(which_path):
            extracted = _extract_native_from_batch(p)
            if extracted is not None:
                return extracted
        elif p.is_file():
            prefix = ("agentapi",) if "language_server" in p.name.lower() else ()
            return AgentApiCommand(exe=str(p), prefix=prefix)

    default_bat = get_app_data_dir() / "bin" / "agentapi.bat"
    if default_bat.is_file():
        extracted = _extract_native_from_batch(default_bat)
        if extracted is not None:
            return extracted

    return None


def estimate_cmdline_utf16_len(argv: list[str]) -> int:
    """Estimate Windows CreateProcessW command line length in UTF-16 code units (incl. NUL)."""
    cmdline = subprocess.list2cmdline(argv)
    return (len(cmdline.encode("utf-16-le")) // 2) + 1


def check_cmdline_length(argv: list[str], limit: int = MAX_CMDLINE_UTF16) -> tuple[bool, int]:
    length = estimate_cmdline_utf16_len(argv)
    return (length <= limit, length)

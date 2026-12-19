"""Sync agy-chat-control plugin from workspace to ~/.gemini/config/plugins/agy-chat-control/."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
import sys


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DEST = Path.home() / ".gemini" / "config" / "plugins" / "agy-chat-control"

SYNC_ITEMS = (
    "plugin.json",
    "mcp_config.json",
    "assets",
    "sidecars",
    "skills",
    "src",
)


def _sync_dir_inplace(src_dir: Path, dst_dir: Path, dry_run: bool) -> tuple[list[str], list[str], list[str]]:
    """Copy files in place without removing directories (safe when Windows holds CWD on sidecars/control)."""
    copied: list[str] = []
    removed: list[str] = []
    errors: list[str] = []
    expected_rel: set[Path] = set()

    for p in sorted(src_dir.rglob("*")):
        if "__pycache__" in p.parts or p.name.endswith((".pyc", ".pyo")):
            continue
        rel = p.relative_to(src_dir)
        if p.is_file():
            expected_rel.add(rel)
            target = dst_dir / rel
            if not dry_run:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(p, target)
            copied.append(str(p.relative_to(REPO_ROOT)))

    if dst_dir.is_dir():
        for existing in sorted(dst_dir.rglob("*")):
            if "__pycache__" in existing.parts:
                continue
            if existing.is_file() and existing.relative_to(dst_dir) not in expected_rel:
                rel_display = str(existing.relative_to(dst_dir.parent))
                if dry_run:
                    removed.append(rel_display)
                else:
                    try:
                        existing.unlink()
                        removed.append(rel_display)
                    except OSError as exc:
                        errors.append(f"Failed to remove stale file {existing}: {exc}")
    return copied, removed, errors


def sync_plugin(dest: Path, python_exe: str, dry_run: bool = False) -> tuple[list[str], list[str], list[str]]:
    copied: list[str] = []
    removed: list[str] = []
    errors: list[str] = []
    if not dry_run:
        dest.mkdir(parents=True, exist_ok=True)

    for rel in SYNC_ITEMS:
        src_path = REPO_ROOT / rel
        dst_path = dest / rel
        if not src_path.exists():
            raise FileNotFoundError(f"Missing required plugin asset: {src_path}")

        if src_path.is_dir():
            c, r, e = _sync_dir_inplace(src_path, dst_path, dry_run=dry_run)
            copied.extend(c)
            removed.extend(r)
            errors.extend(e)
        else:
            if not dry_run:
                dst_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src_path, dst_path)
            copied.append(rel)

    mcp_cfg_path = dest / "mcp_config.json"
    sidecar_cfg_path = dest / "sidecars" / "control" / "sidecar.json"

    if not dry_run:
        mcp_cfg = json.loads(mcp_cfg_path.read_text(encoding="utf-8"))
        mcp_cfg["mcpServers"]["control"]["command"] = python_exe
        mcp_cfg_path.write_text(json.dumps(mcp_cfg, indent=2) + "\n", encoding="utf-8")

        sc_cfg = json.loads(sidecar_cfg_path.read_text(encoding="utf-8"))
        sc_cfg["command"] = python_exe
        sidecar_cfg_path.write_text(json.dumps(sc_cfg, indent=2) + "\n", encoding="utf-8")

        for jf in (dest / "plugin.json", mcp_cfg_path, sidecar_cfg_path):
            json.loads(jf.read_text(encoding="utf-8"))

    return copied, removed, errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync agy-chat-control plugin to Antigravity global plugins folder.")
    parser.add_argument("--dest", type=Path, default=DEFAULT_DEST, help="Destination plugin directory.")
    parser.add_argument("--python", default=sys.executable, help="Absolute Python executable to stamp into configs.")
    parser.add_argument("--dry-run", action="store_true", help="Preview files to copy/remove without modifying destination.")
    args = parser.parse_args()

    py_path = Path(args.python)
    if not py_path.is_file():
        sys.stderr.write(f"Python executable does not exist: {py_path}\n")
        return 1

    copied, removed, errors = sync_plugin(args.dest, str(py_path), dry_run=args.dry_run)
    action = "Would sync" if args.dry_run else "Synced"
    print(f"{action} {len(copied)} files -> {args.dest}")
    print(f"Python executable: {py_path}")
    for item in copied:
        print(f"  + {item}")
    if removed:
        rem_label = "Would remove stale files" if args.dry_run else "Removed stale files"
        print(f"{rem_label} ({len(removed)}):")
        for item in removed:
            print(f"  - {item}")
    if errors:
        for err in errors:
            sys.stderr.write(err + "\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

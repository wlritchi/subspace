# vim: filetype=python
"""Find the session that Claude Code moved to this session.

`/background` and the agents view move a conversation to a new process with a
new session id. Claude Code records the move in two places:

- It appends a row to the old session's transcript:
  ``{"type": "continued-in", "sessionId": OLD, "continuedInSessionId": NEW}``.
  All tested builds (2.1.301, 2.1.337, 2.1.346) do this.
- From 2.1.346, the new job's ``state.json`` (in ``$CLAUDE_JOB_DIR``) has
  ``movedFromSessionId``.

The relay of the new process uses this to ask the server to move the old
session's state to the new id (see docs/specs/2026-12-15-session-move.md).

stdlib only.
"""

import json
import os
import re
from collections.abc import Iterator
from pathlib import Path

# The part of a transcript that is read, from its end. The row is appended at
# the move, so it is near the end unless the old process wrote much more after.
_TAIL_BYTES = 256 * 1024


def config_dir() -> Path:
    """Claude Code's configuration directory."""
    override = os.environ.get("CLAUDE_CONFIG_DIR")
    return Path(override) if override else Path.home() / ".claude"


def project_slug(cwd: str) -> str:
    """The name of the transcript directory of ``cwd`` under ``projects/``."""
    return re.sub(r"[^A-Za-z0-9]", "-", cwd)


def from_job_state(job_dir: str | None, session_id: str) -> str | None:
    """The ``movedFromSessionId`` in the job's state, if the job is for
    ``session_id``."""
    if not job_dir:
        return None
    try:
        data = json.loads((Path(job_dir) / "state.json").read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    if data.get("sessionId") not in (None, session_id):
        return None
    moved = data.get("movedFromSessionId")
    if isinstance(moved, str) and moved and moved != session_id:
        return moved
    return None


def _candidates(projects: Path, cwd: str, since: float) -> Iterator[Path]:
    """Transcripts changed at or after ``since``: those of ``cwd`` first, then
    those of all other projects."""
    own = projects / project_slug(cwd)
    dirs = [own]
    try:
        dirs += sorted(p for p in projects.iterdir() if p.is_dir() and p != own)
    except OSError:
        pass
    for directory in dirs:
        try:
            entries = list(os.scandir(directory))
        except OSError:
            continue
        for entry in entries:
            if not entry.name.endswith(".jsonl"):
                continue
            try:
                if entry.stat().st_mtime >= since:
                    yield Path(entry.path)
            except OSError:
                continue


def _tail_rows(path: Path) -> list[str]:
    try:
        with path.open("rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - _TAIL_BYTES))
            data = f.read()
    except OSError:
        return []
    lines = data.decode(errors="replace").splitlines()
    if size > _TAIL_BYTES and lines:
        lines = lines[1:]  # the first line is cut
    return lines


def from_transcripts(
    session_id: str, *, cwd: str, since: float, projects: Path | None = None
) -> str | None:
    """The session whose transcript has a ``continued-in`` row for
    ``session_id``. Only transcripts changed at or after ``since`` are read."""
    projects = projects if projects is not None else config_dir() / "projects"
    for path in _candidates(projects, cwd, since):
        if path.stem == session_id:
            continue
        for line in reversed(_tail_rows(path)):
            if '"continued-in"' not in line or session_id not in line:
                continue
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if (
                isinstance(row, dict)
                and row.get("type") == "continued-in"
                and row.get("continuedInSessionId") == session_id
            ):
                old = row.get("sessionId")
                if isinstance(old, str) and old and old != session_id:
                    return old
    return None


def moved_from(session_id: str, *, cwd: str, since: float) -> str | None:
    """The session id that Claude Code moved to ``session_id``, or None."""
    return from_job_state(
        os.environ.get("CLAUDE_JOB_DIR"), session_id
    ) or from_transcripts(session_id, cwd=cwd, since=since)

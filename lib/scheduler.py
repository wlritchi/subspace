# vim: filetype=python
"""Persistent store of scheduled callback notifications, keyed by session key.

Proof-of-concept persistence for scheduled callbacks. Each scheduled
callback is a small JSON file under a per-session directory, so the schedule
survives across restarts. The store is owned by the persistent subspace
server (see ../server/subspace-server.py); it schedules callbacks on behalf
of relays, delivers due ones over the WebSocket, and deletes them on ack.

The store location is fixed (not derived from CLAUDE_PLUGIN_DATA) so the server
finds the same files whether launched from a plugin context or from a bare
systemd --user unit. Override with SUBSPACE_DATA_DIR.

stdlib only.
"""

import json
import os
import re
import shutil
import time
import uuid
from pathlib import Path

import settings
import storage


# uuid4().hex, as schedule() makes it.
_CALLBACK_ID_RE = re.compile(r"^[0-9a-f]{32}\Z")


def store_dir() -> Path:
    """Root directory for persisted callbacks (survives across sessions)."""
    return settings.data_dir() / "scheduled"


def _session_dir(session_id: str) -> Path:
    return store_dir() / storage.key_filename(session_id)


def schedule(
    session_id: str,
    due_at: float,
    *,
    kind: str = "scheduled",
    content: str | None = None,
) -> str:
    """Persist a callback for `session_id` due at epoch `due_at`; return its id."""
    callback_id = uuid.uuid4().hex
    directory = _session_dir(session_id)
    directory.mkdir(parents=True, exist_ok=True)

    entry: dict[str, object] = {
        "id": callback_id,
        "session_id": session_id,
        "created_at": time.time(),
        "due_at": due_at,
        "kind": kind,
    }
    if content:
        entry["content"] = content

    path = directory / f"{callback_id}.json"
    tmp = path.with_name(f".{callback_id}.json.tmp")
    tmp.write_text(json.dumps(entry))
    os.replace(tmp, path)
    return callback_id


def pending(session_id: str) -> list[dict]:
    """All persisted callbacks for `session_id`, oldest file first."""
    directory = _session_dir(session_id)
    if not directory.is_dir():
        return []
    entries: list[dict] = []
    for path in sorted(directory.glob("*.json")):
        try:
            entries.append(json.loads(path.read_text()))
        except (OSError, ValueError):
            continue
    return entries


def due_callbacks(session_id: str, now: float) -> list[dict]:
    """Callbacks for `session_id` whose due time has passed."""
    return [e for e in pending(session_id) if float(e.get("due_at", 0)) <= now]


def delete(session_id: str, callback_id: str) -> None:
    """Remove a callback once acknowledged (callbacks are one-shot).

    ``callback_id`` comes from the client's ack, so only an id of the form that
    ``schedule`` makes is accepted; anything else could name another file."""
    if not session_id or _CALLBACK_ID_RE.match(callback_id) is None:
        return
    path = _session_dir(session_id) / f"{callback_id}.json"
    try:
        path.unlink()
    except OSError:
        pass


def mark_dispatched(entry: dict) -> None:
    """Remove a callback by entry dict."""
    delete(str(entry.get("session_id", "")), str(entry.get("id", "")))


def move_session(old: str, new: str) -> int:
    """Move every callback of session ``old`` to session ``new``. Returns the
    number moved."""
    source = _session_dir(old)
    if not source.is_dir():
        return 0
    target = _session_dir(new)
    target.mkdir(parents=True, exist_ok=True)
    moved = 0
    for path in sorted(source.glob("*.json")):
        try:
            entry = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        entry["session_id"] = new
        out = target / path.name
        tmp = out.with_name(f".{path.name}.tmp")
        tmp.write_text(json.dumps(entry))
        os.replace(tmp, out)
        path.unlink(missing_ok=True)
        moved += 1
    shutil.rmtree(source, ignore_errors=True)
    return moved


def delete_session(session_id: str) -> None:
    """Remove every callback for `session_id`."""
    shutil.rmtree(_session_dir(session_id), ignore_errors=True)

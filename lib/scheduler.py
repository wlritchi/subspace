# vim: filetype=python
"""Persistent store of scheduled wakes, keyed by session key.

A wake is a prompt that the core delivers to the session that made it, once at
a time (``at``) or on a cron schedule. Each wake is a small JSON file under a
per-session directory, so the schedule survives restarts. The store keeps all
wakes in memory too, with a heap of their next fire times, so that one timer in
the core can serve every session. See docs/specs/2026-12-15-scheduled-wakes.md.

A fire makes an *occurrence* (the ``pending`` field), which stays until the
session acks it. A recurring wake that fires again before the ack does not make
a second occurrence: it adds to the occurrence's ``missed`` count.

The store location is fixed (not derived from CLAUDE_PLUGIN_DATA) so the server
finds the same files whether launched from a plugin context or from a bare
systemd --user unit. Override with SUBSPACE_DATA_DIR.

stdlib only.
"""

import heapq
import json
import re
import shutil
import sys
import uuid
from pathlib import Path

import cron
import settings
import storage

# uuid4().hex, as create() makes it.
WAKE_ID_RE = re.compile(r"^[0-9a-f]{32}\Z")
# The id of a notify for an occurrence: wake:<wake id>:<due time in ms>.
_NOTIFY_ID_RE = re.compile(r"^wake:([0-9a-f]{32}):(\d+)\Z")
# The most missed fires that one call to fire counts for one wake. This bounds
# the work after a long downtime.
MAX_COUNTED_FIRES = 100_000
# The delay before fire_due tries again a wake whose fire failed, such as on a
# full disk.
FIRE_RETRY_SECONDS = 60.0
UTC = "UTC"


def store_dir() -> Path:
    """Root directory for persisted wakes (survives across sessions)."""
    return settings.data_dir() / "scheduled"


def notify_id(entry: dict) -> str:
    """The notify id of the wake's pending occurrence. A coalesced fire
    changes ``due_at``, so it gets a new id and is delivered again."""
    pending = entry["pending"]
    return f"wake:{entry['id']}:{round(float(pending['due_at']) * 1000)}"


def parse_notify_id(nid: str) -> tuple[str, int] | None:
    """(wake id, due time in ms) from a notify id, or None."""
    m = _NOTIFY_ID_RE.match(nid)
    return (m.group(1), int(m.group(2))) if m else None


def is_recurring(entry: dict) -> bool:
    return "cron" in entry["schedule"]


def _zone(entry: dict):
    try:
        return cron.zone(str(entry.get("tz") or UTC))
    except ValueError:
        return cron.zone(UTC)


def _fires_after(entry: dict, after: float):
    """The wake's fire times strictly after ``after``, up to ``until``."""
    if not is_recurring(entry):
        return
    expr = cron.parse(entry["schedule"]["cron"])
    until = entry.get("until")
    for at in cron.fires(expr, _zone(entry), after):
        if until is not None and at > float(until):
            return
        yield at


def _from_legacy(raw: dict) -> dict:
    """A wake for a callback file that the test feature wrote: a one-shot wake
    with an empty prompt."""
    due = float(raw.get("due_at", 0.0))
    return {
        "id": raw["id"],
        "session_id": raw["session_id"],
        "created_at": float(raw.get("created_at", due)),
        "prompt": "",
        "schedule": {"at": due},
        "tz": UTC,
        "until": None,
        "next_at": due,
        "fires": 0,
        "pending": None,
    }


def _valid(entry: dict) -> bool:
    if not isinstance(entry.get("id"), str) or not WAKE_ID_RE.match(entry["id"]):
        return False
    if not isinstance(entry.get("session_id"), str) or not entry["session_id"]:
        return False
    schedule = entry.get("schedule")
    if not isinstance(schedule, dict):
        return False
    if "cron" in schedule:
        try:
            cron.parse(schedule["cron"])
        except cron.CronError:
            return False
    elif not isinstance(schedule.get("at"), int | float):
        return False
    pending = entry.get("pending")
    return pending is None or (
        isinstance(pending, dict) and isinstance(pending.get("due_at"), int | float)
    )


class WakeStore:
    """The wakes of every session, in memory and on disk."""

    def __init__(self, root: Path | None = None) -> None:
        # None: store_dir() at each use, so that a store made before the data
        # directory is set uses the directory that is current.
        self._root: Path | None = root
        # session key -> wake id -> entry
        self._wakes: dict[str, dict[str, dict]] = {}
        # (next_at, session key, wake id). An item whose entry is gone or has
        # another next_at is stale and skipped.
        self._heap: list[tuple[float, str, str]] = []
        # (session key, wake id): the time of the next try of a fire that
        # failed. Its heap item is not stale.
        self._retries: dict[tuple[str, str], float] = {}

    # --- persistence ------------------------------------------------------

    @property
    def root(self) -> Path:
        return self._root if self._root is not None else store_dir()

    def _path(self, key: str, wake_id: str) -> Path:
        return self.root / storage.key_filename(key) / f"{wake_id}.json"

    def _save(self, entry: dict) -> None:
        storage.atomic_write(
            self._path(entry["session_id"], entry["id"]), json.dumps(entry)
        )

    def _unlink(self, key: str, wake_id: str) -> None:
        path = self._path(key, wake_id)
        path.unlink(missing_ok=True)
        try:
            path.parent.rmdir()
        except OSError:
            pass  # not empty, or already gone

    def load(self) -> None:
        """Read every wake from disk. A callback file of the test feature
        becomes a one-shot wake."""
        self._wakes = {}
        self._heap = []
        self._retries = {}
        if not self.root.is_dir():
            return
        for path in sorted(self.root.glob("*/*.json")):
            try:
                raw = json.loads(path.read_text())
                if not isinstance(raw, dict):
                    continue
                legacy = "schedule" not in raw and "due_at" in raw
                entry = _from_legacy(raw) if legacy else raw
                if not _valid(entry):
                    print(f"subspace: skipping wake file {path}", file=sys.stderr)
                    continue
            except (OSError, ValueError, KeyError, TypeError):
                print(f"subspace: skipping wake file {path}", file=sys.stderr)
                continue
            if legacy:
                self._save(entry)
            self._index(entry)

    def _index(self, entry: dict) -> None:
        self._wakes.setdefault(entry["session_id"], {})[entry["id"]] = entry
        if entry.get("next_at") is not None:
            heapq.heappush(
                self._heap, (float(entry["next_at"]), entry["session_id"], entry["id"])
            )

    # --- queries ----------------------------------------------------------

    def get(self, key: str, wake_id: str) -> dict | None:
        return self._wakes.get(key, {}).get(wake_id)

    def wakes(self, key: str) -> list[dict]:
        """The session's wakes, soonest first: by pending occurrence, else
        by next fire."""

        def soonest(entry: dict) -> float:
            if entry.get("pending") is not None:
                return float(entry["pending"]["due_at"])
            next_at = entry.get("next_at")
            return float("inf") if next_at is None else float(next_at)

        return sorted(self._wakes.get(key, {}).values(), key=soonest)

    def count(self, key: str) -> int:
        return len(self._wakes.get(key, {}))

    def keys(self) -> list[str]:
        return list(self._wakes)

    def pending(self, key: str) -> list[dict]:
        """The session's wakes that have an occurrence that is not acked."""
        return [e for e in self.wakes(key) if e.get("pending") is not None]

    def next_due(self) -> float | None:
        """The soonest next fire of all wakes, or None."""
        while self._heap:
            at, key, wake_id = self._heap[0]
            entry = self.get(key, wake_id)
            if entry is not None and (
                entry.get("next_at") == at or self._retries.get((key, wake_id)) == at
            ):
                return at
            heapq.heappop(self._heap)
        return None

    def last_fire(self, key: str) -> float | None:
        """None if a wake of the session fires again, else the time of its
        last occurrence that is not acked (0.0 if there is none). The session
        expiry counts from it."""
        last = 0.0
        for entry in self._wakes.get(key, {}).values():
            if entry.get("next_at") is not None:
                return None
            if entry.get("pending") is not None:
                last = max(last, float(entry["pending"]["due_at"]))
        return last

    # --- changes ----------------------------------------------------------

    def create(
        self,
        key: str,
        *,
        prompt: str,
        schedule: dict,
        tz: str,
        until: float | None,
        next_at: float,
        now: float,
    ) -> dict:
        """Persist a new wake for session ``key``. The caller checked the
        arguments."""
        entry = {
            "id": uuid.uuid4().hex,
            "session_id": key,
            "created_at": now,
            "prompt": prompt,
            "schedule": schedule,
            "tz": tz,
            "until": until,
            "next_at": next_at,
            "fires": 0,
            "pending": None,
        }
        self._save(entry)
        self._index(entry)
        return entry

    def delete(self, key: str, wake_id: str) -> bool:
        """Remove a wake and its pending occurrence. False if there is none."""
        wakes = self._wakes.get(key, {})
        if wakes.pop(wake_id, None) is None:
            return False
        if not wakes:
            self._wakes.pop(key, None)
        self._unlink(key, wake_id)
        return True

    def delete_session(self, key: str) -> None:
        self._wakes.pop(key, None)
        shutil.rmtree(self.root / storage.key_filename(key), ignore_errors=True)

    def move_session(self, old: str, new: str) -> int:
        """Move every wake of session ``old`` to session ``new``. Returns the
        number moved."""
        moved = self._wakes.pop(old, {})
        for entry in moved.values():
            entry["session_id"] = new
            self._save(entry)
            self._index(entry)
        shutil.rmtree(self.root / storage.key_filename(old), ignore_errors=True)
        return len(moved)

    def fire_due(self, now: float) -> list[str]:
        """Fire each wake whose next fire is at or before ``now``. Returns the
        keys of the sessions that got an occurrence."""
        fired: list[str] = []
        while (at := self.next_due()) is not None and at <= now:
            _, key, wake_id = heapq.heappop(self._heap)
            entry = self.get(key, wake_id)
            if entry is None:
                continue
            try:
                self.fire(entry, now)
            except Exception as exc:  # noqa: BLE001 - one bad wake must not stop the rest
                # fire changes nothing when it fails. Try again later: the
                # file still has the earlier next_at, so a restart also fires.
                print(
                    f"subspace: wake {wake_id} failed to fire, trying again in "
                    f"{FIRE_RETRY_SECONDS:.0f} s: {exc!r}",
                    file=sys.stderr,
                )
                retry_at = now + FIRE_RETRY_SECONDS
                self._retries[(key, wake_id)] = retry_at
                heapq.heappush(self._heap, (retry_at, key, wake_id))
                continue
            self._retries.pop((key, wake_id), None)
            if key not in fired:
                fired.append(key)
        return fired

    def fire(self, entry: dict, now: float) -> None:
        """Make or update the wake's occurrence for each fire up to ``now``,
        and compute the next fire. The file is written before the caller
        delivers. If the write fails, ``entry`` is not changed."""
        first = float(entry["next_at"])
        count = 1
        last = first
        upcoming: float | None = None
        for at in _fires_after(entry, first):
            if at > now:
                upcoming = at
                break
            if count >= MAX_COUNTED_FIRES:
                # Skip ahead: count no further, find the next fire after now.
                upcoming = next(_fires_after(entry, now), None)
                break
            count += 1
            last = at
        pending = entry.get("pending")
        if pending is None:
            pending = {"due_at": last, "missed": count - 1, "woken": False}
        else:
            # The earlier occurrence was not acked: merge into it. It is a new
            # fire, so an offline session is woken again.
            pending = {
                "due_at": last,
                "missed": int(pending.get("missed", 0)) + count,
                "woken": False,
            }
        updated = {
            **entry,
            "pending": pending,
            "fires": int(entry.get("fires", 0)) + count,
            "next_at": upcoming,
        }
        self._save(updated)
        entry.update(updated)
        if upcoming is not None:
            heapq.heappush(self._heap, (upcoming, entry["session_id"], entry["id"]))

    def ack(self, key: str, nid: str) -> bool:
        """Clear the occurrence that the notify ``nid`` delivered. A wake that
        does not fire again is removed. False if ``nid`` names no current
        occurrence (for example, a fire merged into it after the send)."""
        parsed = parse_notify_id(nid)
        if parsed is None:
            return False
        wake_id = parsed[0]
        entry = self.get(key, wake_id)
        if entry is None or entry.get("pending") is None or notify_id(entry) != nid:
            return False
        entry["pending"] = None
        if entry.get("next_at") is None:
            self.delete(key, wake_id)
        else:
            self._save(entry)
        return True

    def mark_woken(self, key: str, occurrences: list[tuple[str, float]]) -> None:
        """Record that a webhook POST was accepted for these occurrences, as
        (wake id, due time) pairs. An occurrence that a later fire changed
        stays not woken."""
        for wake_id, due_at in occurrences:
            entry = self.get(key, wake_id)
            if entry is None:
                continue
            pending = entry.get("pending")
            if pending is not None and float(pending["due_at"]) == due_at:
                pending["woken"] = True
                self._save(entry)

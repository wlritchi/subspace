# vim: filetype=python
"""Unit tests for the parts of move_session in lib/: the session registry, the
PR tracker subscribers and the wake store."""

from pathlib import Path

import pytest

import pr_monitor
import scheduler
import sessions


def _registry(tmp_path: Path, *keys: str) -> sessions.SessionRegistry:
    registry = sessions.SessionRegistry(tmp_path)
    for key in keys:
        registry.ensure(key, 1.0)
    return registry


def _never_live(key: str) -> bool:
    return False


def _record(registry: sessions.SessionRegistry, key: str) -> sessions.SessionRecord:
    record = registry.get(key)
    assert record is not None
    return record


def test_move_takes_handle_and_links(tmp_path: Path) -> None:
    registry = _registry(tmp_path, "default/old", "default/new")
    registry.register_handle(
        "default/old",
        "agent",
        now=1.0,
        is_live=_never_live,
        idle=60.0,
        description="does things",
        default_threshold="all",
    )
    _record(registry, "default/old").wake_covered = 7
    assert registry.move("default/old", "default/new", 2.0) == "agent"
    new = _record(registry, "default/new")
    assert (new.handle, new.description, new.default_threshold) == (
        "agent",
        "does things",
        "all",
    )
    assert new.wake_covered == 7
    assert _record(registry, "default/old").handle == ""
    holder = registry.by_handle("default", "agent")
    assert holder is not None and holder.key == "default/new"
    assert registry.follow_moves("default/old") == "default/new"
    # The link and the handle survive a restart.
    reloaded = sessions.SessionRegistry(tmp_path)
    assert reloaded.follow_moves("default/old") == "default/new"
    holder = reloaded.by_handle("default", "agent")
    assert holder is not None and holder.key == "default/new"


def test_move_keeps_the_new_handle(tmp_path: Path) -> None:
    registry = _registry(tmp_path, "default/old", "default/new")
    for key, handle in (("default/old", "old-name"), ("default/new", "new-name")):
        registry.register_handle(key, handle, now=1.0, is_live=_never_live, idle=60.0)
    assert registry.move("default/old", "default/new", 2.0) == ""
    assert _record(registry, "default/new").handle == "new-name"
    assert registry.by_handle("default", "old-name") is None
    holder = registry.by_handle("default", "new-name")
    assert holder is not None and holder.key == "default/new"


def test_move_with_the_same_handle_keeps_the_index(tmp_path: Path) -> None:
    registry = _registry(tmp_path, "default/old", "default/new")
    registry.register_handle(
        "default/old", "same-name", now=1.0, is_live=_never_live, idle=60.0
    )
    registry.register_handle(
        "default/new",
        "same-name",
        now=2.0,
        is_live=_never_live,
        idle=0.0,
        takeover=True,
    )
    registry.move("default/old", "default/new", 3.0)
    holder = registry.by_handle("default", "same-name")
    assert holder is not None and holder.key == "default/new"


def test_chain_is_kept_one_link_long(tmp_path: Path) -> None:
    registry = _registry(tmp_path, "default/a", "default/b", "default/c")
    registry.move("default/a", "default/b", 1.0)
    registry.move("default/b", "default/c", 2.0)
    assert _record(registry, "default/a").moved_to == "default/c"
    assert registry.follow_moves("default/a") == "default/c"
    assert registry.follow_moves("default/c") == "default/c"


def test_follow_moves_stops_at_a_loop(tmp_path: Path) -> None:
    registry = _registry(tmp_path, "default/a", "default/b")
    _record(registry, "default/a").moved_to = "default/b"
    _record(registry, "default/b").moved_to = "default/a"
    assert registry.follow_moves("default/a") in {"default/a", "default/b"}


def test_rekey_pr_subscriber(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUBSPACE_DATA_DIR", str(tmp_path))
    tracker = pr_monitor.PRTracker("owner", "repo", 1, None)
    tracker.subscribers.add("default/old")
    tracker.acked["default/old"] = {"e1"}
    tracker.missed["default/old"] = 2
    pr_monitor.save_state(tracker)
    pr_monitor.save_subscriber(tracker, "default/old")
    assert pr_monitor.rekey_subscriber(tracker, "default/old", "default/new")
    assert tracker.subscribers == {"default/new"}
    assert tracker.acked["default/new"] == {"e1"}
    assert tracker.missed["default/new"] == 2
    assert not pr_monitor.rekey_subscriber(tracker, "default/old", "default/new")
    (loaded,) = pr_monitor.load_trackers(None)
    assert loaded.subscribers == {"default/new"}
    assert loaded.acked["default/new"] == {"e1"}


def test_move_wakes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUBSPACE_DATA_DIR", str(tmp_path))
    store = scheduler.WakeStore()
    made = store.create(
        "default/old",
        prompt="p",
        schedule={"cron": "0 9 * * *"},
        tz="UTC",
        until=None,
        next_at=100.0,
        now=1.0,
    )
    assert store.move_session("default/old", "default/new") == 1
    assert store.wakes("default/old") == []
    (entry,) = store.wakes("default/new")
    assert entry["id"] == made["id"]
    assert entry["session_id"] == "default/new"
    assert store.move_session("default/old", "default/new") == 0
    # The move is on disk, and the timer fires the wake for the new session.
    store.load()
    assert [e["id"] for e in store.wakes("default/new")] == [made["id"]]
    assert store.fire_due(100.0) == ["default/new"]

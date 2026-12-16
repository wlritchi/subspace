# vim: filetype=python
"""Unit tests for the wake store (lib/scheduler.py): fires, missed fires,
acks, persistence, and the expiry rule."""

import json
from datetime import datetime
from pathlib import Path

import pytest

import cron
import scheduler

KEY = "default/s1"
TORONTO = cron.zone("America/Toronto")


@pytest.fixture
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> scheduler.WakeStore:
    monkeypatch.setenv("SUBSPACE_DATA_DIR", str(tmp_path))
    return scheduler.WakeStore()


def _daily(store: scheduler.WakeStore, now: float, **kwargs) -> dict:
    expr = cron.parse("0 9 * * *")
    first = cron.next_fire(expr, TORONTO, now)
    assert first is not None
    return store.create(
        KEY,
        prompt="check the queue",
        schedule={"cron": expr.expr},
        tz="America/Toronto",
        until=kwargs.get("until"),
        next_at=first,
        now=now,
    )


def _at(*args: int) -> float:
    return datetime(*args, tzinfo=TORONTO).timestamp()


def test_one_shot_fires_once_and_ack_removes_it(store: scheduler.WakeStore) -> None:
    entry = store.create(
        KEY,
        prompt="p",
        schedule={"at": 100.0},
        tz="UTC",
        until=None,
        next_at=100.0,
        now=1.0,
    )
    assert store.next_due() == 100.0
    assert store.fire_due(99.0) == []
    assert store.fire_due(105.0) == [KEY]
    assert entry["pending"] == {"due_at": 100.0, "missed": 0, "woken": False}
    assert entry["next_at"] is None and entry["fires"] == 1
    assert store.next_due() is None
    # Not acked: the occurrence stays, also across a restart.
    store.load()
    (pending,) = store.pending(KEY)
    nid = scheduler.notify_id(pending)
    assert nid == f"wake:{entry['id']}:100000"
    assert not store.ack(KEY, f"wake:{entry['id']}:1")
    assert store.ack(KEY, nid)
    assert store.wakes(KEY) == []
    assert not (store.root / "default%2Fs1").exists()


def test_recurring_fire_computes_the_next(store: scheduler.WakeStore) -> None:
    entry = _daily(store, _at(2027, 1, 4, 12, 0))
    assert entry["next_at"] == _at(2027, 1, 5, 9, 0)
    store.fire_due(_at(2027, 1, 5, 9, 0, 1))
    assert entry["pending"]["due_at"] == _at(2027, 1, 5, 9, 0)
    assert entry["pending"]["missed"] == 0
    assert entry["next_at"] == _at(2027, 1, 6, 9, 0)
    assert store.ack(KEY, scheduler.notify_id(entry))
    # A recurring wake stays after the ack.
    assert store.get(KEY, entry["id"]) is not None
    assert entry["pending"] is None


def test_unacked_fires_coalesce(store: scheduler.WakeStore) -> None:
    entry = _daily(store, _at(2027, 1, 4, 12, 0))
    store.fire_due(_at(2027, 1, 5, 9, 0))
    first = scheduler.notify_id(entry)
    store.mark_woken(KEY, [(entry["id"], entry["pending"]["due_at"])])
    assert entry["pending"]["woken"]
    store.fire_due(_at(2027, 1, 6, 9, 0))
    # One occurrence, a new due time and id, and a new wake for it.
    assert len(store.pending(KEY)) == 1
    assert entry["pending"] == {
        "due_at": _at(2027, 1, 6, 9, 0),
        "missed": 1,
        "woken": False,
    }
    assert scheduler.notify_id(entry) != first
    # The ack of the first send does not clear the merged occurrence.
    assert not store.ack(KEY, first)
    assert entry["pending"] is not None


def test_downtime_fires_once_with_missed(store: scheduler.WakeStore) -> None:
    entry = _daily(store, _at(2027, 1, 4, 12, 0))
    # The core was down for a week: at start, it fires once.
    store.load()
    assert store.fire_due(_at(2027, 1, 11, 12, 0)) == [KEY]
    loaded = store.get(KEY, entry["id"])
    assert loaded is not None
    assert loaded["pending"]["due_at"] == _at(2027, 1, 11, 9, 0)
    assert loaded["pending"]["missed"] == 6
    assert loaded["fires"] == 7
    assert loaded["next_at"] == _at(2027, 1, 12, 9, 0)
    assert store.fire_due(_at(2027, 1, 11, 12, 0)) == []


def test_until_ends_a_recurring_wake(store: scheduler.WakeStore) -> None:
    entry = _daily(store, _at(2027, 1, 4, 12, 0), until=_at(2027, 1, 6, 9, 0))
    store.fire_due(_at(2027, 1, 5, 9, 0))
    assert entry["next_at"] == _at(2027, 1, 6, 9, 0)
    store.ack(KEY, scheduler.notify_id(entry))
    store.fire_due(_at(2027, 1, 6, 9, 0))
    assert entry["next_at"] is None
    assert store.last_fire(KEY) == _at(2027, 1, 6, 9, 0)
    store.ack(KEY, scheduler.notify_id(entry))
    assert store.wakes(KEY) == []


def test_last_fire_for_expiry(store: scheduler.WakeStore) -> None:
    assert store.last_fire(KEY) == 0.0
    _daily(store, _at(2027, 1, 4, 12, 0))
    # A wake that fires again keeps the session.
    assert store.last_fire(KEY) is None
    one = store.create(
        "default/s2",
        prompt="p",
        schedule={"at": 50.0},
        tz="UTC",
        until=None,
        next_at=50.0,
        now=1.0,
    )
    assert store.last_fire("default/s2") is None
    store.fire_due(60.0)
    assert store.last_fire("default/s2") == 50.0
    store.ack("default/s2", scheduler.notify_id(one))
    assert store.last_fire("default/s2") == 0.0


def test_delete_removes_pending_and_the_heap_entry(store: scheduler.WakeStore) -> None:
    entry = _daily(store, _at(2027, 1, 4, 12, 0))
    store.fire_due(_at(2027, 1, 5, 9, 0))
    assert store.delete(KEY, entry["id"])
    assert not store.delete(KEY, entry["id"])
    assert store.pending(KEY) == [] and store.next_due() is None
    assert store.fire_due(_at(2027, 2, 1, 9, 0)) == []


def test_legacy_callback_file_becomes_a_one_shot_wake(
    store: scheduler.WakeStore,
) -> None:
    wake_id = "ab" * 16
    path = store.root / "default%2Fs1" / f"{wake_id}.json"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "id": wake_id,
                "session_id": KEY,
                "created_at": 10.0,
                "due_at": 20.0,
                "kind": "scheduled_test",
            }
        )
    )
    (path.parent / "broken.json").write_text("{not json")
    store.load()
    (entry,) = store.wakes(KEY)
    assert entry["schedule"] == {"at": 20.0} and entry["prompt"] == ""
    assert json.loads(path.read_text())["next_at"] == 20.0
    assert store.fire_due(30.0) == [KEY]


def test_soonest_first(store: scheduler.WakeStore) -> None:
    late = store.create(
        KEY,
        prompt="b",
        schedule={"at": 300.0},
        tz="UTC",
        until=None,
        next_at=300.0,
        now=1.0,
    )
    early = store.create(
        KEY,
        prompt="a",
        schedule={"at": 200.0},
        tz="UTC",
        until=None,
        next_at=200.0,
        now=1.0,
    )
    assert [e["id"] for e in store.wakes(KEY)] == [early["id"], late["id"]]
    assert store.count(KEY) == 2


def _one_shot(store: scheduler.WakeStore, key: str, prompt: str) -> dict:
    return store.create(
        key,
        prompt=prompt,
        schedule={"at": 100.0},
        tz="UTC",
        until=None,
        next_at=100.0,
        now=1.0,
    )


def test_a_failed_write_changes_nothing_and_fires_again(
    store: scheduler.WakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _one_shot(store, KEY, "a")
    other = _one_shot(store, "default/s2", "b")
    save = store._save

    def full_disk(entry: dict) -> None:
        if entry["id"] == first["id"]:
            raise OSError(28, "No space left on device")
        save(entry)

    monkeypatch.setattr(store, "_save", full_disk)
    # The other session still gets its fire.
    assert store.fire_due(105.0) == ["default/s2"]
    assert other["pending"] is not None
    assert first["pending"] is None and first["fires"] == 0
    assert store.next_due() == 105.0 + scheduler.FIRE_RETRY_SECONDS
    monkeypatch.setattr(store, "_save", save)
    assert store.fire_due(200.0) == [KEY]
    assert first["pending"] == {"due_at": 100.0, "missed": 0, "woken": False}
    assert store.next_due() is None


def test_a_wake_with_no_next_fire_sorts_last(store: scheduler.WakeStore) -> None:
    entry = _one_shot(store, KEY, "a")
    entry["next_at"] = None
    assert store.wakes(KEY) == [entry] and store.pending(KEY) == []

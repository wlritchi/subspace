# vim: filetype=python
"""Unit tests for the scheduled wakes in the core: the wake_create checks, the
notify text, the webhook wake for an occurrence, and session expiry."""

import asyncio
import importlib.util
from datetime import datetime
from pathlib import Path
from types import ModuleType

import pytest

import accounts
import cron
import scheduler
import sessions

TORONTO = cron.zone("America/Toronto")


@pytest.fixture(scope="module")
def server() -> ModuleType:
    path = Path(__file__).resolve().parent.parent / "server" / "subspace-server.py"
    spec = importlib.util.spec_from_file_location("subspace_server_wakes", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def store(
    server: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> scheduler.WakeStore:
    monkeypatch.setenv("SUBSPACE_DATA_DIR", str(tmp_path))
    wakes = scheduler.WakeStore()
    monkeypatch.setattr(server, "WAKES", wakes)
    monkeypatch.setattr(server, "WAKE_RETRIES", {})
    return wakes


ACCOUNT = accounts.Account(id="bots", permissions=frozenset({"schedule"}))
NOW = datetime(2027, 1, 4, 12, 0, tzinfo=TORONTO).timestamp()


@pytest.mark.parametrize(
    ("msg", "error"),
    [
        ({"prompt": "", "delay_seconds": 60}, "prompt must be a non-empty string"),
        ({"prompt": "x" * 4001, "delay_seconds": 60}, "longer than 4000"),
        ({"prompt": "p"}, "exactly one of"),
        ({"prompt": "p", "delay_seconds": 60, "cron": "0 9 * * *"}, "exactly one of"),
        ({"prompt": "p", "at": NOW - 1}, "in the past"),
        ({"prompt": "p", "delay_seconds": 0}, "delay_seconds must be"),
        ({"prompt": "p", "at": NOW + 60, "until": NOW + 120}, "only for a cron"),
        ({"prompt": "p", "cron": "0 9 * *"}, "does not parse"),
        ({"prompt": "p", "cron": "0 0 31 2 *"}, "never matches"),
        ({"prompt": "p", "cron": "*/5 * * * *"}, "5 min apart"),
        ({"prompt": "p", "cron": "0 9 * * *", "tz": "Mars/Olympus"}, "time zone"),
        (
            {"prompt": "p", "cron": "0 9 * * *", "until": NOW + 60},
            "before the first fire",
        ),
        # JSON parsing accepts NaN and Infinity; the heap must not get them.
        ({"prompt": "p", "at": float("nan")}, "must be an epoch time"),
        ({"prompt": "p", "at": float("inf")}, "must be an epoch time"),
        ({"prompt": "p", "at": True}, "must be an epoch time"),
        ({"prompt": "p", "at": NOW + 1e12}, "100 years ahead"),
        ({"prompt": "p", "delay_seconds": 10**30}, "100 years"),
        (
            {"prompt": "p", "cron": "0 9 * * *", "until": float("nan")},
            "must be an epoch time",
        ),
        # Every minute on 29 February: the first fire is more than a year
        # away, and the gap check starts there.
        ({"prompt": "p", "cron": "* * 29 2 *"}, "60 s apart"),
    ],
)
def test_wake_create_errors(server: ModuleType, msg: dict, error: str) -> None:
    with pytest.raises(server.RequestError, match=error):
        server._parse_wake_request(msg, ACCOUNT, NOW)


def test_wake_create_schedules(server: ModuleType) -> None:
    args = server._parse_wake_request(
        {"prompt": "p", "cron": "7  9 * * 1-5", "tz": "America/Toronto"}, ACCOUNT, NOW
    )
    assert args["schedule"] == {"cron": "7 9 * * 1-5"}
    assert args["next_at"] == datetime(2027, 1, 5, 9, 7, tzinfo=TORONTO).timestamp()
    # No zone: UTC.
    args = server._parse_wake_request(
        {"prompt": "p", "delay_seconds": 90}, ACCOUNT, NOW
    )
    assert args == {
        "schedule": {"at": NOW + 90},
        "tz": "UTC",
        "until": None,
        "next_at": NOW + 90,
    }
    # The account's minimum period decides what is too frequent.
    fast = accounts.Account(id="fast", min_wake_period_seconds=0)
    server._parse_wake_request({"prompt": "p", "cron": "* * * * *"}, fast, NOW)


def test_notification_says_the_session_set_it(
    server: ModuleType, store: scheduler.WakeStore
) -> None:
    created = datetime(2026, 12, 15, 10, 0, tzinfo=TORONTO).timestamp()
    first = datetime(2026, 12, 16, 9, 7, tzinfo=TORONTO).timestamp()
    entry = store.create(
        "bots/s1",
        prompt="check the queue",
        schedule={"cron": "7 9 * * 1-5"},
        tz="America/Toronto",
        until=None,
        next_at=first,
        now=created,
    )
    store.fire_due(first + 86400 + 1)  # two fires: one missed
    frame = server._build_wake_notification(entry, first + 86400 + 12)
    assert frame["id"] == scheduler.notify_id(entry)
    assert frame["content"] == (
        f"Scheduled wake {entry['id']} that you set on 2026-12-15 "
        '(cron "7 9 * * 1-5", America/Toronto). Due 2026-12-17T09:07-05:00, '
        "12 s late. 1 earlier fire(s) were not acknowledged in time and are "
        "merged into this one. Next: 2026-12-18T09:07-05:00.\n\ncheck the queue"
    )
    meta = frame["meta"]
    assert meta["kind"] == "wake" and meta["severity"] == "high"
    assert (meta["missed"], meta["late_by"]) == (1, 12)
    assert meta["next_at"] == entry["next_at"]
    assert "level" not in meta  # not gated by the session's threshold


def _webhook_setup(
    server: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[sessions.SessionRecord, accounts.Account, accounts.Webhook]:
    registry = sessions.SessionRegistry(tmp_path)
    # No handle: a session wakes for its own wake all the same.
    record = registry.ensure("bots/s1", now=1)
    hook = accounts.Webhook("", "https://hooks.invalid/wake", cooldown_seconds=300)
    account = accounts.Account(
        id="bots", permissions=frozenset({"schedule"}), webhooks=(hook,)
    )
    monkeypatch.setattr(server, "SESSIONS", registry, raising=False)
    monkeypatch.setattr(server, "TOPICS", {}, raising=False)
    monkeypatch.setattr(server, "_scope", lambda _: account)
    monkeypatch.setattr(server, "_live", lambda _: False)
    monkeypatch.setattr(server, "_wake_retry_delays", list)
    return record, account, hook


def test_due_wake_posts_a_wake_item_with_reopen(
    server: ModuleType,
    store: scheduler.WakeStore,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record, account, hook = _webhook_setup(server, tmp_path, monkeypatch)
    entry = store.create(
        record.key,
        prompt="p",
        schedule={"at": 50.0},
        tz="UTC",
        until=None,
        next_at=50.0,
        now=1.0,
    )
    store.fire_due(60.0)
    bodies: list[dict] = []

    async def post(url: str, bearer: str, body: dict) -> tuple[int, bytes]:
        bodies.append(body)
        return 202, b'{"verdict": "queued"}'

    monkeypatch.setattr(server, "_post_webhook", post)
    scheduled = server._scheduled_wake_items(record.key)
    assert scheduled == [entry]
    asyncio.run(server._send_wake(record.key, account, hook, [], scheduled))
    [body] = bodies
    assert body["session"] == "s1" and body["handle"] == ""
    assert body["pending"] == 1
    assert body["items"] == [{"kind": "wake", "id": entry["id"], "due_at": 50.0}]
    assert body["reopen"] == {"reason": f"scheduled wake {entry['id']}", "by": "s1"}
    # Accepted: the occurrence is woken, and needs no second POST.
    assert entry["pending"]["woken"]
    assert server._scheduled_wake_items(record.key) == []


def test_refused_wake_is_tried_again_with_backoff(
    server: ModuleType,
    store: scheduler.WakeStore,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record, account, hook = _webhook_setup(server, tmp_path, monkeypatch)
    entry = store.create(
        record.key,
        prompt="p",
        schedule={"at": 50.0},
        tz="UTC",
        until=None,
        next_at=50.0,
        now=1.0,
    )
    store.fire_due(60.0)

    async def post(url: str, bearer: str, body: dict) -> tuple[int, bytes]:
        return 404, b""

    monkeypatch.setattr(server, "_post_webhook", post)
    for tries in (1, 2):
        before = server.time.time()
        asyncio.run(
            server._send_wake(
                record.key, account, hook, [], server._scheduled_wake_items(record.key)
            )
        )
        _, count, retry_at = server.WAKE_RETRIES[record.key]
        assert count == tries
        assert retry_at - before >= 300.0 * 2 ** (tries - 1) - 1
    assert not entry["pending"]["woken"]
    # The next try waits for the backoff, not for the cooldown.
    due = server.wake.scheduled_due_at(
        live=False,
        has_due=True,
        last_seen=record.last_seen,
        grace=hook.grace_seconds,
        retry_at=retry_at,
    )
    assert due == retry_at


def test_session_with_a_future_wake_does_not_expire(
    server: ModuleType,
    store: scheduler.WakeStore,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = sessions.SessionRegistry(tmp_path)
    for key in ("bots/kept", "bots/fired", "bots/plain"):
        registry.ensure(key, now=0.0)
    monkeypatch.setattr(server, "SESSIONS", registry, raising=False)
    monkeypatch.setattr(server, "TOPICS", {}, raising=False)
    monkeypatch.setattr(server, "TRACKERS", {})
    monkeypatch.setattr(server, "_live", lambda _: False)
    monkeypatch.setattr(server, "_session_ttl_seconds", lambda: 1000.0)
    store.create(
        "bots/kept",
        prompt="p",
        schedule={"at": 10**9},
        tz="UTC",
        until=None,
        next_at=10**9,
        now=0.0,
    )
    store.create(
        "bots/fired",
        prompt="p",
        schedule={"at": 900.0},
        tz="UTC",
        until=None,
        next_at=900.0,
        now=0.0,
    )
    store.fire_due(950.0)
    # The TTL counts from the last fire that is not acked (900), not from
    # last_seen (0).
    assert server._reap_expired_sessions(1500.0) == ["bots/plain"]
    assert server._reap_expired_sessions(1900.0) == ["bots/fired"]
    assert store.wakes("bots/fired") == []
    assert server._reap_expired_sessions(10**8) == []
    assert registry.get("bots/kept") is not None

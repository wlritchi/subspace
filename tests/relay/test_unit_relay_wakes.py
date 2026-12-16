# vim: filetype=python
"""Unit tests for the relay's scheduled wake tools: the host's zone, time
parsing, and the frames that the tools send."""

import functools
import importlib.util
from datetime import datetime
from pathlib import Path
from types import ModuleType
from zoneinfo import ZoneInfo

import anyio
import pytest

RELAY = (
    Path(__file__).resolve().parents[2]
    / "plugin"
    / "subspace"
    / "mcp"
    / "subspace-relay.py"
)
TORONTO = ZoneInfo("America/Toronto")


@pytest.fixture(scope="module")
def relay() -> ModuleType:
    spec = importlib.util.spec_from_file_location("subspace_relay_wakes", RELAY)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("tz", "link", "expected"),
    [
        ("America/Toronto", None, "America/Toronto"),
        (":Europe/Paris", None, "Europe/Paris"),
        ("/usr/share/zoneinfo/Asia/Tokyo", None, "Asia/Tokyo"),
        ("", "/usr/share/zoneinfo/America/Toronto", "America/Toronto"),
        ("", "/var/db/timezone/zoneinfo/Europe/Paris", "Europe/Paris"),
        ("Not/AZone", "../usr/share/zoneinfo/UTC", "UTC"),
        ("", None, None),
    ],
)
def test_host_zone(
    relay: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tz: str,
    link: str | None,
    expected: str | None,
) -> None:
    monkeypatch.setenv("TZ", tz)

    def readlink(path: str) -> str:
        assert path == "/etc/localtime"
        if link is None:
            raise OSError("no link")
        return link

    monkeypatch.setattr(relay.os, "readlink", readlink)
    assert relay._host_zone() == expected


def test_parse_wake_time(relay: ModuleType) -> None:
    local = datetime(2027, 3, 1, 9, 0, tzinfo=TORONTO).timestamp()
    assert relay._parse_wake_time("2027-03-01T09:00", TORONTO, "at") == local
    assert relay._parse_wake_time(" 2027-03-01T14:00Z ", TORONTO, "at") == local
    assert (
        relay._parse_wake_time("2027-03-01T09:00-05:00", ZoneInfo("UTC"), "at") == local
    )
    with pytest.raises(ValueError, match="not an ISO 8601"):
        relay._parse_wake_time("next tuesday", TORONTO, "at")


@pytest.fixture
def requests(relay: ModuleType, monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    """The frames that the tools send. Each gets the reply in ``replies``."""
    sent: list[dict] = []

    async def connected(timeout: float = 8.0) -> bool:
        return True

    async def request(payload: dict, *, timeout: float = 10.0) -> dict:
        sent.append(payload)
        return REPLIES[payload["type"]]

    monkeypatch.setattr(relay.DAEMON, "wait_connected", connected)
    monkeypatch.setattr(relay.DAEMON, "request", request)
    monkeypatch.setattr(
        relay.session_state, "effective_session_id", lambda: ("sid-1", "test")
    )
    monkeypatch.setattr(relay, "_host_zone", lambda: "America/Toronto")
    return sent


NEXT = datetime(2027, 3, 1, 9, 0, tzinfo=TORONTO).timestamp()
REPLIES: dict[str, dict] = {
    "wake_create": {
        "type": "wake_created",
        "id": "a" * 32,
        "next_at": NEXT,
        "tz": "America/Toronto",
        "wakeable": False,
    },
    "wake_list": {
        "type": "wake_list_result",
        "wakes": [
            {
                "id": "a" * 32,
                "cron": "0 9 * * 1",
                "tz": "America/Toronto",
                "next_at": NEXT,
                "until": None,
                "fires": 2,
                "created_at": NEXT - 86400 * 10,
                "prompt": "check the queue\nmore detail",
                "pending": True,
            }
        ],
    },
    "wake_delete": {"type": "wake_deleted", "id": "a" * 32, "deleted": False},
}


def test_wake_create_sends_epoch_and_host_zone(
    relay: ModuleType, requests: list[dict]
) -> None:
    text = anyio.run(
        functools.partial(relay.wake_create, "look again", at="2027-03-01T09:00")
    )
    [frame] = requests
    assert frame == {
        "type": "wake_create",
        "session_id": "sid-1",
        "prompt": "look again",
        "tz": "America/Toronto",
        "at": NEXT,
    }
    assert "First fire: 2027-03-01T09:00-05:00 (2027-03-01T14:00Z)" in text
    # The reply said the session has no webhook.
    assert "only when the session next connects" in text


def test_wake_create_passes_cron_and_until(
    relay: ModuleType, requests: list[dict]
) -> None:
    anyio.run(
        functools.partial(
            relay.wake_create,
            "weekly",
            cron="0 9 * * 1",
            tz="Europe/Paris",
            until="2027-12-31T00:00",
        )
    )
    [frame] = requests
    assert frame["cron"] == "0 9 * * 1" and frame["tz"] == "Europe/Paris"
    assert (
        frame["until"]
        == datetime(2027, 12, 31, tzinfo=ZoneInfo("Europe/Paris")).timestamp()
    )
    assert "at" not in frame and "delay_seconds" not in frame


def test_wake_create_refuses_an_unknown_zone(
    relay: ModuleType, requests: list[dict]
) -> None:
    text = anyio.run(
        functools.partial(relay.wake_create, "p", delay_seconds=60, tz="Mars/Base")
    )
    assert "Unknown time zone" in text and requests == []


def test_wake_list_and_delete(relay: ModuleType, requests: list[dict]) -> None:
    text = anyio.run(relay.wake_list)
    assert 'cron "0 9 * * 1" (America/Toronto)' in text
    assert "next 2027-03-01T09:00-05:00" in text
    assert "fired 2 time(s)" in text and "not acknowledged" in text
    assert text.endswith(": check the queue")
    text = anyio.run(relay.wake_delete, "a" * 32)
    assert text == f"This session has no wake {'a' * 32}."


def test_old_server_reports_unsupported(
    relay: ModuleType, requests: list[dict], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def old(payload: dict, *, timeout: float = 10.0) -> dict:
        return {"type": "error", "error": f"unknown message type: {payload['type']}"}

    monkeypatch.setattr(relay.DAEMON, "request", old)
    text = anyio.run(functools.partial(relay.wake_create, "p", delay_seconds=60))
    assert "does not support scheduled wakes" in text

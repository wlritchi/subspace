# vim: filetype=python
"""Unit tests for session moves in the relay: finding the move that Claude Code
recorded, the move_session request, and the old process that stops using the old id."""

import importlib.util
import json
import os
import time
from pathlib import Path
from types import ModuleType

import anyio
import pytest

import session_move
import wsproto

RELAY = (
    Path(__file__).resolve().parents[2]
    / "plugin"
    / "subspace"
    / "mcp"
    / "subspace-relay.py"
)
OLD = "11111111-1111-4111-8111-111111111111"
NEW = "22222222-2222-4222-8222-222222222222"


@pytest.fixture
def relay() -> ModuleType:
    spec = importlib.util.spec_from_file_location("subspace_relay", RELAY)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _transcript(directory: Path, session_id: str, rows: list[dict]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{session_id}.jsonl"
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    return path


def _continued(old: str, new: str) -> dict:
    return {
        "type": "continued-in",
        "timestamp": "2026-12-15T06:41:11.097Z",
        "sessionId": old,
        "continuedInSessionId": new,
    }


# --------------------------------------------------------------------------- #
# session_move
# --------------------------------------------------------------------------- #


def test_project_slug() -> None:
    assert session_move.project_slug("/tmp/a.b/c_d") == "-tmp-a-b-c-d"


def test_transcript_row_names_the_old_session(tmp_path: Path) -> None:
    projects = tmp_path / "projects"
    cwd = "/work/repo"
    own = projects / session_move.project_slug(cwd)
    _transcript(own, OLD, [{"type": "user"}, _continued(OLD, NEW)])
    _transcript(own, "other", [_continued("other", "someone-else")])
    found = session_move.from_transcripts(NEW, cwd=cwd, since=0.0, projects=projects)
    assert found == OLD
    assert (
        session_move.from_transcripts("unknown", cwd=cwd, since=0.0, projects=projects)
        is None
    )


def test_transcript_in_another_project(tmp_path: Path) -> None:
    projects = tmp_path / "projects"
    _transcript(projects / "-elsewhere", OLD, [_continued(OLD, NEW)])
    assert (
        session_move.from_transcripts(NEW, cwd="/work", since=0.0, projects=projects)
        == OLD
    )


def test_old_transcripts_are_not_read(tmp_path: Path) -> None:
    projects = tmp_path / "projects"
    path = _transcript(projects / "-work", OLD, [_continued(OLD, NEW)])
    past = time.time() - 3600
    os.utime(path, (past, past))
    assert (
        session_move.from_transcripts(
            NEW, cwd="/work", since=time.time() - 60, projects=projects
        )
        is None
    )


def test_row_near_the_end_of_a_long_transcript(tmp_path: Path) -> None:
    projects = tmp_path / "projects"
    filler = [{"type": "user", "text": "x" * 1000} for _ in range(400)]
    _transcript(projects / "-work", OLD, [*filler, _continued(OLD, NEW)])
    assert (
        session_move.from_transcripts(NEW, cwd="/work", since=0.0, projects=projects)
        == OLD
    )


def test_job_state(tmp_path: Path) -> None:
    state = {"sessionId": NEW, "movedFromSessionId": OLD}
    (tmp_path / "state.json").write_text(json.dumps(state))
    assert session_move.from_job_state(str(tmp_path), NEW) == OLD
    # A job for another session does not count.
    assert session_move.from_job_state(str(tmp_path), "other") is None
    assert session_move.from_job_state(None, NEW) is None
    assert session_move.from_job_state(str(tmp_path / "missing"), NEW) is None


# --------------------------------------------------------------------------- #
# the relay
# --------------------------------------------------------------------------- #


class _FakeWs:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    async def send(self, raw: str) -> None:
        self.sent.append(json.loads(raw))


def _client(relay: ModuleType, reply: dict | Exception):
    client = relay.DaemonClient()
    client._ws = _FakeWs()
    client._registered_session = NEW
    requests: list[dict] = []

    async def fake_request(payload: dict, *, timeout: float = 0.0) -> dict:
        requests.append(payload)
        if isinstance(reply, Exception):
            raise reply
        return reply

    client.request = fake_request
    return client, requests


def test_move_session_reply(relay: ModuleType) -> None:
    reply = {
        "type": wsproto.SESSION_MOVED,
        "topics": 2,
        "pr_subscriptions": 1,
        "callbacks": 0,
        "handle": "agent",
    }
    client, requests = _client(relay, reply)
    assert anyio.run(client.move_session, NEW, OLD) is True
    assert requests == [
        {"type": wsproto.MOVE_SESSION, "session_id": NEW, "from_session_id": OLD}
    ]
    assert client.moved_from(NEW) == OLD


def test_move_session_with_an_old_server(relay: ModuleType) -> None:
    reply = {"type": wsproto.ERROR, "error": "unknown message type: move_session"}
    client, _ = _client(relay, reply)
    # The check ends: the server does not support move_session, so a retry cannot succeed.
    assert anyio.run(client.move_session, NEW, OLD) is True
    assert client.moved_from(NEW) is None


def test_move_session_retries_after_a_lost_connection(relay: ModuleType) -> None:
    client, _ = _client(relay, ConnectionError("server connection closed"))
    assert anyio.run(client.move_session, NEW, OLD) is False


def test_watch_moves_sends_one_request(
    relay: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    reply = {
        "type": wsproto.SESSION_MOVED,
        "topics": 0,
        "pr_subscriptions": 0,
        "callbacks": 0,
        "handle": "",
    }
    client, requests = _client(relay, reply)
    monkeypatch.setattr(relay, "MOVE_POLL_SECONDS", 0.01)
    looked: list[str] = []

    def fake_moved_from(session_id: str, *, cwd: str, since: float) -> str | None:
        looked.append(session_id)
        return OLD if len(looked) >= 2 else None

    monkeypatch.setattr(relay.session_move, "moved_from", fake_moved_from)

    async def scenario() -> None:
        with anyio.move_on_after(0.3):
            await client.watch_moves()

    anyio.run(scenario)
    assert len(requests) == 1
    assert client.moved_from(NEW) == OLD


def test_watch_moves_stops_after_its_window(
    relay: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, requests = _client(relay, {"type": wsproto.SESSION_MOVED})
    monkeypatch.setattr(relay, "MOVE_POLL_SECONDS", 0.01)
    monkeypatch.setattr(relay, "MOVE_WATCH_SECONDS", 0.05)
    looked: list[float] = []

    def fake_moved_from(session_id: str, *, cwd: str, since: float) -> str | None:
        looked.append(time.monotonic())
        return None

    monkeypatch.setattr(relay.session_move, "moved_from", fake_moved_from)

    async def scenario() -> None:
        with anyio.move_on_after(0.3):
            await client.watch_moves()

    started = time.monotonic()
    anyio.run(scenario)
    assert looked and max(looked) - started < 0.2
    assert requests == []


def test_old_process_steps_aside(relay: ModuleType) -> None:
    client, _ = _client(relay, {})
    client._registered_session = OLD
    client._mode = "pull"
    client._buffer = {"msg:x:1": {"content": "held", "meta": {}}}

    async def scenario() -> None:
        await client._dispatch_notify(
            "moved:1",
            "This session moved",
            {"kind": "session_moved", "session": NEW, "level": "direct"},
        )
        assert client._buffer == {}
        # A reconnect does not register the old id again.
        await client._register(client._ws, OLD)
        assert client._ws.sent[-1] == {"type": wsproto.REGISTER, "session_id": None}

    anyio.run(scenario)

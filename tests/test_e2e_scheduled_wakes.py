# vim: filetype=python
"""End-to-end tests for scheduled wakes: a spawned core, and the webhook
receiver of test_e2e_wake. See docs/specs/2026-12-15-scheduled-wakes.md."""

import asyncio
import json
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

import subspace_protocol as proto
from _harness import free_port, server_process
from _wsclient import Client as WsClient
from test_e2e_gateway import Stack, _text
from test_e2e_wake import GRACE, Hooks, _accounts_file, _core_env, _stack

pytestmark = pytest.mark.slow


@pytest.fixture(scope="module")
def hooks() -> Iterator[Hooks]:
    receiver = Hooks()
    thread = threading.Thread(target=receiver.server.serve_forever, daemon=True)
    thread.start()
    yield receiver
    receiver.server.shutdown()


class Core:
    def __init__(self, data_dir: Path, hooks: Hooks) -> None:
        self.data_dir: Path = data_dir
        self.tokens: dict[str, str] = _accounts_file(data_dir, hooks.port)
        self.port: int = free_port()
        self.env: dict = _core_env(self.port, data_dir)

    async def session(self, session_id: str) -> WsClient:
        client = await WsClient.open(self.port, self.tokens["sw"])
        await client.register(session_id)
        return client


@pytest.fixture(scope="module")
def core(tmp_path_factory: pytest.TempPathFactory, hooks: Hooks) -> Iterator[Core]:
    running = Core(tmp_path_factory.mktemp("sched"), hooks)
    with server_process(running.env):
        yield running


def _for(hooks: Hooks, session: str) -> list[dict]:
    return [c for c in hooks.calls("/sched") if c["body"]["session"] == session]


async def _wait_for(
    hooks: Hooks, session: str, count: int, timeout: float
) -> list[dict]:
    deadline = time.monotonic() + timeout
    while len(_for(hooks, session)) < count:
        if time.monotonic() > deadline:
            raise AssertionError(
                f"{session}: {len(_for(hooks, session))} of {count} wake(s)"
            )
        await asyncio.sleep(0.05)
    return _for(hooks, session)


async def _create(client: WsClient, session_id: str, **fields: object) -> dict:
    reply = await client.request(
        {"type": proto.WAKE_CREATE, "session_id": session_id, **fields}
    )
    assert reply["type"] == proto.WAKE_CREATED, reply
    return reply


def test_due_wake_reaches_an_offline_session(core: Core, hooks: Hooks) -> None:
    async def scenario() -> None:
        client = await core.session("sw-off")
        reply = await _create(
            client, "sw-off", prompt="look at upstream", delay_seconds=2
        )
        assert reply["wakeable"] is True and reply["tz"] == "UTC"
        wake_id = reply["id"]
        await client.close()

        [call] = await _wait_for(hooks, "sw-off", 1, 2 + GRACE + 3.0)
        body = call["body"]
        # The session has no handle, and wakes for its own wake all the same.
        assert body["handle"] == "" and body["account"] == "sw"
        assert body["pending"] == 1
        [item] = body["items"]
        assert item["kind"] == "wake" and item["id"] == wake_id
        assert body["reopen"] == {"reason": f"scheduled wake {wake_id}", "by": "sw-off"}
        assert "look at upstream" not in json.dumps(body)
        # The POST was accepted: no second one for the same fire.
        await asyncio.sleep(1.5)
        assert len(_for(hooks, "sw-off")) == 1

        # The resumed session connects and gets the wake.
        client = await core.session("sw-off")
        frame = await client.notify_of_kind("wake")
        assert frame["meta"]["wake_id"] == wake_id
        assert frame["content"].startswith(f"Scheduled wake {wake_id} that you set on")
        assert frame["content"].endswith("\n\nlook at upstream")
        await client.ack(frame)
        await asyncio.sleep(0.2)
        listed = await client.request({"type": proto.WAKE_LIST, "session_id": "sw-off"})
        assert listed["wakes"] == []
        await client.close()

    asyncio.run(scenario())


def test_connected_session_list_delete_and_legacy_frames(
    core: Core, hooks: Hooks
) -> None:
    async def scenario() -> None:
        client = await core.session("sw-on")
        daily = await _create(
            client,
            "sw-on",
            prompt="daily\nsecond line",
            cron="0 9 * * *",
            tz="America/Toronto",
        )
        assert daily["tz"] == "America/Toronto"
        listed = await client.request({"type": proto.WAKE_LIST, "session_id": "sw-on"})
        [info] = listed["wakes"]
        assert info["cron"] == "0 9 * * *" and info["next_at"] == daily["next_at"]
        assert (info["fires"], info["pending"]) == (0, False)
        reply = await client.request(
            {"type": proto.WAKE_DELETE, "session_id": "sw-on", "id": daily["id"]}
        )
        assert reply["type"] == proto.WAKE_DELETED and reply["deleted"] is True
        reply = await client.request(
            {"type": proto.WAKE_DELETE, "session_id": "sw-on", "id": daily["id"]}
        )
        assert reply["deleted"] is False

        # A connected session gets the wake on its connection, not a webhook.
        soon = await _create(client, "sw-on", prompt="now", delay_seconds=1)
        frame = await client.notify_of_kind("wake", timeout=5.0)
        assert frame["meta"]["wake_id"] == soon["id"]
        assert frame["meta"]["missed"] == 0 and "next_at" not in frame["meta"]
        await client.ack(frame)

        # The old schedule and list frames make and show a one-shot wake.
        reply = await client.request(
            {"type": proto.SCHEDULE, "session_id": "sw-on", "delay_seconds": 3600}
        )
        assert reply["type"] == proto.SCHEDULED, reply
        listed = await client.request({"type": proto.LIST, "session_id": "sw-on"})
        assert [i["id"] for i in listed["items"]] == [reply["id"]]

        # Bad requests get an error reply.
        reply = await client.request(
            {
                "type": proto.WAKE_CREATE,
                "session_id": "sw-on",
                "prompt": "p",
                "cron": "0 9 * * *",
                "delay_seconds": 5,
            }
        )
        assert reply["type"] == proto.ERROR and "exactly one" in reply["error"]
        await client.close()
        assert _for(hooks, "sw-on") == []

    asyncio.run(scenario())


def test_overdue_wakes_fire_once_after_a_restart(tmp_path: Path, hooks: Hooks) -> None:
    core = Core(tmp_path, hooks)
    ids: dict[str, str] = {}

    async def make() -> None:
        client = await core.session("sw-r")
        ids["hourly"] = (
            await _create(client, "sw-r", prompt="hourly", cron="0 * * * *")
        )["id"]
        ids["once"] = (await _create(client, "sw-r", prompt="once", delay_seconds=2))[
            "id"
        ]
        await client.close()

    with server_process(core.env):
        asyncio.run(make())
    # While the core is down, the hourly wake comes due three times.
    [path] = (tmp_path / "scheduled").glob(f"*/{ids['hourly']}.json")
    entry = json.loads(path.read_text())
    hour = time.time() // 3600 * 3600
    entry["next_at"] = hour - 2 * 3600
    path.write_text(json.dumps(entry))
    time.sleep(2.5)

    async def after_restart() -> None:
        [call] = await _wait_for(hooks, "sw-r", 1, GRACE + 4.0)
        assert {i["id"] for i in call["body"]["items"]} == set(ids.values())
        await asyncio.sleep(1.0)
        assert len(_for(hooks, "sw-r")) == 1
        client = await core.session("sw-r")
        frames = {}
        for _ in range(2):
            frame = await client.notify_of_kind("wake")
            frames[frame["meta"]["wake_id"]] = frame
        hourly = frames[ids["hourly"]]
        assert hourly["meta"]["missed"] == 2
        assert hourly["meta"]["due_at"] == hour
        assert hourly["meta"]["next_at"] == hour + 3600
        assert "2 earlier fire(s)" in hourly["content"]
        assert frames[ids["once"]]["meta"]["missed"] == 0
        for frame in frames.values():
            await client.ack(frame)
        await asyncio.sleep(0.2)
        await client.close()

    with server_process(core.env):
        asyncio.run(after_restart())
    # Acked: another restart fires nothing.
    with server_process(core.env):
        time.sleep(GRACE + 1.5)
    assert len(_for(hooks, "sw-r")) == 1


def test_gateway_tools(tmp_path: Path, hooks: Hooks) -> None:
    async def scenario(stack: Stack) -> None:
        async with stack.mcp("?handle=gw-sched", account="sw") as client:
            text = await _text(
                client,
                "wake_create",
                prompt="gateway wake",
                at="2099-03-01T09:00",
                tz="America/Toronto",
            )
            assert "First fire: 2099-03-01T09:00-05:00 (2099-03-01T14:00Z)" in text
            wake_id = text.split()[1]
            listed = await _text(client, "wake_list")
            assert f"- {wake_id}: at 2099-03-01T09:00-05:00" in listed
            assert listed.endswith(": gateway wake")
            assert await _text(client, "wake_delete", id=wake_id) == (
                f"Deleted wake {wake_id}."
            )
            text = await _text(client, "wake_create", prompt="soon", delay_seconds=1)
            assert "times are in UTC" in text
            await asyncio.sleep(2.0)
            batch = await _text(client, "catch_up")
            assert "Scheduled wake" in batch and batch.endswith("soon")
            assert (
                await _text(client, "wake_list")
                == "This session has no scheduled wakes."
            )
            text = await _text(client, "wake_create", prompt="p", at="tomorrow")
            assert "not an ISO 8601" in text

    with _stack(tmp_path, hooks) as stack:
        asyncio.run(scenario(stack))

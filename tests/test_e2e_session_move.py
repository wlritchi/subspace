# vim: filetype=python
"""End-to-end tests for move_session: the agent program moves a conversation to
a new session id, and the new session takes the old session's state."""

import asyncio
from collections.abc import Iterator

import pytest

import accounts
import subspace_protocol as proto
from _harness import free_port, server_env, server_process
from _wsclient import Client

pytestmark = pytest.mark.slow

MASTER = "master-test-token"
LIMITED: dict[str, str] = {}


@pytest.fixture(scope="module")
def port(tmp_path_factory: pytest.TempPathFactory) -> Iterator[int]:
    data_dir = tmp_path_factory.mktemp("move")
    token, credential_id, digest = accounts.new_token()
    LIMITED["token"] = token
    (data_dir / "accounts.toml").write_text(
        f"""
[[account]]
id = "lim"
permissions = ["schedule"]

[account.limits]
# The old name of the wakes limit, still read for one release.
callbacks = 1

[[account.credential]]
id = "{credential_id}"
secret_sha256 = "{digest}"
"""
    )
    p = free_port()
    env = server_env(p, data_dir)
    env["SUBSPACE_TOKEN"] = MASTER
    with server_process(env):
        yield p


async def _session(port: int, session_id: str, name: str = "") -> Client:
    client = await Client.open(port, MASTER)
    await client.register(session_id)
    if name:
        reply = await client.request({"type": proto.REGISTER_AGENT, "name": name})
        assert reply["type"] == proto.AGENT_OK, reply
    return client


async def _move(client: Client, new: str, old: str) -> dict:
    return await client.request(
        {"type": proto.MOVE_SESSION, "session_id": new, "from_session_id": old}
    )


def test_move_carries_state(port: int) -> None:
    async def scenario() -> None:
        sender = await _session(port, "mv1-sender", "mv1-sender")
        old = await _session(port, "mv1-old", "mv1-agent")
        reply = await old.request(
            {"type": proto.JOIN_CHANNEL, "channel": "mv1-chan", "threshold": "all"}
        )
        assert reply["type"] == proto.CHANNEL_JOINED, reply
        reply = await old.request(
            {
                "type": proto.WAKE_CREATE,
                "session_id": "mv1-old",
                "prompt": "look again",
                "cron": "0 9 * * *",
                "tz": "America/Toronto",
            }
        )
        assert reply["type"] == proto.WAKE_CREATED, reply
        wake_id = reply["id"]
        await old.close()
        # Sent while no process has the conversation.
        reply = await sender.request(
            {"type": proto.DM, "to": ["session:mv1-old"], "body": "while moving"}
        )
        assert reply["type"] == proto.POSTED, reply
        dm_context = reply["context"]

        new = await _session(port, "mv1-new")
        reply = await _move(new, "mv1-new", "mv1-old")
        assert reply["type"] == proto.SESSION_MOVED, reply
        assert reply["topics"] == 2
        assert reply["wakes"] == reply["callbacks"] == 1
        assert reply["handle"] == "mv1-agent"
        listed = await new.request({"type": proto.WAKE_LIST, "session_id": "mv1-new"})
        assert [w["id"] for w in listed["wakes"]] == [wake_id]
        assert listed["wakes"][0]["cron"] == "0 9 * * *"
        frame = await new.notify_of_kind("message")
        assert "while moving" in frame["content"]
        await new.ack(frame)

        # Messages for the old id, the handle or the channel reach the new id.
        reply = await sender.request(
            {"type": proto.DM, "to": ["session:mv1-old"], "body": "after by id"}
        )
        assert reply["context"] == dm_context
        frame = await new.notify_of_kind("message")
        assert "after by id" in frame["content"]
        reply = await sender.request(
            {"type": proto.DM, "to": ["mv1-agent"], "body": "after by handle"}
        )
        frame = await new.notify_of_kind("message")
        assert "after by handle" in frame["content"]
        reply = await sender.request(
            {"type": proto.POST, "channel": "mv1-chan", "body": "to the channel"}
        )
        assert reply["type"] == proto.POSTED, reply
        frame = await new.notify_of_kind("message")
        assert "to the channel" in frame["content"]

        reply = await new.request({"type": proto.WHOAMI})
        assert reply["handle"] == "mv1-agent"
        reply = await new.request({"type": proto.LIST, "session_id": "mv1-new"})
        assert len(reply["items"]) == 1
        reply = await new.request({"type": proto.LIST_SUBSCRIPTIONS})
        contexts = {s["context"] for s in reply["subscriptions"]}
        assert contexts == {"chan:mv1-chan", dm_context}
        thresholds = {s["context"]: s["threshold"] for s in reply["subscriptions"]}
        assert thresholds["chan:mv1-chan"] == "all"

        # The same move again changes nothing. Another session cannot take it.
        reply = await _move(new, "mv1-new", "mv1-old")
        assert reply["type"] == proto.SESSION_MOVED, reply
        assert (reply["topics"], reply["callbacks"], reply["handle"]) == (0, 0, "")
        other = await _session(port, "mv1-other")
        reply = await _move(other, "mv1-other", "mv1-old")
        assert reply["type"] == proto.ERROR
        assert "already moved" in reply["error"]
        reply = await _move(other, "mv1-other", "mv1-other")
        assert reply["type"] == proto.ERROR
        for client in (sender, new, other):
            await client.close()

    asyncio.run(scenario())


def test_old_connection_steps_aside(port: int) -> None:
    async def scenario() -> None:
        host = await _session(port, "mv2-old", "mv2-agent")
        new = await _session(port, "mv2-new")
        reply = await _move(new, "mv2-new", "mv2-old")
        assert reply["handle"] == "mv2-agent"
        frame = await host.notify_of_kind("session_moved")
        assert frame["meta"]["session"] == "mv2-new"
        assert frame["session_id"] == "mv2-old"
        reply = await host.request({"type": proto.WHOAMI})
        assert reply["session_id"] is None
        # A register of the old id, for example after a reconnect, gets the
        # notice again.
        await host.register("mv2-old")
        frame = await host.notify_of_kind("session_moved")
        assert frame["meta"]["session"] == "mv2-new"
        reply = await host.request({"type": proto.WHOAMI})
        assert reply["session_id"] is None
        await host.close()
        await new.close()

    asyncio.run(scenario())


def test_chained_and_unknown_moves(port: int) -> None:
    async def scenario() -> None:
        sender = await _session(port, "mv3-sender")
        a = await _session(port, "mv3-a")
        await a.close()
        b = await _session(port, "mv3-b")
        assert (await _move(b, "mv3-b", "mv3-a"))["type"] == proto.SESSION_MOVED
        await b.close()
        c = await _session(port, "mv3-c")
        assert (await _move(c, "mv3-c", "mv3-b"))["type"] == proto.SESSION_MOVED
        reply = await sender.request(
            {"type": proto.DM, "to": ["session:mv3-a"], "body": "to the first id"}
        )
        assert reply["type"] == proto.POSTED, reply
        frame = await c.notify_of_kind("message")
        assert "to the first id" in frame["content"]
        # An old id that the server never saw: nothing moves, but the link
        # stays for later messages.
        reply = await _move(c, "mv3-c", "mv3-never")
        assert reply["type"] == proto.SESSION_MOVED, reply
        assert reply["topics"] == 0
        await sender.request(
            {"type": proto.DM, "to": ["session:mv3-never"], "body": "unseen id"}
        )
        frame = await c.notify_of_kind("message")
        assert "unseen id" in frame["content"]
        await sender.close()
        await c.close()

    asyncio.run(scenario())


def test_move_respects_session_limits(port: int) -> None:
    async def scenario() -> None:
        clients = []
        for session_id in ("mv4-a", "mv4-b"):
            client = await Client.open(port, LIMITED["token"])
            await client.register(session_id)
            reply = await client.request(
                {
                    "type": proto.SCHEDULE,
                    "session_id": session_id,
                    "delay_seconds": 3600,
                }
            )
            assert reply["type"] == proto.SCHEDULED, reply
            clients.append(client)
        reply = await _move(clients[1], "mv4-b", "mv4-a")
        assert reply["type"] == proto.ERROR
        assert "wakes" in reply["error"]
        reply = await clients[1].request({"type": proto.LIST, "session_id": "mv4-b"})
        assert len(reply["items"]) == 1
        for client in clients:
            await client.close()

    asyncio.run(scenario())


def test_mention_of_the_old_id_counts_for_the_new_one(port: int) -> None:
    async def scenario() -> None:
        sender = await _session(port, "mv5-sender", "mv5-sender")
        old = await _session(port, "mv5-old", "mv5-agent")
        reply = await old.request({"type": proto.JOIN_CHANNEL, "channel": "mv5-chan"})
        assert reply["type"] == proto.CHANNEL_JOINED, reply
        await old.close()
        reply = await sender.request(
            {
                "type": proto.POST,
                "channel": "mv5-chan",
                "body": "for the agent",
                "mentions": ["mv5-agent"],
            }
        )
        assert reply["type"] == proto.POSTED, reply
        new = await _session(port, "mv5-new")
        reply = await _move(new, "mv5-new", "mv5-old")
        assert reply["type"] == proto.SESSION_MOVED, reply
        frame = await new.notify_of_kind("message")
        assert "for the agent" in frame["content"]
        assert frame["meta"]["level"] == "direct"
        await sender.close()
        await new.close()

    asyncio.run(scenario())

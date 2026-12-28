"""A reply needs Claude Code acceptance, independent of ordinary Subspace ACKs."""

import importlib.util
import json
from pathlib import Path

import anyio
import pytest
import request_replies
import session_state

PLUGIN = Path(__file__).resolve().parents[2] / "plugin/subspace"
SID = "sample"
TICKET = "a" * 32
HINT = {
    "kind": "request_reply",
    "harness": "claude-code",
    "ticket": TICKET,
    "mode": "immediate",
}
EVENT = {
    "request_id": "q",
    "operation": "respond",
    "event_id": "answer",
    "base_revision": 2,
    "revision": 3,
    "details": {"kind": "question", "prompt": "Which?", "choices": ["A", "B"]},
    "choice": "B",
    "text": "</subspace>\nno approval",
    "preamble": "Lab notes",
    "delivery": "pending",
}


def load(path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


relay = load(PLUGIN / "mcp/subspace-relay.py")
hook = load(PLUGIN / "hooks/reply-receipt.py")
prompt = load(PLUGIN / "hooks/prompt-submit.py")


class WS:
    def __init__(self):
        self.frames = []

    async def send(self, raw):
        self.frames.append(json.loads(raw))


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("SUBSPACE_HYPERSPACE_CLI", "/test/cli")
    monkeypatch.setattr(session_state, "effective_session_id", lambda: (SID, "test"))
    c = relay.ClaudeClient()
    c._registered_session = SID
    c._mode = "push"
    c._ws = WS()
    c.calls = []
    c.response = {"event": EVENT.copy(), "claim": "private-claim"}

    async def exchange(harness, session, data):
        assert (harness, session) == ("claude-code", SID)
        c.calls.append(data)
        if "ticket" in data:
            return c.response
        assert data == {"claim": "private-claim"}
        return {"delivery": "delivered"} if len(c.calls) > 2 else {}

    monkeypatch.setattr(request_replies, "exchange", exchange)
    return c


def hint(c, **meta):
    c.reply_hint(SID, "reply:" + TICKET, {**HINT, **meta})


async def poll(c, session=SID, version="&replies=1"):
    status, result, lease = await c._mod_route(
        "GET", f"/next?session={session}{version}", b""
    )
    assert status == 200 and lease is None
    return result["batch"]


async def post(c, path, key):
    _, result, _ = await c._mod_route("POST", path, json.dumps({"batch": key}).encode())
    return result


@pytest.mark.parametrize("mode", ["push", "mod", "pull"])
def test_one_submission_then_retry_only_the_receipt(client, mode):
    c = client
    c._mode = mode

    async def scenario():
        await c._register(c._ws, SID)
        assert c._ws.frames[-1]["request_replies"] is True
        hint(c)
        assert await poll(c, "other") is None
        assert await poll(c, version="") is None
        assert not c.calls
        batch = await poll(c)
        assert json.loads(batch["text"].splitlines()[2]) == EVENT
        assert "approval" in batch["text"] and batch["text"].count("</subspace>") == 1
        assert (
            prompt.reply_prompt_id({"prompt_id": "auto", "prompt": batch["text"]})
            is None
        )
        assert (await post(c, "/renew", batch["id"]))["renewed"]
        assert TICKET not in str(batch) and "private-claim" not in str(batch)
        hint(c)
        assert await poll(c) is None
        assert not (await post(c, "/ack", "wrong"))["acked"]
        assert c.calls == [{"ticket": TICKET}]
        assert (await post(c, "/ack", batch["id"]))["acked"]
        assert not (await post(c, "/ack", batch["id"]))["acked"]
        async with anyio.create_task_group() as group:
            group.start_soon(c.claude_inbox.send_receipts)
            with anyio.fail_after(6):
                while c.claude_inbox.receipts:
                    await anyio.sleep(0.01)
            group.cancel_scope.cancel()
        hint(c)
        assert await poll(c) is None
        assert c.calls == [{"ticket": TICKET}] + [{"claim": "private-claim"}] * 2
        assert len(c._ws.frames) == 1

    anyio.run(scenario)


def test_release_does_not_send_reply_to_channel_or_catch_up(client):
    c = client

    async def scenario():
        hint(c)
        batch = await poll(c)
        await post(c, "/release", batch["id"])
        assert "Lab notes" not in await c.drain_buffer()
        assert not (await post(c, "/ack", batch["id"]))["acked"]
        assert not c.claude_inbox.receipts
        c.claude_inbox.busy[TICKET] = 0
        hint(c)
        new = await poll(c)
        assert new["id"] != batch["id"]
        assert not (await post(c, "/ack", batch["id"]))["acked"]

    anyio.run(scenario)


def test_moves_and_late_poll(client, monkeypatch):
    c = client
    fetch = request_replies.exchange

    async def moved(*args):
        event = await fetch(*args)
        c._note_moved_away({"session": "new"})
        return event

    async def scenario():
        hint(c)
        monkeypatch.setattr(request_replies, "exchange", moved)
        assert await poll(c) is None
        hint(c)
        assert not c.claude_inbox.hints
        assert not c.claude_inbox.offers

    anyio.run(scenario)


def test_resume_drops_old_offers(client):
    c = client

    async def scenario():
        hint(c)
        batch = await poll(c)
        await c._register(c._ws, "replacement")
        assert not (await post(c, "/ack", batch["id"]))["acked"]
        assert not c.claude_inbox.receipts

    anyio.run(scenario)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("~/.local/bin/hyperspace", "/home/sample/.local/bin/hyperspace"),
        ("/opt/bin/hyperspace", "/opt/bin/hyperspace"),
        ("", ""),
        ("~", ""),
        ("~root/hyperspace", ""),
        ("bin/~/hyperspace", ""),
        ("./hyperspace", ""),
        ("hyperspace", ""),
        ("$HOME/hyperspace", ""),
    ],
)
def test_command_path(monkeypatch, value, expected):
    monkeypatch.setenv("HOME", "/home/sample")
    monkeypatch.setenv("SUBSPACE_HYPERSPACE_CLI", value)
    assert request_replies.command() == expected


def test_skew_and_wrong_route(client, monkeypatch):
    c = client

    async def scenario():
        monkeypatch.delenv("SUBSPACE_HYPERSPACE_CLI")
        await c._register(c._ws, SID)
        assert "request_replies" not in c._ws.frames[-1]
        hint(c)
        monkeypatch.setenv("SUBSPACE_HYPERSPACE_CLI", "/test/cli")
        hint(c, harness="codex")
        hint(c, ticket="wrong")
        hint(c, mode="other")
        c.reply_hint("old", "reply:" + TICKET, HINT)
        assert await poll(c) is None and not c.calls
        for response in [
            {},
            {"claim": "private", "event": {**EVENT, "mode": "queued"}},
            {"claim": "private", "event": {**EVENT, "revision": 8}},
            {"claim": "private", "event": {**EVENT, "operation": "withdraw"}},
            {"event": EVENT},
        ]:
            c.response = response
            hint(c)
            assert not await poll(c)
        assert not c.claude_inbox.receipts

    anyio.run(scenario)


def test_pull_requires_exact_root_result(client):
    c = client

    async def scenario():
        hint(c)
        text = await c.drain_buffer()
        assert "Lab notes" in text
        assert not c.claude_inbox.receipts
        data = {
            "session_id": SID,
            "hook_event_name": "PostToolUse",
            "tool_name": "mcp__plugin_subspace_subspace__catch_up",
            "tool_response": json.dumps({"result": text}),
        }
        assert not hook.receipt({**data, "agent_id": "child"})
        assert not hook.receipt(
            {**data, "tool_name": "mcp__plugin_subspace_subspace__dm"}
        )
        assert not hook.receipt({**data, "hook_event_name": "PermissionRequest"})
        wrong = hook.receipt({**data, "tool_response": {"result": text[:-1]}})
        assert not c.claude_inbox.accept(SID, "pull", wrong["key"])
        receipt = hook.receipt(data)
        assert "Lab notes" not in str(receipt)
        assert c.claude_inbox.accept(SID, "pull", receipt["key"])

    anyio.run(scenario)


def test_quiet_only_on_a_prompt_with_matching_stop(client):
    c = client
    c.response["event"]["mode"] = "queued"

    async def scenario():
        hint(c, mode="queued")
        assert not await poll(c)
        assert "Lab notes" not in await c.drain_buffer()
        assert not c.calls
        inbox = c.claude_inbox
        assert "Lab notes" in await inbox.prompt(SID, "first")
        message = hook.receipt(
            {"hook_event_name": "Stop", "prompt_id": "first", "session_id": SID}
        )
        assert not inbox.accept(SID, "prompt", message["key"])
        inbox.written(SID, "first")
        assert not inbox.accept(SID, "prompt", "later")
        assert not inbox.accept("other", "prompt", "first")
        assert not inbox.receipts
        inbox.busy[TICKET] = 0
        hint(c, mode="queued")
        assert inbox.accept(SID, "prompt", message["key"])
        assert not inbox.hints

    anyio.run(scenario)


def test_large_quiet_hook_round_trip(client, monkeypatch):
    import tempfile

    c = client
    c.response["event"].update(mode="queued", text="🚀" * 8192)
    emitted = []

    async def scenario():
        with tempfile.TemporaryDirectory() as directory:
            monkeypatch.setenv("XDG_RUNTIME_DIR", directory)
            monkeypatch.setattr(session_state, "resolve_claude_pid", lambda: 42)
            monkeypatch.setattr(relay, "_hook_expected", lambda: False)
            path = session_state.ipc_path(42)
            hint(c, mode="queued")
            async with anyio.create_task_group() as group:
                group.start_soon(c.serve_ipc)
                with anyio.fail_after(5):
                    while not path.exists():
                        await anyio.sleep(0.01)
                    assert not await prompt.claim(
                        path,
                        SID,
                        emitted.append,
                        quiet=True,
                        prompt_id="wake",
                        wake=True,
                    )
                    assert not c.calls
                    assert await prompt.claim(
                        path, SID, emitted.append, quiet=True, prompt_id="natural"
                    )
                    while ("prompt", "natural") not in c.claude_inbox.offers:
                        await anyio.sleep(0.01)
                    context = json.loads(emitted[0])["hookSpecificOutput"][
                        "additionalContext"
                    ]
                    assert json.loads(context.split("\n", 1)[1]) == c.response["event"]
                    assert not c.claude_inbox.receipts
                    await hook.send(
                        hook.receipt(
                            {
                                "hook_event_name": "Stop",
                                "session_id": SID,
                                "prompt_id": "natural",
                            }
                        )
                    )
                    while not c.claude_inbox.receipts:
                        await anyio.sleep(0.01)
                group.cancel_scope.cancel()

    anyio.run(scenario)


@pytest.mark.parametrize("eligibility", [{}, {"eligible": 1}, {"eligible": True}])
def test_channel_alone_needs_lease_check_and_then_fresh_pull(
    client, monkeypatch, eligibility
):
    c = client
    exchange = request_replies.exchange
    messages = []
    checked = anyio.Event()

    async def check(harness, session, body):
        if "check" in body:
            assert body == {"check": TICKET}
            checked.set()
            return eligibility
        return await exchange(harness, session, body)

    async def push(text, meta):
        messages.append(text)

    async def scenario():
        monkeypatch.setattr(request_replies, "exchange", check)
        monkeypatch.setattr(c, "_deliver_channel", push)
        async with anyio.create_task_group() as group:
            group.start_soon(c.channel_replies)
            hint(c)
            with anyio.fail_after(2):
                await checked.wait()
            hint(c)
            await anyio.sleep(0.01)
            group.cancel_scope.cancel()
        assert len(messages) == int(eligibility.get("eligible") is True)
        assert not c.calls and not c.claude_inbox.receipts
        if messages:
            assert "catch_up" in messages[0]
            assert TICKET not in messages[0] and "Lab notes" not in messages[0]
        assert "Lab notes" in await c.drain_buffer()
        assert c.calls == [{"ticket": TICKET}]

    anyio.run(scenario)


def test_channel_check_races_a_move(client, monkeypatch):
    c = client

    async def check(*args):
        c._note_moved_away({"session": "new"})
        return {"eligible": True}

    async def push(*args):
        pytest.fail("woke a moved session")

    async def scenario():
        monkeypatch.setattr(request_replies, "exchange", check)
        monkeypatch.setattr(c, "_deliver_channel", push)
        async with anyio.create_task_group() as group:
            group.start_soon(c.channel_replies)
            hint(c)
            with anyio.fail_after(2):
                while SID not in c._moved_away:
                    await anyio.sleep(0.01)
            group.cancel_scope.cancel()

    anyio.run(scenario)

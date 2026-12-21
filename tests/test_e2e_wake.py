# vim: filetype=python
"""End-to-end tests for webhook wake-up: a spawned core and gateway, and a
local HTTP server that stands in for the webhook receiver. See "Webhook
wake-up" in docs/specs/2026-10-10-remote-agent-mcp.md."""

import asyncio
import contextlib
import json
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import accounts
import subspace_protocol as proto
from _forges import FakeForgejo, forgejo_pr
from _harness import free_port, gateway_process, server_env, server_process
from _wsclient import Client as WsClient
from test_e2e_gateway import Stack, _text
from test_e2e_identity import MASTER

pytestmark = pytest.mark.slow

HOOK_KEY = "hook-key"
GRACE = 0.5
COOLDOWN = 3.0


class Hooks:
    """A webhook receiver that records each request. A path answers with the
    statuses queued for it, then 200. The body has a note for the core's log. A
    path in ``done`` answers as hyperspace does for a done session: 409 with
    verdict "done", until a wake carries ``reopen``."""

    def __init__(self) -> None:
        self.requests: list[dict] = []
        self.statuses: dict[str, list[int]] = {}
        self.done: set[str] = set()
        self._lock = threading.Lock()
        hooks = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 - http.server API
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length) or b"{}")
                with hooks._lock:
                    hooks.requests.append(
                        {
                            "path": self.path,
                            "headers": {k.lower(): v for k, v in self.headers.items()},
                            "body": body,
                            "at": time.monotonic(),
                        }
                    )
                    queued = hooks.statuses.get(self.path) or []
                    status = queued.pop(0) if queued else 200
                    done = self.path in hooks.done
                    if done and "reopen" in body:
                        hooks.done.discard(self.path)
                        done = False
                note = {"verdict": "queued"} if status < 300 else {"message": "no"}
                if done:
                    status = 409
                    note = {
                        "error": "session_done",
                        "verdict": "done",
                        "detail": "session done: handed off to sd-next",
                        "note": "handed off to sd-next",
                    }
                reply = json.dumps(note).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port: int = self.server.server_address[1]

    def calls(self, path: str) -> list[dict]:
        with self._lock:
            return [r for r in self.requests if r["path"] == path]

    async def wait_for(self, path: str, count: int, timeout: float) -> list[dict]:
        deadline = time.monotonic() + timeout
        while len(self.calls(path)) < count:
            if time.monotonic() > deadline:
                raise AssertionError(
                    f"{path}: {len(self.calls(path))} of {count} wake(s) after "
                    f"{timeout} s"
                )
            await asyncio.sleep(0.05)
        return self.calls(path)


def _accounts_file(data_dir: Path, hooks_port: int) -> dict[str, str]:
    token, credential_id, digest = accounts.new_token()
    base = f"http://127.0.0.1:{hooks_port}"
    webhooks = "".join(
        f'[[account.webhook]]\nhandle = "{handle}"\nurl = "{base}{path}"\n'
        f'key = "{HOOK_KEY}"\ngrace_seconds = {GRACE}\n'
        f"cooldown_seconds = {COOLDOWN}\n"
        for handle, path in (
            ("wk-bot", "/bot"),
            ("wk-wait", "/wait"),
            ("wk-flaky", "/flaky"),
            ("wk-gone", "/gone"),
            ("wk-restart", "/restart"),
            ("wk-pulled", "/pulled"),
        )
    )
    key_file = data_dir / "wk-file.key"
    key_file.write_text("file-key-1\n")
    webhooks += (
        f'[[account.webhook]]\nhandle = "wk-file"\nurl = "{base}/file"\n'
        f'key_file = "{key_file}"\ngrace_seconds = {GRACE}\ncooldown_seconds = 0\n'
    )
    # An account for scheduled wakes, with one webhook for all its sessions.
    sw_token, sw_id, sw_digest = accounts.new_token()
    (data_dir / "accounts.toml").write_text(
        f'[[account]]\nid = "ci"\nchannels = ["ops"]\n'
        f'[[account.credential]]\nid = "{credential_id}"\n'
        f'secret_sha256 = "{digest}"\n{webhooks}'
        '[[account]]\nid = "sw"\npermissions = ["messaging", "schedule"]\n'
        "min_wake_period_seconds = 0\n[account.limits]\nwakes = 5\n"
        f'[[account.credential]]\nid = "{sw_id}"\nsecret_sha256 = "{sw_digest}"\n'
        f'[[account.webhook]]\nurl = "{base}/sched"\nkey = "{HOOK_KEY}"\n'
        f"grace_seconds = {GRACE}\ncooldown_seconds = {COOLDOWN}\n"
    )
    return {"ci": token, "sw": sw_token}


def _core_env(core_port: int, data_dir: Path, retry: str = "0.2,0.2,0.2") -> dict:
    env = server_env(core_port, data_dir)
    env["SUBSPACE_TOKEN"] = MASTER
    env["SUBSPACE_WAKE_RETRY_SECONDS"] = retry
    return env


@pytest.fixture(scope="module")
def hooks() -> Iterator[Hooks]:
    receiver = Hooks()
    thread = threading.Thread(target=receiver.server.serve_forever, daemon=True)
    thread.start()
    yield receiver
    receiver.server.shutdown()


@contextlib.contextmanager
def _stack(data_dir: Path, hooks: Hooks) -> Iterator[Stack]:
    tokens = _accounts_file(data_dir, hooks.port)
    core_port = free_port()
    gateway_port = free_port()
    with (
        server_process(_core_env(core_port, data_dir)),
        gateway_process(core_port, gateway_port, linger_seconds="0.2"),
    ):
        yield Stack(core_port, gateway_port, data_dir, tokens)


@pytest.fixture(scope="module")
def stack(tmp_path_factory: pytest.TempPathFactory, hooks: Hooks) -> Iterator[Stack]:
    with _stack(tmp_path_factory.mktemp("wake"), hooks) as s:
        yield s


async def _dm(alice, to: str, body: str) -> int:
    reply = await alice.request({"type": proto.DM, "to": [to], "body": body})
    assert reply["type"] == proto.POSTED, reply
    return int(reply["ordinal"])


def test_offline_handle_is_woken(stack: Stack, hooks: Hooks) -> None:
    async def scenario() -> None:
        alice = await stack.local("wk-s1", "wk-alice")
        async with stack.mcp("?handle=wk-bot") as bot:
            await _text(bot, "join_channel", channel="ops")
        await alice.request({"type": proto.JOIN_CHANNEL, "channel": "ops"})

        agents = await alice.request({"type": proto.LIST_AGENTS})
        wakeable = {a["name"]: a.get("wakeable") for a in agents["agents"]}
        assert wakeable["wk-bot@ci"] is True
        assert wakeable["wk-alice"] is False

        # A channel post that does not address the bot is below its threshold.
        await alice.request({"type": proto.POST, "channel": "ops", "body": "fyi"})
        await asyncio.sleep(GRACE + 1.0)
        assert hooks.calls("/bot") == []

        first = await _dm(alice, "wk-bot@ci", "secret text")
        [wake] = await hooks.wait_for("/bot", 1, 5.0)
        assert wake["headers"]["authorization"] == f"Bearer {HOOK_KEY}"
        assert "secret text" not in json.dumps(wake["body"])
        assert wake["body"]["event"] == "wake"
        assert wake["body"]["account"] == "ci"
        assert wake["body"]["session"] == "@wk-bot"
        assert wake["body"]["handle"] == "wk-bot"
        assert wake["body"]["pending"] == 1
        [item] = wake["body"]["items"]
        assert item["short_id"] == f"#{first}"
        assert item["from"] == "wk-alice@default"
        assert item["level"] == "direct"

        # A second message inside the cooldown waits for the cooldown.
        second = await _dm(alice, "wk-bot@ci", "second")
        await asyncio.sleep(1.0)
        assert len(hooks.calls("/bot")) == 1
        calls = await hooks.wait_for("/bot", 2, COOLDOWN + 2.0)
        # The cooldown counts from just before the first POST, which reaches the
        # receiver a little later.
        assert calls[1]["at"] - calls[0]["at"] >= COOLDOWN - 0.5
        assert [i["short_id"] for i in calls[1]["body"]["items"]] == [f"#{second}"]

        # The agent pulls. After that, the grace time applies, not the cooldown.
        async with stack.mcp("?handle=wk-bot") as bot:
            batch = await _text(bot, "catch_up")
        assert "secret text" in batch and "second" in batch
        await _dm(alice, "wk-bot@ci", "third")
        await hooks.wait_for("/bot", 3, GRACE + 1.5)
        await alice.close()

    asyncio.run(scenario())


def test_no_wake_while_waiting(stack: Stack, hooks: Hooks) -> None:
    async def scenario() -> None:
        alice = await stack.local("wk-s2", "wk-alice2")
        async with stack.mcp("?handle=wk-wait") as bot:
            waiter = asyncio.create_task(
                _text(bot, "wait_for_messages", timeout_s=10.0)
            )
            await asyncio.sleep(0.5)
            await _dm(alice, "wk-wait@ci", "during the wait")
            assert "during the wait" in await waiter
        await asyncio.sleep(GRACE + 1.0)
        assert hooks.calls("/wait") == []
        await alice.close()

    asyncio.run(scenario())


def test_wake_retries_then_stops(stack: Stack, hooks: Hooks) -> None:
    hooks.statuses["/flaky"] = [500, 503]
    hooks.statuses["/gone"] = [404]

    async def scenario() -> None:
        alice = await stack.local("wk-s3", "wk-alice3")
        for handle in ("wk-flaky", "wk-gone"):
            async with stack.mcp(f"?handle={handle}") as bot:
                await _text(bot, "whoami")
        await asyncio.sleep(0.5)
        await _dm(alice, "wk-flaky@ci", "try again")
        await _dm(alice, "wk-gone@ci", "do not try again")
        await hooks.wait_for("/flaky", 3, 5.0)
        await hooks.wait_for("/gone", 1, 5.0)
        await asyncio.sleep(1.0)
        # 500 and 503 are tried again; the 200 ends it. A 404 is not.
        assert len(hooks.calls("/flaky")) == 3
        assert len(hooks.calls("/gone")) == 1
        await alice.close()

    asyncio.run(scenario())


def test_no_second_wake_after_a_core_restart(tmp_path: Path, hooks: Hooks) -> None:
    tokens = _accounts_file(tmp_path, hooks.port)
    core_port = free_port()
    gateway_port = free_port()
    env = _core_env(core_port, tmp_path)
    stack = Stack(core_port, gateway_port, tmp_path, tokens)

    async def first() -> None:
        alice = await stack.local("wk-s4", "wk-alice4")
        async with stack.mcp("?handle=wk-restart") as bot:
            await _text(bot, "whoami")
        await asyncio.sleep(0.5)
        await _dm(alice, "wk-restart@ci", "once")
        await hooks.wait_for("/restart", 1, 5.0)
        await alice.close()

    with gateway_process(core_port, gateway_port, linger_seconds="0.2"):
        with server_process(env):
            asyncio.run(first())
        with server_process(env):
            time.sleep(GRACE + 1.5)
    # The message is still unacked, but the first wake covered it.
    assert len(hooks.calls("/restart")) == 1


def test_no_retry_after_the_agent_pulled(tmp_path: Path, hooks: Hooks) -> None:
    hooks.statuses["/pulled"] = [500]
    tokens = _accounts_file(tmp_path, hooks.port)
    core_port = free_port()
    gateway_port = free_port()
    stack = Stack(core_port, gateway_port, tmp_path, tokens)

    async def scenario() -> None:
        alice = await stack.local("wk-s5", "wk-alice5")
        async with stack.mcp("?handle=wk-pulled") as bot:
            await _text(bot, "whoami")
            await asyncio.sleep(0.5)
            await _dm(alice, "wk-pulled@ci", "pull me")
            await hooks.wait_for("/pulled", 1, 5.0)
            # The agent pulls before the retry, then is offline again.
            assert "pull me" in await _text(bot, "catch_up")
        await asyncio.sleep(2.5)
        assert len(hooks.calls("/pulled")) == 1
        await alice.close()

    with (
        server_process(_core_env(core_port, tmp_path, retry="1.5")),
        gateway_process(core_port, gateway_port, linger_seconds="0.2"),
    ):
        asyncio.run(scenario())


def test_key_file_is_read_for_each_wake(stack: Stack, hooks: Hooks) -> None:
    async def scenario() -> None:
        alice = await stack.local("wk-s6", "wk-alice6")
        async with stack.mcp("?handle=wk-file") as bot:
            await _text(bot, "whoami")
        await asyncio.sleep(0.5)
        await _dm(alice, "wk-file@ci", "one")
        [first] = await hooks.wait_for("/file", 1, 5.0)
        assert first["headers"]["authorization"] == "Bearer file-key-1"
        # Rotate the key. The cooldown is 0, so the next message wakes again.
        (stack.data_dir / "wk-file.key").write_text("file-key-2\n")
        await _dm(alice, "wk-file@ci", "two")
        calls = await hooks.wait_for("/file", 2, 5.0)
        assert calls[1]["headers"]["authorization"] == "Bearer file-key-2"
        await alice.close()

    asyncio.run(scenario())


def test_account_webhook(tmp_path: Path, hooks: Hooks) -> None:
    """An entry with no handle wakes each session in the account that holds a
    handle. An entry for the handle takes precedence."""
    token, credential_id, digest = accounts.new_token()
    base = f"http://127.0.0.1:{hooks.port}"
    (tmp_path / "accounts.toml").write_text(
        f'[[account]]\nid = "team"\n'
        f'[[account.credential]]\nid = "{credential_id}"\n'
        f'secret_sha256 = "{digest}"\n'
        f'[[account.webhook]]\nurl = "{base}/team"\ngrace_seconds = {GRACE}\n'
        f'[[account.webhook]]\nhandle = "tm-own"\nurl = "{base}/own"\n'
        f"grace_seconds = {GRACE}\n"
    )
    core_port = free_port()
    gateway_port = free_port()
    stack = Stack(core_port, gateway_port, tmp_path, {"team": token})

    async def scenario() -> None:
        alice = await stack.local("tm-s1", "tm-alice")
        async with stack.mcp("?session=tm-run-1", account="team") as bot:
            reply = await _text(bot, "register_agent", name="tm-any")
            assert "Registered as 'tm-any'" in reply
        async with stack.mcp("?session=tm-run-2", account="team") as own:
            await _text(own, "register_agent", name="tm-own")

        agents = await alice.request({"type": proto.LIST_AGENTS})
        wakeable = {a["name"]: a.get("wakeable") for a in agents["agents"]}
        assert wakeable["tm-any@team"] is True
        assert wakeable["tm-own@team"] is True
        assert wakeable["tm-alice"] is False

        await asyncio.sleep(0.5)
        await _dm(alice, "tm-any@team", "for any")
        await _dm(alice, "tm-own@team", "for own")
        [team] = await hooks.wait_for("/team", 1, 5.0)
        [own] = await hooks.wait_for("/own", 1, 5.0)
        assert team["body"]["account"] == "team"
        assert team["body"]["session"] == "tm-run-1"
        assert team["body"]["handle"] == "tm-any"
        assert "authorization" not in team["headers"]
        assert own["body"]["session"] == "tm-run-2"
        assert own["body"]["handle"] == "tm-own"
        await asyncio.sleep(1.0)
        # The entry for tm-own took precedence: the account's webhook got one
        # wake only.
        assert len(hooks.calls("/team")) == 1
        await alice.close()

    with (
        server_process(_core_env(core_port, tmp_path)),
        gateway_process(core_port, gateway_port, linger_seconds="0.2"),
    ):
        asyncio.run(scenario())


def test_done_session_bounces_and_reopens(tmp_path: Path, hooks: Hooks) -> None:
    """A wake that hyperspace refuses because the session is done bounces the
    DM to its sender with the outcome note, and keeps it. A DM with ``reopen``
    asks hyperspace to reopen the session, without the cooldown, and the session
    then gets both messages."""
    token, credential_id, digest = accounts.new_token()
    base = f"http://127.0.0.1:{hooks.port}"
    (tmp_path / "accounts.toml").write_text(
        f'[[account]]\nid = "team"\n'
        f'[[account.credential]]\nid = "{credential_id}"\n'
        f'secret_sha256 = "{digest}"\n'
        f'[[account.webhook]]\nurl = "{base}/sd"\ngrace_seconds = {GRACE}\n'
        "cooldown_seconds = 300\n"
    )
    hooks.done.add("/sd")
    core_port = free_port()

    async def scenario() -> None:
        warden = await WsClient.open(core_port, token)
        await warden.register("sd-warden")
        await asyncio.sleep(0.5)
        first = await _dm(warden, "session:sd-old", "please accept a handoff")
        [refused] = await hooks.wait_for("/sd", 1, 5.0)
        assert "reopen" not in refused["body"]
        bounce = await warden.notify_of_kind("message")
        assert bounce["meta"]["from"] == "system"
        assert (
            f"#{first} to session:sd-old not delivered yet: session done: "
            "handed off to sd-next"
        ) in bounce["content"]

        # The reopen needs exactly one recipient in the sender's account.
        for frame, error in (
            ({"to": ["session:sd-old", "session:sd-x"]}, "exactly one recipient"),
            ({"to": ["session:sd-old"], "reopen": "a\nb"}, "one non-empty line"),
        ):
            reply = await warden.request(
                {"type": proto.DM, "body": "x", "reopen": "go", **frame}
            )
            assert error in reply["error"], reply

        reply = await warden.request(
            {
                "type": proto.DM,
                "to": ["session:sd-old"],
                "body": "take it now",
                "reopen": "accept the handoff",
            }
        )
        assert reply["type"] == proto.POSTED, reply
        # The cooldown (300 s) does not delay a reopen.
        reopened = (await hooks.wait_for("/sd", 2, 5.0))[1]
        assert reopened["body"]["reopen"] == {
            "reason": "accept the handoff",
            "by": "sd-warden",
        }
        old = await WsClient.open(core_port, token)
        await old.register("sd-old")
        bodies = [(await old.notify_of_kind("message"))["content"] for _ in range(2)]
        assert "please accept a handoff" in bodies[0]
        assert "take it now" in bodies[1]
        for client in (warden, old):
            await client.close()

    with server_process(_core_env(core_port, tmp_path)):
        asyncio.run(scenario())


def test_dm_by_session_id_wakes_a_session_with_no_handle(
    tmp_path: Path, hooks: Hooks
) -> None:
    """A DM to ``session:<id>`` wakes that session through the account's webhook,
    also when the server has not seen the id and the session holds no handle. An
    @here in a channel does not wake a session with no handle."""
    token, credential_id, digest = accounts.new_token()
    base = f"http://127.0.0.1:{hooks.port}"
    (tmp_path / "accounts.toml").write_text(
        f'[[account]]\nid = "team"\n'
        f'[[account.credential]]\nid = "{credential_id}"\n'
        f'secret_sha256 = "{digest}"\n'
        f'[[account.webhook]]\nurl = "{base}/sid"\ngrace_seconds = {GRACE}\n'
    )
    core_port = free_port()

    async def scenario() -> None:
        old = await WsClient.open(core_port, token)
        await old.register("sw-old-2")  # no handle
        reply = await old.request({"type": proto.JOIN_CHANNEL, "channel": "sw-room"})
        assert reply["type"] == proto.CHANNEL_JOINED, reply
        await old.close()
        warden = await WsClient.open(core_port, token)
        await warden.register("sw-warden")  # no handle
        await asyncio.sleep(0.5)
        await _dm(warden, "session:sw-old-1", "please accept a handoff")
        [call] = await hooks.wait_for("/sid", 1, 5.0)
        assert call["body"]["session"] == "sw-old-1"
        assert call["body"]["handle"] == ""
        assert call["body"]["pending"] == 1
        reply = await warden.request(
            {
                "type": proto.POST,
                "channel": "sw-room",
                "body": "all",
                "severity": "high",
            }
        )
        assert reply["type"] == proto.POSTED, reply
        await asyncio.sleep(GRACE * 3)
        assert len(hooks.calls("/sid")) == 1
        await warden.close()

    with server_process(_core_env(core_port, tmp_path)):
        asyncio.run(scenario())


def test_dm_by_session_id_across_accounts_wakes(tmp_path: Path, hooks: Hooks) -> None:
    """A DM from a granted account to ``session:<id>@default`` wakes the session
    through the default account's webhook, with the sender as the recipient sees
    it."""
    phone_token, phone_id, phone_digest = accounts.new_token()
    base = f"http://127.0.0.1:{hooks.port}"
    (tmp_path / "accounts.toml").write_text(
        f'[[account]]\nid = "default"\n'
        f'[[account.webhook]]\nurl = "{base}/xdefault"\ngrace_seconds = {GRACE}\n'
        f'[[account]]\nid = "owner"\npermissions = ["messaging"]\n'
        f'session_accounts = ["default"]\n'
        f'[[account.credential]]\nid = "{phone_id}"\n'
        f'secret_sha256 = "{phone_digest}"\n'
    )
    core_port = free_port()

    async def scenario() -> None:
        phone = await WsClient.open(core_port, phone_token)
        await phone.register("xw-phone")  # no handle
        await asyncio.sleep(0.5)
        reply = await phone.request(
            {"type": proto.DM, "to": ["session:xw-stopped@default"], "body": "go"}
        )
        assert reply["type"] == proto.POSTED, reply
        [call] = await hooks.wait_for("/xdefault", 1, 5.0)
        assert call["body"]["account"] == "default"
        assert call["body"]["session"] == "xw-stopped"
        assert call["body"]["pending"] == 1
        [item] = call["body"]["items"]
        assert item["from"] == "(unnamed@owner)"
        assert item["short_id"] == f"#{reply['ordinal']}"
        assert "go" not in json.dumps(call["body"])
        # The woken session connects and gets the message.
        stopped = await WsClient.open(core_port, MASTER)
        await stopped.register("xw-stopped")
        frame = await stopped.notify_of_kind("message")
        assert frame["meta"]["account"] == "owner"
        assert "go" in frame["content"]
        await phone.close()
        await stopped.close()

    with server_process(_core_env(core_port, tmp_path)):
        asyncio.run(scenario())


async def _register_harness(client: WsClient, session_id: str, harness: object) -> None:
    await client.send(
        {"type": proto.REGISTER, "session_id": session_id, "harness": harness}
    )
    # register has no reply; a whoami round trip orders it.
    await client.request({"type": proto.WHOAMI})


def test_harness_in_wake_url_and_body(tmp_path: Path, hooks: Hooks) -> None:
    """The core keeps the harness that each register names, also across a
    restart, and puts it in the wake body and in place of ``{harness}`` in the
    URL. A new session with no harness or a harness that is not valid gets
    ``claude-code``. A later register with no harness keeps the harness."""
    token, credential_id, digest = accounts.new_token()
    base = f"http://127.0.0.1:{hooks.port}"
    (tmp_path / "accounts.toml").write_text(
        f'[[account]]\nid = "team"\n'
        f'[[account.credential]]\nid = "{credential_id}"\n'
        f'secret_sha256 = "{digest}"\n'
        f'[[account.webhook]]\nurl = "{base}/hv/{{harness}}"\n'
        f"grace_seconds = {GRACE}\n"
    )
    core_port = free_port()
    env = _core_env(core_port, tmp_path)

    async def first() -> None:
        client = await WsClient.open(core_port, token)
        await _register_harness(client, "hv-agy", "agy")
        await client.register("hv-plain")  # no harness
        await client.register("hv-agy")  # no harness: hv-agy stays agy
        await _register_harness(client, "hv-bad", "Not/Valid")
        await _register_harness(client, "hv-switch", "agy")
        # A later register of the same session changes the harness.
        await _register_harness(client, "hv-switch", "other.v2")
        await client.close()

    async def second() -> None:
        warden = await WsClient.open(core_port, token)
        await warden.register("hv-warden")
        await asyncio.sleep(GRACE)
        for session_id in ("hv-agy", "hv-plain", "hv-bad", "hv-switch"):
            await _dm(warden, f"session:{session_id}", "wake up")
        [agy] = await hooks.wait_for("/hv/agy", 1, 5.0)
        assert agy["body"]["session"] == "hv-agy"
        assert agy["body"]["harness"] == "agy"
        default = await hooks.wait_for("/hv/claude-code", 2, 5.0)
        assert {c["body"]["session"] for c in default} == {"hv-plain", "hv-bad"}
        assert {c["body"]["harness"] for c in default} == {"claude-code"}
        [switch] = await hooks.wait_for("/hv/other.v2", 1, 5.0)
        assert switch["body"]["session"] == "hv-switch"
        assert switch["body"]["harness"] == "other.v2"
        await warden.close()

    with server_process(env):
        asyncio.run(first())
    # The harness persists with the session record.
    with server_process(env):
        asyncio.run(second())


@pytest.mark.parametrize("shared", [False, True])
def test_offline_pr_wake(tmp_path: Path, hooks: Hooks, shared: bool) -> None:
    """A Codex thread with no handle gets a merge even if its relay was the
    last one to disconnect. A second subscriber gets the same event live."""
    path = f"/pr-{shared}/codex"
    (tmp_path / "accounts.toml").write_text(
        '[[account]]\nid = "default"\n[[account.webhook]]\n'
        f'url = "http://127.0.0.1:{hooks.port}/pr-{shared}/{{harness}}"\n'
        f"grace_seconds = {GRACE}\ncooldown_seconds = 0\n"
    )
    port = free_port()
    subscribe = {
        "type": proto.SUBSCRIBE_FORGEJO_PR,
        "owner": "owner",
        "repo": "repo",
        "number": 5,
    }
    listing = {"type": proto.LIST_FORGEJO_PR_SUBSCRIPTIONS}

    async def scenario() -> None:
        thread = await WsClient.open(port, MASTER)
        await thread.send(
            {"type": proto.REGISTER, "session_id": "thread", "harness": "codex"}
        )
        assert (await thread.request(subscribe))["type"] == proto.SUBSCRIBED
        if shared:
            peer = await WsClient.open(port, MASTER)
            await peer.register("peer")
            assert (await peer.request(subscribe))["type"] == proto.SUBSCRIBED
        # Order the detach before changing the PR.
        await thread.register("")
        await thread.close()
        fj.set_pr(merged=True, state="closed", merged_by={"login": "alice"})
        if shared:
            live = await peer.notify()
            await peer.ack(live)
            assert (await peer.request(listing))["items"] == []
            await peer.close()

        [request] = await hooks.wait_for(path, 1, 5)
        body = request["body"]
        assert body["session"] == "thread" and body["harness"] == "codex"
        assert body["handle"] == "" and "reopen" not in body
        assert body["pending"] == 1 and "alice" not in json.dumps(body)
        [item] = body["items"]
        assert item["kind"] == "pr"
        # Reconnect without acking. The event is still pending, but even a
        # restart must not send another wake for it.
        resumed = await WsClient.open(port, MASTER)
        await resumed.register("thread")
        event = await resumed.notify()
        assert event["meta"]["kind"] == "pr_merged"
        assert event["id"] == item["id"]
        if shared:
            assert event["id"] == live["id"]
        assert resumed.notifies.empty()
        await resumed.close()

    async def resume() -> None:
        await asyncio.sleep(GRACE + 0.5)
        assert len(hooks.calls(path)) == 1
        resumed = await WsClient.open(port, MASTER)
        await resumed.register("thread")
        event = await resumed.notify()
        assert event["id"] == hooks.calls(path)[0]["body"]["items"][0]["id"]
        await resumed.ack(event)
        assert (await resumed.request(listing))["items"] == []
        await resumed.close()
        again = await WsClient.open(port, MASTER)
        await again.register("thread")
        assert again.notifies.empty()
        await again.close()

    with FakeForgejo(5, forgejo_pr(5)) as fj:
        env = server_env(port, tmp_path, forgejo_url=fj.api_url, poll_seconds="0.25")
        env["SUBSPACE_TOKEN"] = MASTER
        with server_process(env):
            asyncio.run(scenario())
        with server_process(env):
            asyncio.run(resume())

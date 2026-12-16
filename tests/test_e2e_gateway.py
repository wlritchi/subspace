# vim: filetype=python
"""End-to-end tests for the remote-agent gateway: a spawned core and a spawned
gateway, driven by the MCP SDK's client. See
docs/specs/2026-10-10-remote-agent-mcp.md."""

import asyncio
import contextlib
import importlib.util
import sys
import threading
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import httpx2
import pytest
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from websockets.sync.server import ServerConnection, serve

import subspace_protocol as proto
from _harness import free_port, gateway_process, server_env, server_process
from _wsclient import Client as WsClient
from test_e2e_identity import MASTER, _accounts_file

pytestmark = pytest.mark.slow


class Stack:
    def __init__(
        self, core_port: int, gateway_port: int, data_dir: Path, tokens: dict
    ) -> None:
        self.core_port: int = core_port
        self.gateway_port: int = gateway_port
        self.data_dir: Path = data_dir
        self.tokens: dict[str, str] = tokens

    def url(self, query: str = "") -> str:
        return f"http://127.0.0.1:{self.gateway_port}/mcp{query}"

    @contextlib.asynccontextmanager
    async def mcp(
        self, query: str = "", account: str = "ci", mode: str = "auto"
    ) -> AsyncIterator[Client]:
        http = httpx2.AsyncClient(
            headers={"Authorization": f"Bearer {self.tokens[account]}"},
            timeout=httpx2.Timeout(30, read=60),
        )
        async with http:
            transport = streamable_http_client(url=self.url(query), http_client=http)
            async with Client(transport, mode=mode) as client:
                yield client

    async def local(self, session_id: str, name: str) -> WsClient:
        client = await WsClient.open(self.core_port, MASTER)
        await client.register(session_id)
        reply = await client.request({"type": proto.REGISTER_AGENT, "name": name})
        assert reply["type"] == proto.AGENT_OK, reply
        return client


@contextlib.contextmanager
def _stack(
    data_dir: Path, gateway_port: int | None = None, **gateway_settings: str
) -> Iterator[Stack]:
    tokens = _accounts_file(data_dir)
    core_port = free_port()
    env = server_env(core_port, data_dir)
    env["SUBSPACE_TOKEN"] = MASTER
    env["SUBSPACE_ACCOUNTS_CHECK_SECONDS"] = "0.2"
    gateway_port = gateway_port or free_port()
    with server_process(env):
        with gateway_process(core_port, gateway_port, **gateway_settings):
            yield Stack(core_port, gateway_port, data_dir, tokens)


@pytest.fixture(scope="module")
def stack(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Stack]:
    with _stack(tmp_path_factory.mktemp("gateway")) as s:
        yield s


async def _text(client: Client, tool: str, **arguments: object) -> str:
    result = await client.call_tool(tool, arguments)
    return "\n".join(getattr(c, "text", "") for c in result.content)


def test_http_auth(stack: Stack) -> None:
    async def scenario() -> None:
        async with httpx2.AsyncClient() as http:
            health = await http.get(f"http://127.0.0.1:{stack.gateway_port}/healthz")
            assert health.status_code == 200
            body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
            for headers in (
                {},
                {"Authorization": "Bearer nope"},
                {"Authorization": f"Bearer {MASTER}"},
                {"Authorization": "Bearer ssp_abcdefghijkl_" + "x" * 40},
            ):
                reply = await http.post(stack.url(), json=body, headers=headers)
                assert reply.status_code == 401, headers
                assert reply.headers["www-authenticate"].startswith("Bearer")
                # No public URL is set, so OAuth is off.
                assert "resource_metadata" not in reply.headers["www-authenticate"]
            metadata = await http.get(
                f"http://127.0.0.1:{stack.gateway_port}"
                "/.well-known/oauth-authorization-server"
            )
            assert metadata.status_code == 404
            reply = await http.post(
                stack.url(),
                json=body,
                headers={
                    "Authorization": f"Bearer {stack.tokens['ci']}",
                    "Origin": "https://evil.example",
                },
            )
            assert reply.status_code == 403

    asyncio.run(scenario())


def test_core_going_away_is_not_a_refusal() -> None:
    def going_away(ws: ServerConnection) -> None:
        ws.recv()
        ws.close(1001, "going away")

    core_port = free_port()
    gateway_port = free_port()
    with serve(going_away, "127.0.0.1", core_port) as core:
        threading.Thread(target=core.serve_forever, daemon=True).start()
        with gateway_process(core_port, gateway_port, core_retry_seconds="1"):

            async def scenario() -> None:
                body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
                headers = {"Authorization": "Bearer ssp_abcdefghijkl_" + "x" * 40}
                url = f"http://127.0.0.1:{gateway_port}/mcp"
                async with httpx2.AsyncClient() as http:
                    # A second try must not get a cached refusal (401).
                    for _ in range(2):
                        reply = await http.post(url, json=body, headers=headers)
                        assert reply.status_code == 503, reply.text

            asyncio.run(scenario())
        core.shutdown()


def test_gateway_waits_for_a_core_that_starts(tmp_path: Path) -> None:
    tokens = _accounts_file(tmp_path)
    core_port = free_port()
    gateway_port = free_port()
    env = server_env(core_port, tmp_path)
    env["SUBSPACE_TOKEN"] = MASTER
    with (
        gateway_process(core_port, gateway_port, core_retry_seconds="30"),
        contextlib.ExitStack() as core,
    ):
        stack = Stack(core_port, gateway_port, tmp_path, tokens)

        async def call() -> str:
            async with stack.mcp("?handle=late-bot") as client:
                return await _text(client, "whoami")

        async def scenario() -> None:
            # The request must wait, not fail, while no core runs.
            pending = asyncio.create_task(call())
            await asyncio.sleep(1.0)
            assert not pending.done()
            await asyncio.to_thread(core.enter_context, server_process(env))
            assert "handle: late-bot" in await pending

        asyncio.run(scenario())


def test_tools_follow_permissions(stack: Stack) -> None:
    async def scenario() -> None:
        async with stack.mcp("?handle=perm-bot") as client:
            names = {t.name for t in (await client.list_tools()).tools}
        assert {"post", "dm", "catch_up", "whoami", "attach"} <= names
        assert "subscribe_github_pr" not in names
        assert "wake_create" not in names and "wake_list" not in names

    asyncio.run(scenario())


def test_messaging_round_trip(stack: Stack) -> None:
    async def scenario() -> None:
        alice = await stack.local("gw-s1", "gw-alice")
        await alice.request({"type": proto.JOIN_CHANNEL, "channel": "ops"})
        async with stack.mcp("?handle=gw-bot") as bot:
            who = await _text(bot, "whoami")
            assert "account: ci" in who and "handle: gw-bot" in who
            reply = await _text(
                bot,
                "post",
                channel="ops",
                body="build red",
                mentions=["gw-alice@default"],
            )
            assert "Posted #" in reply
            frame = await alice.notify_of_kind("message")
            assert "gw-bot@ci: build red" in frame["content"]

            sent = await alice.request(
                {"type": proto.DM, "to": ["gw-bot@ci"], "body": "on it?"}
            )
            first = await _text(bot, "catch_up")
            assert "gw-alice@default: on it?" in first
            assert "[direct]" in first
            # Acked when the pull returns it.
            status = await alice.request(
                {"type": proto.MESSAGE_STATUS, "target": f"#{sent['ordinal']}"}
            )
            assert status["delivered"] == ["gw-bot@ci"]
            assert "No new notifications." in await _text(bot, "catch_up")

            reply = await _text(bot, "join_channel", channel="secret")
            assert "forbidden: channel" in reply
        await alice.close()

    asyncio.run(scenario())


def test_structured_results(stack: Stack) -> None:
    """whoami, dm and message_status declare an outputSchema and give
    structuredContent next to the same text as before. A core error gives
    isError and {"error": ...}."""

    async def scenario() -> None:
        target = await stack.local("sr-t1", "sr-target")
        async with stack.mcp("?session=sr-phone", account="owner") as phone:
            tools = {t.name: t for t in (await phone.list_tools()).tools}
            for name, fields in (
                ("whoami", {"account", "session_accounts", "session_id"}),
                ("dm", {"id", "ordinal", "context", "to"}),
                ("message_status", {"id", "delivered", "pending", "reactions"}),
            ):
                schema = tools[name].output_schema
                assert schema is not None, name
                assert fields <= set(schema["properties"]), name

            result = await phone.call_tool("whoami", {})
            assert not result.is_error
            assert result.content[0].text.startswith("account: owner (no label)")
            assert "session: sr-phone" in result.content[0].text
            assert result.structured_content == {
                "account": "owner",
                "label": "",
                "permissions": ["messaging"],
                "channels": None,
                "max_severity": "normal",
                "session_accounts": ["default"],
                "session_id": "sr-phone",
                "handle": "",
                "connections": 1,
            }

            to = ["session:sr-t1@default"]
            result = await phone.call_tool("dm", {"to": to, "body": "from the app"})
            assert not result.is_error
            sent = result.structured_content
            assert result.content[0].text == (
                f"Sent #{sent['ordinal']} to session:sr-t1@default."
            )
            assert sent["id"].startswith("msg:dm:")
            assert sent["context"] == "dm:session:sr-phone@owner,sr-target@default"
            assert sent["to"] == ["sr-target@default"]
            frame = await target.notify_of_kind("message")
            assert frame["meta"]["account"] == "owner"
            assert "from the app" in frame["content"]

            result = await phone.call_tool(
                "message_status", {"message_id": f"#{sent['ordinal']}"}
            )
            assert not result.is_error
            status = result.structured_content
            assert status["id"] == sent["id"]
            assert status["reactions"] == []
            [entry] = status["delivered"] + status["pending"]
            assert entry["name"] == "sr-target@default"
            assert entry["connected"] is True
            assert isinstance(entry["last_seen"], float)
            assert result.content[0].text.startswith("Delivered: ")

            result = await phone.call_tool("message_status", {"message_id": "#999999"})
            assert result.is_error
            assert result.structured_content == {"error": "unknown message '#999999'"}
            assert result.content[0].text == (
                "Could not get the status: unknown message '#999999'"
            )
        async with stack.mcp("?session=sr-bot") as bot:
            result = await bot.call_tool("dm", {"to": to, "body": "x"})
            assert result.is_error
            assert result.structured_content == {"error": "forbidden: session_accounts"}
            assert result.content[0].text == (
                "Could not send the DM: forbidden: session_accounts"
            )
            result = await bot.call_tool("whoami", {})
            assert result.structured_content["session_accounts"] == []
        async with stack.mcp(account="owner") as unattached:
            result = await unattached.call_tool("whoami", {})
            # No session fields when the request names no session.
            assert set(result.structured_content) == {
                "account",
                "label",
                "permissions",
                "channels",
                "max_severity",
                "session_accounts",
            }
        await target.close()

    asyncio.run(scenario())


def test_wait_for_messages(stack: Stack) -> None:
    async def scenario() -> None:
        alice = await stack.local("wait-s1", "wait-alice")
        async with stack.mcp("?handle=wait-bot") as bot:
            await _text(bot, "whoami")  # attach, so the handle exists

            async def later() -> None:
                await asyncio.sleep(0.5)
                await alice.request(
                    {"type": proto.DM, "to": ["wait-bot@ci"], "body": "ping"}
                )

            task = asyncio.create_task(later())
            loop = asyncio.get_running_loop()
            start = loop.time()
            reply = await _text(bot, "wait_for_messages", timeout_s=20)
            assert "wait-alice@default: ping" in reply
            assert loop.time() - start < 10
            await task
            reply = await _text(bot, "wait_for_messages", timeout_s=0.2)
            assert "No new notifications." in reply
        await alice.close()

    asyncio.run(scenario())


def test_session_by_header_and_by_id(stack: Stack) -> None:
    async def scenario() -> None:
        async with stack.mcp("?session=run-42") as bot:
            who = await _text(bot, "whoami")
            assert "session: run-42" in who
            assert "handle: (none" in who
            reply = await _text(bot, "register_agent", name="run-bot")
            assert "Registered as 'run-bot' in account 'ci'" in reply
            assert "handle: run-bot" in await _text(bot, "whoami")

    asyncio.run(scenario())


def test_invalid_session_is_not_an_empty_inbox(stack: Stack) -> None:
    async def scenario() -> None:
        for query in ("?handle=BAD", "?session=bad%20id"):
            async with stack.mcp(query) as bot:
                for tool in ("whoami", "catch_up", "wait_for_messages"):
                    reply = await _text(bot, tool)
                    assert "Could not attach:" in reply, reply
        async with stack.mcp(mode="legacy") as bot:
            assert "Could not attach:" in await _text(bot, "attach", handle="BAD")
            assert "handle: recovered-bot" in await _text(
                bot, "attach", handle="recovered-bot"
            )

    asyncio.run(scenario())


def test_attach_needs_a_session(stack: Stack) -> None:
    async def scenario() -> None:
        async with stack.mcp() as modern:
            reply = await _text(modern, "post", channel="ops", body="x")
            assert "names no session" in reply
            reply = await _text(modern, "attach", handle="modern-bot")
            assert "does not keep an MCP session" in reply
        async with stack.mcp(mode="legacy") as legacy:
            reply = await _text(legacy, "attach", handle="legacy-bot")
            assert "handle: legacy-bot" in reply
            reply = await _text(legacy, "post", channel="ops", body="hello")
            assert "Posted #" in reply

    asyncio.run(scenario())


def test_unpulled_items_come_back_after_gateway_restart(tmp_path: Path) -> None:
    tokens = _accounts_file(tmp_path)
    core_port = free_port()
    env = server_env(core_port, tmp_path)
    env["SUBSPACE_TOKEN"] = MASTER
    s = Stack(core_port, free_port(), tmp_path, tokens)
    with server_process(env):

        async def first() -> None:
            alice = await s.local("lb-s1", "lb-alice")
            async with s.mcp("?handle=lb-bot") as bot:
                await _text(bot, "whoami")
                await alice.request(
                    {"type": proto.DM, "to": ["lb-bot@ci"], "body": "pulled"}
                )
                await asyncio.sleep(0.3)
                assert "pulled" in await _text(bot, "catch_up")
                await alice.request(
                    {"type": proto.DM, "to": ["lb-bot@ci"], "body": "not pulled"}
                )
                await asyncio.sleep(0.3)
            await alice.close()

        with gateway_process(core_port, s.gateway_port) as old_gateway:
            asyncio.run(first())
        assert old_gateway.poll() is not None

        port = free_port()
        with gateway_process(s.core_port, port):
            s.gateway_port = port

            async def second() -> None:
                async with s.mcp("?handle=lb-bot") as bot:
                    await _text(bot, "whoami")
                    await asyncio.sleep(0.3)
                    batch = await _text(bot, "catch_up")
                    assert "not pulled" in batch
                    assert "lb-alice@default: pulled" not in batch

            asyncio.run(second())


def test_pulled_batch_does_not_come_back_after_idle_reap(tmp_path: Path) -> None:
    with _stack(tmp_path, idle_seconds="1") as s:

        async def scenario() -> None:
            alice = await s.local("ir-s1", "ir-alice")
            async with s.mcp("?handle=ir-bot") as bot:
                await _text(bot, "whoami")
                await alice.request(
                    {"type": proto.DM, "to": ["ir-bot@ci"], "body": "seen once"}
                )
                await asyncio.sleep(0.3)
                assert "seen once" in await _text(bot, "catch_up")
                # The gateway forgets the idle session. The pull acked the
                # batch, so the core does not send it again.
                await asyncio.sleep(3.0)
                assert "No new notifications." in await _text(bot, "catch_up")
            await alice.close()

        asyncio.run(scenario())


def test_idle_reaper_survives_revocation_during_close(monkeypatch) -> None:
    path = Path(__file__).resolve().parents[1] / "server" / "subspace-gateway.py"
    spec = importlib.util.spec_from_file_location("gateway_reaper_test", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)

    async def scenario() -> None:
        gateway = module.Gateway()
        gateway.idle_seconds = 0
        closing = asyncio.Event()
        release = asyncio.Event()

        class DelayedClose:
            async def close(self) -> None:
                closing.set()
                await release.wait()

        first = gateway.session("test-token", "first")
        gateway.session("test-token", "second")
        first.ws = DelayedClose()
        reaper = asyncio.create_task(gateway.reap_idle())
        try:
            await asyncio.wait_for(closing.wait(), 3)
            gateway.forget_token("test-token")
            release.set()
            # An entry later in the reaper's snapshot has disappeared. The
            # reaper must survive and collect a newly idle session next pass.
            gateway.session("another-token", "third")
            for _ in range(200):
                if reaper.done():
                    reaper.result()
                if not gateway.sessions:
                    break
                await asyncio.sleep(0.02)
            assert not gateway.sessions
            assert not reaper.done()
        finally:
            release.set()
            reaper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reaper

    asyncio.run(scenario())


def test_revoked_credential(tmp_path: Path) -> None:
    with _stack(tmp_path, token_cache_seconds="0.2") as s:

        async def scenario() -> None:
            async with s.mcp("?handle=rv-bot") as bot:
                assert "handle: rv-bot" in await _text(bot, "whoami")
            (s.data_dir / "accounts.toml").write_text('[[account]]\nid = "ci"\n')
            await asyncio.sleep(1.0)
            async with httpx2.AsyncClient() as http:
                reply = await http.post(
                    s.url("?handle=rv-bot"),
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                    headers={"Authorization": f"Bearer {s.tokens['ci']}"},
                )
                assert reply.status_code == 401

        asyncio.run(scenario())


def test_failed_auth_limit_uses_trusted_forwarded_entry(tmp_path: Path) -> None:
    with _stack(tmp_path, auth_failures_per_minute="2", trust_forwarded="1") as s:

        async def scenario() -> None:
            body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
            bad = {"Authorization": "Bearer ssp_abcdefghijkl_" + "x" * 40}
            async with httpx2.AsyncClient() as http:
                codes = []
                for n in range(4):
                    # The client controls the first entries; the proxy adds the last.
                    headers = {**bad, "X-Forwarded-For": f"spoof-{n}, 10.0.0.1"}
                    reply = await http.post(s.url(), json=body, headers=headers)
                    codes.append(reply.status_code)
                assert codes == [401, 401, 429, 429]
                # A valid token from the blocked address is refused too.
                reply = await http.post(
                    s.url("?handle=x"),
                    json=body,
                    headers={
                        "Authorization": f"Bearer {s.tokens['ci']}",
                        "X-Forwarded-For": "10.0.0.1",
                    },
                )
                assert reply.status_code == 429
                # Another address is not affected.
                reply = await http.post(
                    s.url(), json=body, headers={**bad, "X-Forwarded-For": "10.0.0.2"}
                )
                assert reply.status_code == 401

        asyncio.run(scenario())


def test_offline_between_calls(tmp_path: Path) -> None:
    with _stack(tmp_path, linger_seconds="0.2") as s:

        async def scenario() -> None:
            alice = await s.local("oc-s1", "oc-alice")
            async with s.mcp("?handle=oc-bot") as bot:
                await _text(bot, "whoami")
                await asyncio.sleep(0.6)
                agents = await alice.request({"type": proto.LIST_AGENTS})
                [entry] = [a for a in agents["agents"] if a["name"] == "oc-bot@ci"]
                assert entry["connected"] is False
                await alice.request(
                    {"type": proto.DM, "to": ["oc-bot@ci"], "body": "while away"}
                )
                # The pull right after the reconnect sees what was pending.
                assert "while away" in await _text(bot, "catch_up")
                # The copy for redeliver outlives the connection.
                await asyncio.sleep(0.6)
                assert "while away" in await _text(bot, "catch_up", redeliver=True)
            await alice.close()

        asyncio.run(scenario())


def test_redeliver_after_a_lost_result(stack: Stack) -> None:
    async def scenario() -> None:
        alice = await stack.local("rd-s1", "rd-alice")
        async with stack.mcp("?handle=rd-bot") as bot:
            await _text(bot, "whoami")
            await alice.request({"type": proto.DM, "to": ["rd-bot@ci"], "body": "one"})
            await asyncio.sleep(0.3)
            assert "one" in await _text(bot, "catch_up")  # pretend this was lost
            await alice.request({"type": proto.DM, "to": ["rd-bot@ci"], "body": "two"})
            await asyncio.sleep(0.3)
            again = await _text(bot, "catch_up", redeliver=True)
            assert "one" in again and "two" in again
            assert "No new notifications." in await _text(bot, "catch_up")
        await alice.close()

    asyncio.run(scenario())

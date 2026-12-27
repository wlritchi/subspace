#!/usr/bin/env python3
# vim: filetype=python
"""agy PreInvocation hook: before each model call, claim the items that the
subspace relay holds for this conversation, and put them into the call as
system messages.

The relay holds items when it has no route to send them with (see
docs/specs/2026-12-10-agy-plugin.md in the subspace repo). The claim has a
"done" step: the relay acks the items only after this hook has written them.
Hyperspace replies also need a matching PostInvocation. If this hook ends
early, Hyperspace can offer the reply again after its claim expires.

The relay also says when the agent should run subspace-agy-connect, which
gives the relay the route, and when the turn can have started before agy
loaded the subspace tools. The hook then adds that request or that notice.

agy runs this hook with the agy process as its parent and the plugin root as
its working directory. stdlib only: it runs before each model call, and must
be fast.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from pathlib import Path

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PLUGIN_ROOT / "lib"))

import agy_state  # noqa: E402
import hook_ipc  # noqa: E402

# The relay starts with the agy process. After this long, a missing socket
# means that no relay comes, so the hook does not wait for one.
RELAY_START_SECONDS = 30.0
# How long to wait for the socket: longer while the relay can still be on its
# way up, because the first model call of a resumed session must get the items
# that wait for it.
CONNECT_SECONDS = 1.0
STARTING_CONNECT_SECONDS = 10.0
# The first sync can take 5 s and the local delivery CLI at most 10 s.
# Leave room for both inside the hook timeout, even on a cold start.
REPLY_SECONDS = 17.0


def connect_request(plugin_root: Path) -> str:
    command = plugin_root / "bin" / "subspace-agy-connect"
    return (
        f"Run `{command}` once with run_command. It lets subspace messages reach "
        "this session while it is idle. Then continue with your task."
    )


NEW_TURN_REQUEST = (
    "The subspace tools (MCP server subspace_subspace, for example register_agent "
    "and dm) can be missing from your tool list in this turn: agy started this "
    "turn before they loaded. If you need a subspace tool and it is not in your "
    "tool list, do not search for it and do not set a timer. Do what you can "
    "without it, then end this turn. When the turn ends, the subspace plugin "
    "starts a new turn, which has the subspace tools."
)


def build_output(reply: dict, plugin_root: Path) -> dict:
    """The hook output for the relay's reply to a claim."""
    steps: list[dict] = []
    content = reply.get("content")
    if reply.get("count") and isinstance(content, str) and content:
        # Only the plain text: agy drops the whole output if a field has a
        # type that it does not expect, and the relay then acks items that
        # the model never got.
        steps.append({"systemMessage": {"systemMessage": content}})
    # Keep the Hyperspace record separate from ordinary notifications. An
    # older hook ignores this field and cannot confirm the record.
    record = reply.get("request_reply")
    if isinstance(record, str) and record:
        steps.append({"systemMessage": {"systemMessage": record}})
    if reply.get("ask_connect"):
        steps.append({"systemMessage": {"systemMessage": connect_request(plugin_root)}})
    if reply.get("ask_new_turn"):
        steps.append({"systemMessage": {"systemMessage": NEW_TURN_REQUEST}})
    return {"injectSteps": steps} if steps else {}


def _write(output: dict) -> None:
    sys.stdout.write(json.dumps(output) + "\n")
    sys.stdout.flush()


async def claim(
    socket_path: Path,
    conversation_id: str,
    plugin_root: Path,
    connect_seconds: float = CONNECT_SECONDS,
    invocation_num: int | None = None,
    initial_steps: int | None = None,
) -> bool:
    """Claim, write the output, and confirm. Returns False if nothing was
    written."""
    connection = await hook_ipc.connect(
        socket_path, time.monotonic() + connect_seconds, limit=2 << 20
    )
    if connection is None:
        return False
    reader, writer = connection
    written = False
    try:
        await hook_ipc.send(
            writer,
            {
                "type": "claim",
                "conversation_id": conversation_id,
                "invocation_num": invocation_num,
                "initial_steps": initial_steps,
            },
        )
        # An escaped Unicode request with all its choices can exceed the
        # default 64 KiB line limit. Bound it, but do not truncate the event.
        line = await asyncio.wait_for(reader.readline(), REPLY_SECONDS)
        reply = json.loads(line)
        if not isinstance(reply, dict) or reply.get("type") != "claimed":
            return False
        output = build_output(reply, plugin_root)
        if not output:
            return False
        _write(output)
        written = True
        record = reply.get("request_reply")
        if isinstance(record, str) and record:
            await hook_ipc.send(writer, {"type": "done", "reply_written": True})
        elif reply.get("count"):
            await hook_ipc.send(writer, {"type": "done"})
        return True
    # asyncio.TimeoutError: before Python 3.11, wait_for does not raise TimeoutError.
    except (OSError, asyncio.TimeoutError, ValueError):
        # With no "done", the relay keeps the items for the next claim.
        return written
    finally:
        await hook_ipc.close(writer)


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except ValueError:
        payload = {}
    conversation_id = (
        payload.get("conversationId") if isinstance(payload, dict) else None
    )
    # 0 at the first model call of a turn.
    invocation_num = payload.get("invocationNum") if isinstance(payload, dict) else None
    if not isinstance(invocation_num, int):
        invocation_num = None
    initial_steps = None
    if (
        isinstance(payload, dict)
        and payload.get("rootConversationId") == conversation_id
    ):
        initial_steps = payload.get("initialNumSteps")
    data_dir = os.environ.get("PLUGIN_DATA")
    agy_pid = os.getppid()
    written = False
    # Another user could put a socket in a directory that is not private, and
    # inject text into the model call.
    if (
        isinstance(conversation_id, str)
        and conversation_id
        and data_dir
        and agy_state.make_private_dir(Path(data_dir))
    ):
        socket_path = agy_state.relay_socket(Path(data_dir), agy_pid)
        # If the age is not known, do not treat agy as starting. Otherwise each
        # model call could wait for a socket that never appears.
        age = agy_state.process_age(agy_pid)
        starting = age is not None and age < RELAY_START_SECONDS
        if socket_path.exists() or starting:
            plugin_root = Path(os.environ.get("PLUGIN_ROOT") or PLUGIN_ROOT)
            wait = STARTING_CONNECT_SECONDS if starting else CONNECT_SECONDS
            written = asyncio.run(
                claim(
                    socket_path,
                    conversation_id,
                    plugin_root,
                    wait,
                    invocation_num,
                    initial_steps,
                )
            )
    if not written:
        _write({})


if __name__ == "__main__":
    main()

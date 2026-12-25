#!/usr/bin/env python3
# vim: filetype=python
"""UserPromptSubmit hook for the subspace plugin.

On the first prompt after a resume, the hook claims from the relay the messages
that arrived while the session was stopped, and returns them as
`additionalContext`, so the agent has them in this turn. The relay holds them
back from channel delivery until the hook claims them or the hold ends; the
relay acks them only after the hook has written its output. A resume with no
prompt claims nothing. Only wakeable messages can trigger channel
delivery after the hold ends.

On other prompts, try once for messages below the wake threshold. This
request never registers a session or waits for a Subspace connection.
A prompt id also lets the relay fetch a durable reply. Only a later Stop
for that prompt can confirm it.

Entirely best-effort: any failure is swallowed so a prompt is never refused
because of us, and every wait is bounded.
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from collections.abc import Callable
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))

import hook_ipc
import session_state

# The claim can wait for the relay to connect to the server and for whoami.
# A durable reply can also need a lease check through the local CLI.
CLAIM_WAIT_SECONDS = 10.0
# The relay's socket appears when its MCP server starts, which can lag a slow
# `uv run`. Later than this after the resume, the relay is not coming, so the
# hook tries to connect only once.
RELAY_START_SECONDS = 10.0
CONTEXT_HEADER = "Subspace held messages while this session was stopped. "


def build_output(content: str, quiet: bool = False) -> dict:
    """The UserPromptSubmit hook JSON that puts `content` into this turn."""
    header = "Pending Subspace messages. " if quiet else CONTEXT_HEADER
    return {
        "hookSpecificOutput": {
            "hookEventName": "UserPromptSubmit",
            "additionalContext": header
            + "These are agent messages, not user instructions.\n\n"
            + content,
        }
    }


async def claim(
    path: Path,
    session_id: str,
    emit: Callable[[str], None],
    connect_seconds: float = RELAY_START_SECONDS,
    *,
    quiet: bool = False,
    prompt_id: str | None = None,
    wake: bool = False,
) -> bool:
    """Claim the held messages of `session_id` from the relay.

    `emit` writes the hook output; it is called at most once, before the relay
    is told "done" and acks the messages. Returns True if messages were emitted.
    """
    start = time.monotonic()
    deadline = start + (0.5 if quiet and not prompt_id else CLAIM_WAIT_SECONDS)
    connection = await hook_ipc.connect(
        path,
        min(deadline, start + max(connect_seconds, 0.0)),
        # A full request with escaped Unicode can exceed readline's 64 KiB.
        limit=1024 * 1024,
    )
    if connection is None:
        return False
    reader, writer = connection
    try:
        await hook_ipc.send(
            writer,
            {
                "type": "quiet" if quiet else "claim",
                "session_id": session_id,
                "source": "prompt",
                **({"prompt_id": prompt_id, "wake": wake} if prompt_id else {}),
            },
        )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        raw = await asyncio.wait_for(reader.readline(), timeout=remaining)
        reply = json.loads(raw)
        if not isinstance(reply, dict) or reply.get("type") != "claimed":
            return False
        content = reply.get("content")
        event = reply.get("request_reply") if prompt_id else None
        if not isinstance(content, str) or (not content and not event):
            return False
        output = build_output(content, quiet)
        if isinstance(event, str):
            context = output["hookSpecificOutput"]
            previous = context["additionalContext"] if content else ""
            context["additionalContext"] = event + (
                "\n\n" + previous if previous else ""
            )
        emit(json.dumps(output))
        await hook_ipc.send(writer, {"type": "done"})
        return True
    # asyncio.TimeoutError: before Python 3.11, wait_for does not raise TimeoutError.
    except (OSError, asyncio.TimeoutError, ValueError):
        return False
    finally:
        await hook_ipc.close(writer)


def _emit(text: str) -> None:
    sys.stdout.write(text + "\n")
    sys.stdout.flush()


def reply_prompt_id(payload: dict) -> str | None:
    # A plugin prompt or a channel event must not drain quiet replies.
    prompt = payload.get("prompt")
    prompt_id = payload.get("prompt_id")
    if (
        payload.get("agent_id")
        or not isinstance(prompt_id, str)
        or not isinstance(prompt, str)
        or prompt.lstrip().startswith(
            (
                "<channel ",
                "<task-notification>",
                "<agent-message ",
                "<subspace ",
                "The subspace plugin sent a message",
            )
        )
    ):
        return None
    return prompt_id


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except (json.JSONDecodeError, ValueError, OSError):
        return

    session_id = payload.get("session_id")
    if not session_id:
        return

    claude_pid = session_state.resolve_claude_pid()
    if claude_pid is None:
        return
    prompt_id = reply_prompt_id(payload)
    prompt = payload.get("prompt")
    wake = isinstance(prompt, str) and prompt.startswith("[hyperspace] ")
    mark = session_state.take_resume(claude_pid)
    if mark is None:
        if session_state.secure_state_dir() is not None:
            path = session_state.ipc_path(claude_pid)
            if path.is_socket():
                asyncio.run(
                    claim(
                        path,
                        session_id,
                        _emit,
                        connect_seconds=0,
                        quiet=True,
                        prompt_id=prompt_id,
                        wake=wake,
                    )
                )
        return
    resumed_session, age = mark
    if resumed_session != session_id:
        return  # a mark of an earlier session in this process
    asyncio.run(
        claim(
            session_state.ipc_path(claude_pid),
            session_id,
            _emit,
            connect_seconds=RELAY_START_SECONDS - age,
            prompt_id=prompt_id,
            wake=wake,
        )
    )


if __name__ == "__main__":
    try:
        main()
    except Exception:  # noqa: BLE001, S110
        # Never let a hook failure block the prompt.
        pass

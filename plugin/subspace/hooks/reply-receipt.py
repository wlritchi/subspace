#!/usr/bin/env python3
"""Report a matching root prompt or catch_up result to the local relay.

Never forward hook text, the tool input, or a permission decision.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))

import hook_ipc
import session_state


def receipt(payload: dict) -> dict | None:
    sid = payload.get("session_id")
    if not isinstance(sid, str) or not sid or payload.get("agent_id"):
        return None
    if payload.get("hook_event_name") == "Stop":
        prompt = payload.get("prompt_id")
        if isinstance(prompt, str) and prompt:
            return {"type": "prompt", "session_id": sid, "key": prompt}
    if payload.get("hook_event_name") != "PostToolUse" or payload.get(
        "tool_name"
    ) not in (
        "mcp__plugin_subspace_subspace__catch_up",
        "mcp__subspace__catch_up",
    ):
        return None
    response = payload.get("tool_response")
    if isinstance(response, str):
        try:
            response = json.loads(response)
        except ValueError:
            return None
    if not isinstance(response, dict) or not isinstance(response.get("result"), str):
        return None
    digest = hashlib.sha256(response["result"].encode()).hexdigest()
    return {"type": "pull", "session_id": sid, "key": digest}


async def send(message: dict) -> None:
    pid = session_state.resolve_claude_pid()
    if pid is None or session_state.secure_state_dir() is None:
        return
    connection = await hook_ipc.connect(session_state.ipc_path(pid), time.monotonic())
    if connection:
        _, writer = connection
        try:
            await hook_ipc.send(writer, message)
        finally:
            await hook_ipc.close(writer)


if __name__ == "__main__":
    try:
        message = receipt(json.load(sys.stdin))
        if message:
            asyncio.run(send(message))
    except Exception:  # noqa: BLE001, S110
        pass  # A lost hook must never block the prompt or tool.

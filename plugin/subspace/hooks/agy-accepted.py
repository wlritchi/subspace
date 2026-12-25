#!/usr/bin/env python3
"""Report a completed invocation or a successful catch_up tool result.
Send only correlation data, never the tool output or the hook input.
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))

import agy_state


def evidence(payload: dict) -> dict | None:
    session = payload.get("conversationId")
    if (
        not isinstance(session, str)
        or not session
        or session != payload.get("rootConversationId")
        or payload.get("error")
    ):
        return None
    event = payload.get("hookEventName")
    if event == "PostInvocation":
        return {
            "type": "invoked",
            "conversation_id": session,
            "invocation_num": payload.get("invocationNum"),
            "initial_steps": payload.get("initialNumSteps"),
        }
    if event == "PostToolUse":
        result = payload.get("result")
        if isinstance(result, str) and result:
            return {
                "type": "pulled",
                "conversation_id": session,
                "digest": hashlib.sha256(result.encode()).hexdigest(),
            }
    return None


def main() -> None:
    try:
        payload = json.load(sys.stdin)
        request = evidence(payload) if isinstance(payload, dict) else None
        directory = os.environ.get("PLUGIN_DATA")
        if (
            not request
            or not directory
            or not agy_state.make_private_dir(Path(directory))
        ):
            return
        path = agy_state.relay_socket(Path(directory), os.getppid())
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(1.0)
            conn.connect(str(path))
            conn.sendall(json.dumps(request).encode() + b"\n")
    except (OSError, ValueError):
        pass  # No evidence. Hyperspace can offer the reply again.


if __name__ == "__main__":
    main()

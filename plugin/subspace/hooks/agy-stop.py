#!/usr/bin/env python3
# vim: filetype=python
"""agy Stop hook: tell the subspace relay that a turn of this conversation
ended. If that turn had no subspace tools, the relay then starts a new turn,
which has them (see "The tools" in docs/specs/2026-12-10-agy-plugin.md in the
subspace repo).

The hook writes nothing: no output lets the agent stop. It does not wait for
the relay. stdlib only.
"""

from __future__ import annotations

import json
import os
import socket
import sys
from pathlib import Path

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PLUGIN_ROOT / "lib"))

import agy_state  # noqa: E402

CONNECT_SECONDS = 1.0


def notify(socket_path: Path, conversation_id: str) -> bool:
    """Send the stop to the relay. Returns False if no relay took it."""
    request = {"type": "stop", "conversation_id": conversation_id}
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(CONNECT_SECONDS)
            conn.connect(str(socket_path))
            conn.sendall(json.dumps(request).encode() + b"\n")
    except OSError:
        return False
    return True


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except ValueError:
        return
    conversation_id = (
        payload.get("conversationId") if isinstance(payload, dict) else None
    )
    data_dir = os.environ.get("PLUGIN_DATA")
    # The same check as the PreInvocation hook: the socket must be in a
    # directory that only this user can write.
    if (
        not isinstance(conversation_id, str)
        or not conversation_id
        or not data_dir
        or not agy_state.make_private_dir(Path(data_dir))
    ):
        return
    socket_path = agy_state.relay_socket(Path(data_dir), os.getppid())
    if socket_path.exists():
        notify(socket_path, conversation_id)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
# vim: filetype=python
"""agy PreToolUse hook (matcher run_command): allow the exact command line of
subspace-agy-connect, so that it needs no approval in modes that would ask.

For each other tool call the hook writes nothing. agy reads an empty object
`{}` as a deny, and no output as no decision.

stdlib only.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

PLUGIN_ROOT = Path(__file__).resolve().parent.parent


def connect_command(plugin_root: Path) -> str:
    return str(plugin_root / "bin" / "subspace-agy-connect")


def decision(payload: object, plugin_root: Path) -> dict | None:
    """{"decision": "allow"} for the connect command, else None."""
    if not isinstance(payload, dict):
        return None
    call = payload.get("toolCall")
    if not isinstance(call, dict) or call.get("name") != "run_command":
        return None
    args = call.get("args")
    command = args.get("CommandLine") if isinstance(args, dict) else None
    if isinstance(command, str) and command.strip() == connect_command(plugin_root):
        return {"decision": "allow"}
    return None


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except ValueError:
        return
    plugin_root = Path(os.environ.get("PLUGIN_ROOT") or PLUGIN_ROOT)
    result = decision(payload, plugin_root)
    if result is not None:
        sys.stdout.write(json.dumps(result) + "\n")


if __name__ == "__main__":
    main()

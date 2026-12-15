# vim: filetype=python
"""What the relay and the setup command need to know about the Codex CLI:
where its app-server daemon listens, whether the relay runs under that
daemon, and the user-level hooks that start and feed the relay.

The design is docs/specs/2026-12-15-codex-plugin.md in the subspace repo.

stdlib only, so the setup command runs with a plain python3.
"""

import json
import os
import tempfile
from pathlib import Path

# The name of the relay's MCP server in codex-mcp.json. The hooks name it.
SERVER_NAME = "subspace"
SESSION_START_TOOL = "codex_session_start"
CLAIM_TOOL = "codex_claim"
# The hook events whose output can carry the claimed items to the model.
CLAIM_EVENTS = ("UserPromptSubmit", "PostToolUse")

# The relay is a child of `uv`, which is a child of the server that has the
# thread. A few more levels allow for a wrapper.
_MAX_ANCESTOR_DEPTH = 8


def codex_home(environ: dict[str, str] | None = None) -> Path:
    """$CODEX_HOME, or ~/.codex."""
    env = os.environ if environ is None else environ
    value = env.get("CODEX_HOME")
    return Path(value) if value else Path.home() / ".codex"


def daemon_socket(home: Path) -> Path:
    """The control socket of the app-server daemon: JSON-RPC over a WebSocket
    on a Unix socket."""
    return home / "app-server-control" / "app-server-control.sock"


def daemon_pid_file(home: Path) -> Path:
    return home / "app-server-daemon" / "daemon.pid"


def read_daemon_pid(home: Path) -> tuple[int, int | None] | None:
    """The daemon's (pid, start ticks), from its pid file. The file is JSON
    with "pid" and "processIdentity.startTicks"; a bare number also counts.
    None if the file is missing or not valid."""
    try:
        raw = daemon_pid_file(home).read_text()
    except OSError:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if isinstance(data, int) and not isinstance(data, bool):
        return (data, None) if data > 1 else None
    if not isinstance(data, dict):
        return None
    pid = data.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 1:
        return None
    identity = data.get("processIdentity")
    ticks = identity.get("startTicks") if isinstance(identity, dict) else None
    if not isinstance(ticks, int) or isinstance(ticks, bool):
        ticks = None
    return pid, ticks


def _stat_fields(pid: int, proc: Path) -> list[str] | None:
    """The fields of /proc/<pid>/stat after the command name: index 0 is the
    state, 1 the parent pid, 19 the start time."""
    try:
        content = (proc / str(pid) / "stat").read_text(errors="replace")
    except OSError:
        return None
    try:
        rest = content[content.rindex(")") + 1 :]
    except ValueError:
        return None
    fields = rest.split()
    return fields if len(fields) >= 20 else None


def is_under_daemon(pid: int, home: Path, proc: Path = Path("/proc")) -> bool:
    """True if the daemon of `home` is an ancestor of `pid`. A relay in an
    embedded app-server (`codex --no-daemon`) has the TUI process as its
    ancestor instead. A start time in the pid file that does not match the
    process with that pid means a stale file: a recycled pid is not the
    daemon."""
    daemon = read_daemon_pid(home)
    if daemon is None:
        return False
    daemon_pid, daemon_ticks = daemon
    if daemon_ticks is not None:
        fields = _stat_fields(daemon_pid, proc)
        if fields is None or fields[19] != str(daemon_ticks):
            return False
    current = pid
    for _ in range(_MAX_ANCESTOR_DEPTH):
        fields = _stat_fields(current, proc)
        if fields is None:
            return False
        try:
            parent = int(fields[1])
        except ValueError:
            return False
        if parent == daemon_pid:
            return True
        if parent <= 1:
            return False
        current = parent
    return False


# --------------------------------------------------------------------------- #
# The user-level hooks
# --------------------------------------------------------------------------- #


def hooks_path(home: Path) -> Path:
    return home / "hooks.json"


def relay_hooks() -> dict[str, list[dict]]:
    """The hook groups that the setup command adds, by event. They only name
    the relay's tools, so they never change when the plugin changes, and the
    user reviews them once."""

    def group(tool: str, payload: dict, timeout: int) -> dict:
        return {
            "hooks": [
                {
                    "type": "mcp_tool",
                    "server": SERVER_NAME,
                    "tool": tool,
                    "input": payload,
                    "timeout": timeout,
                }
            ]
        }

    hooks = {
        "SessionStart": [
            group(
                SESSION_START_TOOL,
                {"session": "${session_id}", "source": "${source}"},
                15,
            )
        ]
    }
    for event in CLAIM_EVENTS:
        hooks[event] = [
            group(CLAIM_TOOL, {"session": "${session_id}", "event": event}, 10)
        ]
    return hooks


def _is_relay_handler(handler: object) -> bool:
    return (
        isinstance(handler, dict)
        and handler.get("type") == "mcp_tool"
        and handler.get("server") == SERVER_NAME
        and handler.get("tool") in (SESSION_START_TOOL, CLAIM_TOOL)
    )


def _has_relay_handler(groups: list) -> bool:
    return any(
        isinstance(group, dict)
        and isinstance(group.get("hooks"), list)
        and any(_is_relay_handler(handler) for handler in group["hooks"])
        for group in groups
    )


class HooksFileError(Exception):
    """The hooks file exists but is not a hooks object that the setup command
    can change safely."""


def load_hooks_file(path: Path) -> dict:
    """The hooks file as a dict, or an empty one if the file does not exist."""
    try:
        raw = path.read_text()
    except FileNotFoundError:
        return {}
    except OSError as exc:
        raise HooksFileError(f"cannot read {path}: {exc}") from exc
    try:
        data = json.loads(raw)
    except ValueError as exc:
        raise HooksFileError(f"{path} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise HooksFileError(f"{path} does not hold a JSON object")
    hooks = data.get("hooks", {})
    if not isinstance(hooks, dict) or not all(
        isinstance(groups, list) for groups in hooks.values()
    ):
        raise HooksFileError(f'the "hooks" value in {path} is not an object of lists')
    return data


def add_relay_hooks(data: dict) -> list[str]:
    """Append the relay's hook groups to `data` for each event that does not
    have one yet. Returns the events that changed. Codex keys the trust of a
    user-level hook by its position, so the new groups go after the user's own
    hooks, whose trust stays."""
    hooks = data.setdefault("hooks", {})
    changed: list[str] = []
    for event, groups in relay_hooks().items():
        existing = hooks.setdefault(event, [])
        if _has_relay_handler(existing):
            continue
        existing.extend(groups)
        changed.append(event)
    return changed


def remove_relay_hooks(data: dict) -> list[str]:
    """Remove the relay's handlers from `data`, and groups that become empty.
    Returns the events that changed."""
    hooks = data.get("hooks", {})
    changed: list[str] = []
    for event in list(hooks):
        groups = hooks[event]
        kept: list = []
        for group in groups:
            if not (isinstance(group, dict) and isinstance(group.get("hooks"), list)):
                kept.append(group)
                continue
            handlers = [h for h in group["hooks"] if not _is_relay_handler(h)]
            if len(handlers) == len(group["hooks"]):
                kept.append(group)
            elif handlers:
                kept.append({**group, "hooks": handlers})
        if kept != groups:
            changed.append(event)
        if kept:
            hooks[event] = kept
        else:
            del hooks[event]
    return changed


def write_hooks_file(path: Path, data: dict) -> None:
    """Write `data` to `path` through a temporary file in the same directory,
    so that a reader never sees a part of it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".hooks.", suffix=".json")
    try:
        with os.fdopen(fd, "w") as handle:
            json.dump(data, handle, indent=2)
            handle.write("\n")
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise

# vim: filetype=python
"""What the relay and the hooks of the Antigravity CLI (agy) plugin read from
/proc: the agy process, the conversation that it has open, and the ports that
it listens on. The design is docs/specs/2026-12-10-agy-plugin.md.

agy gives its MCP servers and hooks no process id and no conversation id of
the TUI. Each agy process holds an flock on
~/.gemini/antigravity-cli/presence/<conversation id>.lock for the conversation
that it has open, so the relay finds that conversation from /proc/locks.

Each function takes the /proc root as an argument, so that the tests can give
fixture files.

stdlib only and Python 3.9, because the hooks run with the python3 on the PATH
(tests/relay/test_unit_python_floor.py).
"""

from __future__ import annotations

import os
import stat
from pathlib import Path

PROC = Path("/proc")
AGY_EXECUTABLE = "agy"
_MAX_ANCESTOR_DEPTH = 16
# /proc/net/tcp state of a listening socket.
_TCP_LISTEN = "0A"


def agy_home() -> Path:
    return Path.home() / ".gemini" / "antigravity-cli"


def presence_dir() -> Path:
    return agy_home() / "presence"


def plugin_data_dir(plugin_root: Path) -> Path:
    """The data directory that agy gives the plugin installed at
    `plugin_root`: it has the name of the plugin directory."""
    return agy_home() / "plugin_data" / plugin_root.name


def relay_socket(data_dir: Path, agy_pid: int) -> Path:
    """The socket on which the relay of the agy process `agy_pid` listens."""
    return data_dir / f"relay-{agy_pid}.sock"


def _parent_pid(pid: int, proc: Path) -> int | None:
    try:
        status = (proc / str(pid) / "status").read_text(errors="replace")
    except OSError:
        return None
    for line in status.splitlines():
        if line.startswith("PPid:"):
            try:
                return int(line.split()[1])
            except (IndexError, ValueError):
                return None
    return None


def is_agy(pid: int, proc: Path = PROC) -> bool:
    try:
        exe = os.readlink(proc / str(pid) / "exe")
    except OSError:
        exe = ""
    # The kernel adds " (deleted)" when an update replaced the executable.
    if os.path.basename(exe.removesuffix(" (deleted)")) == AGY_EXECUTABLE:
        return True
    try:
        comm = (proc / str(pid) / "comm").read_text().strip()
    except OSError:
        return False
    return comm == AGY_EXECUTABLE


def find_agy_pid(start: int | None = None, proc: Path = PROC) -> int | None:
    """The nearest agy ancestor of `start` (default: this process), or None."""
    pid = _parent_pid(os.getpid() if start is None else start, proc)
    seen: set[int] = set()
    for _ in range(_MAX_ANCESTOR_DEPTH):
        if pid is None or pid <= 1 or pid in seen:
            return None
        if is_agy(pid, proc):
            return pid
        seen.add(pid)
        pid = _parent_pid(pid, proc)
    return None


def flock_inodes(pid: int, proc: Path = PROC) -> set[int]:
    """The inodes of the files on which `pid` holds an flock.

    The device field is not used: on btrfs, /proc/locks gives a device that is
    not the device that stat() gives for the same file."""
    try:
        text = (proc / "locks").read_text()
    except OSError:
        return set()
    inodes: set[int] = set()
    for line in text.splitlines():
        fields = line.split()
        # "1: FLOCK ADVISORY WRITE <pid> <maj>:<min>:<inode> <start> <end>". A
        # process that waits for a lock has a line with "->" after the number.
        if len(fields) < 6 or fields[1] != "FLOCK":
            continue
        if fields[4] != str(pid):
            continue
        try:
            inodes.add(int(fields[5].rsplit(":", 1)[1]))
        except (IndexError, ValueError):
            continue
    return inodes


def locked_conversations(
    pid: int, presence: Path | None = None, proc: Path = PROC
) -> list[str]:
    """The conversation ids whose presence lock `pid` holds."""
    inodes = flock_inodes(pid, proc)
    if not inodes:
        return []
    directory = presence_dir() if presence is None else presence
    try:
        entries = list(directory.glob("*.lock"))
    except OSError:
        return []
    found: list[str] = []
    for entry in entries:
        try:
            if entry.stat().st_ino in inodes:
                found.append(entry.stem)
        except OSError:
            continue
    return sorted(found)


def locked_conversation(
    pid: int, presence: Path | None = None, proc: Path = PROC
) -> str | None:
    """The conversation that the agy process `pid` has open, or None if it
    holds no presence lock, or more than one."""
    found = locked_conversations(pid, presence, proc)
    return found[0] if len(found) == 1 else None


def _socket_inodes(pid: int, proc: Path) -> set[int]:
    directory = proc / str(pid) / "fd"
    try:
        names = os.listdir(directory)
    except OSError:
        return set()
    inodes: set[int] = set()
    for name in names:
        try:
            target = os.readlink(directory / name)
        except OSError:
            continue
        if target.startswith("socket:[") and target.endswith("]"):
            try:
                inodes.add(int(target[len("socket:[") : -1]))
            except ValueError:
                continue
    return inodes


def listening_ports(pid: int, proc: Path = PROC) -> set[int]:
    """The TCP ports on which `pid` has a listening socket, from the tables of
    its own network namespace."""
    sockets = _socket_inodes(pid, proc)
    if not sockets:
        return set()
    ports: set[int] = set()
    for table in ("tcp", "tcp6"):
        try:
            text = (proc / str(pid) / "net" / table).read_text()
        except OSError:
            continue
        for line in text.splitlines()[1:]:
            fields = line.split()
            # sl local_address rem_address st tx:rx tr:when retrnsmt uid timeout inode
            if len(fields) < 10 or fields[3] != _TCP_LISTEN:
                continue
            try:
                inode = int(fields[9])
                port = int(fields[1].rsplit(":", 1)[1], 16)
            except (IndexError, ValueError):
                continue
            if inode in sockets:
                ports.add(port)
    return ports


def process_age(pid: int, proc: Path = PROC) -> float | None:
    """Seconds since `pid` started, or None if unknown."""
    try:
        content = (proc / str(pid) / "stat").read_text(errors="replace")
        uptime = float((proc / "uptime").read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return None
    # Field 2 (comm) can hold spaces, so split after the last ")". starttime
    # is field 22: index 19 after the split.
    fields = content[content.rfind(")") + 1 :].split()
    try:
        started = int(fields[19]) / os.sysconf("SC_CLK_TCK")
    except (IndexError, ValueError, OSError):
        return None
    return max(0.0, uptime - started)


LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "[::1]"})


def address_port(address: str) -> int | None:
    """The port of a local-server address such as "localhost:39107" or
    "[::1]:39107", or None if the address has no valid port or its host is
    not a loopback host. agentapi sends the token to that host."""
    host, sep, port = address.rpartition(":")
    if not sep or host not in LOOPBACK_HOSTS or not port.isdigit():
        return None
    value = int(port)
    return value if 0 < value < 65536 else None


def is_private_dir(path: Path) -> bool:
    """True if `path` is a directory of this user that no other user can read
    or write. Another user could otherwise reach the relay's socket."""
    if not hasattr(os, "getuid"):
        return False
    try:
        info = path.lstat()
    except OSError:
        return False
    return (
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.getuid()
        and not info.st_mode & 0o077
    )


def make_private_dir(path: Path) -> bool:
    """Set mode 0700 on `path` if it is a directory of this user that no other
    user can write, and return is_private_dir(path). agy makes the plugin data
    directory with the umask (usually mode 0755), and nothing else makes it
    private. A directory that others could write stays refused: it can already
    hold their sockets."""
    if is_private_dir(path):
        return True
    if not hasattr(os, "getuid"):
        return False
    try:
        # O_NOFOLLOW: do not change the mode of a symlink's target.
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        info = os.fstat(fd)
        if info.st_uid == os.getuid() and not info.st_mode & 0o022:
            os.fchmod(fd, 0o700)
    except OSError:
        pass
    finally:
        os.close(fd)
    return is_private_dir(path)

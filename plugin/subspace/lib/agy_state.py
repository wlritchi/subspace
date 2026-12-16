# vim: filetype=python
"""What the relay and the hooks of the Antigravity CLI (agy) plugin read about
the agy process: the process, the conversation that it has open, and the ports
that it listens on. The design is docs/specs/2026-12-10-agy-plugin.md.

agy gives its MCP servers and hooks no process id and no conversation id of
the TUI. Each agy process holds an flock on
~/.gemini/antigravity-cli/presence/<conversation id>.lock for the conversation
that it has open, so the relay finds that conversation from the locks.

On Linux the data comes from /proc. With no /proc (macOS), it comes from `ps`,
`lsof`, fcntl(F_GETLK) and libproc. macOS does not say which process holds an
flock. So on macOS, a presence file counts if the agy process has it open and
a lock exists on it.

Each function takes the /proc root, and the command runner for macOS, as
arguments, so that the tests can give fixture files and command output.

stdlib only and Python 3.9, because the hooks run with the python3 on the PATH
(tests/relay/test_unit_python_floor.py).
"""

from __future__ import annotations

import ctypes
import fcntl
import os
import stat
import struct
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

PROC = Path("/proc")
AGY_EXECUTABLE = "agy"
_MAX_ANCESTOR_DEPTH = 16
# /proc/net/tcp state of a listening socket.
_TCP_LISTEN = "0A"
# A hook runs `ps` before each model call: a hung command must not hold it.
COMMAND_SECONDS = 5.0
# PROC_PIDPATHINFO_MAXSIZE in <libproc.h>.
_PIDPATH_MAX = 4096

Runner = Callable[[list[str]], "str | None"]
# A pid, -1 if the owner of the lock is not known, or None if there is no lock.
LockProbe = Callable[[Path], "int | None"]


def run_command(args: list[str]) -> str | None:
    """The output of the command `args`, or None if it failed."""
    try:
        result = subprocess.run(
            args, capture_output=True, text=True, timeout=COMMAND_SECONDS, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout if result.returncode == 0 else None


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


def _is_agy_command(command: str) -> bool:
    """True if the `ps` command name is agy: a bare name or a path. A login
    shell has a "-" before its name."""
    return os.path.basename(command.lstrip("-")) == AGY_EXECUTABLE


def _ps_processes(run: Runner) -> dict[int, tuple[int, str]]:
    """The parent pid and command name of each process, from `ps`."""
    # -ww: do not cut at the terminal width. The command name is the last
    # column, because it can hold spaces.
    output = run(["ps", "-A", "-ww", "-o", "pid=", "-o", "ppid=", "-o", "comm="])
    processes: dict[int, tuple[int, str]] = {}
    for line in (output or "").splitlines():
        fields = line.split(None, 2)
        if len(fields) != 3:
            continue
        try:
            processes[int(fields[0])] = (int(fields[1]), fields[2].strip())
        except ValueError:
            continue
    return processes


def find_agy_pid(
    start: int | None = None, proc: Path = PROC, run: Runner = run_command
) -> int | None:
    """The nearest agy ancestor of `start` (default: this process), or None.
    The process data comes from `proc` if it exists, else from `ps`."""
    if proc.is_dir():

        def parent_of(pid: int) -> int | None:
            return _parent_pid(pid, proc)

        def agy(pid: int) -> bool:
            return is_agy(pid, proc)

    else:
        processes = _ps_processes(run)

        def parent_of(pid: int) -> int | None:
            entry = processes.get(pid)
            return entry[0] if entry else None

        def agy(pid: int) -> bool:
            entry = processes.get(pid)
            return entry is not None and _is_agy_command(entry[1])

    pid = parent_of(os.getpid() if start is None else start)
    seen: set[int] = set()
    for _ in range(_MAX_ANCESTOR_DEPTH):
        if pid is None or pid <= 1 or pid in seen:
            return None
        if agy(pid):
            return pid
        seen.add(pid)
        pid = parent_of(pid)
    return None


def executable(pid: int, proc: Path = PROC) -> str | None:
    """A path that runs the executable of `pid`, or None if it is not known.
    On Linux, /proc/<pid>/exe runs the same file also after an update replaced
    it. On macOS, libproc gives the path of the file."""
    if proc.is_dir():
        return str(proc / str(pid) / "exe")
    if sys.platform != "darwin":
        return None
    try:
        libsystem = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        pidpath = libsystem.proc_pidpath
    except (OSError, AttributeError):
        return None
    pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
    pidpath.restype = ctypes.c_int
    buffer = ctypes.create_string_buffer(_PIDPATH_MAX)
    length = pidpath(pid, buffer, _PIDPATH_MAX)
    if length <= 0:
        return None
    return os.fsdecode(buffer.raw[:length])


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


# The fields of struct flock, in the order of each platform.
# Each format is the size of the C struct, with its trailing padding:
# Python 3.14 refuses a reply that is larger than the buffer.
_FLOCK_LAYOUTS: dict[str, tuple[str, tuple[str, ...]]] = {
    "darwin": ("@qqihh", ("l_start", "l_len", "l_pid", "l_type", "l_whence")),
    "linux": ("@hhqqi4x", ("l_type", "l_whence", "l_start", "l_len", "l_pid")),
}


def lock_holder(path: Path, platform: str = sys.platform) -> int | None:
    """The owner of a lock on `path` that stops a write lock: a pid, or -1 if
    the system does not say. None if there is no lock or the check failed.

    fcntl(F_GETLK) only reads the lock state. It takes no lock, so it cannot stop agy from
    taking one. On macOS it also sees flock locks, and gives -1 as the owner
    when the owner is not clear. On Linux it sees only POSIX locks."""
    layout = _FLOCK_LAYOUTS.get(platform)
    if layout is None:
        return None
    layout_format, names = layout
    request = {
        "l_type": fcntl.F_WRLCK,
        "l_whence": os.SEEK_SET,
        "l_start": 0,
        "l_len": 0,  # to the end of the file
        "l_pid": 0,
    }
    packed = struct.pack(layout_format, *(request[name] for name in names))
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        reply = fcntl.fcntl(fd, fcntl.F_GETLK, packed)
    except OSError:
        return None
    finally:
        # This process holds no lock on the file, so the close releases none.
        os.close(fd)
    result = dict(zip(names, struct.unpack(layout_format, reply)))
    if result["l_type"] == fcntl.F_UNLCK:
        return None
    return result["l_pid"]


def open_inodes(pid: int, run: Runner = run_command) -> set[int]:
    """The inodes of the files that `pid` has open, from `lsof`."""
    output = run(["lsof", "-n", "-P", "-w", "-p", str(pid), "-F", "i"])
    inodes: set[int] = set()
    for line in (output or "").splitlines():
        if line.startswith("i"):
            try:
                inodes.add(int(line[1:]))
            except ValueError:
                continue
    return inodes


def locked_conversations(
    pid: int,
    presence: Path | None = None,
    proc: Path = PROC,
    run: Runner = run_command,
    probe: LockProbe = lock_holder,
) -> list[str]:
    """The conversation ids whose presence lock `pid` holds.

    With no `proc` (macOS), a presence file counts if `pid` has it open and it
    has a lock whose owner is `pid` or not known. A second agy process that
    opens the same conversation gets no lock and keeps no presence file open
    (agy 1.5.30 on Linux), so it does not count."""
    if proc.is_dir():
        inodes = flock_inodes(pid, proc)

        def held(path: Path) -> bool:
            return True

    else:
        inodes = open_inodes(pid, run)

        def held(path: Path) -> bool:
            return probe(path) in (-1, pid)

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
            if entry.stat().st_ino in inodes and held(entry):
                found.append(entry.stem)
        except OSError:
            continue
    return sorted(found)


def locked_conversation(
    pid: int,
    presence: Path | None = None,
    proc: Path = PROC,
    run: Runner = run_command,
    probe: LockProbe = lock_holder,
) -> str | None:
    """The conversation that the agy process `pid` has open, or None if it
    holds no presence lock, or more than one."""
    found = locked_conversations(pid, presence, proc, run, probe)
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


def _lsof_listening_ports(pid: int, run: Runner) -> set[int]:
    output = run(
        ["lsof", "-a", "-n", "-P", "-w", "-p", str(pid), "-iTCP", "-sTCP:LISTEN"]
        + ["-F", "n"]
    )
    ports: set[int] = set()
    for line in (output or "").splitlines():
        # "n127.0.0.1:39107", "n[::1]:39107" or "n*:39107".
        if not line.startswith("n"):
            continue
        port = line.rpartition(":")[2]
        if port.isdigit():
            ports.add(int(port))
    return ports


def listening_ports(pid: int, proc: Path = PROC, run: Runner = run_command) -> set[int]:
    """The TCP ports on which `pid` has a listening socket: from the tables of
    its own network namespace, or with no `proc`, from `lsof`."""
    if not proc.is_dir():
        return _lsof_listening_ports(pid, run)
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


def _parse_elapsed(text: str) -> float | None:
    """Seconds from the `ps -o etime` format [[dd-]hh:]mm:ss."""
    text = text.strip()
    days = 0
    if "-" in text:
        day_text, _, text = text.partition("-")
        if not day_text.isdigit():
            return None
        days = int(day_text)
    parts = text.split(":")
    if not 2 <= len(parts) <= 3 or not all(part.isdigit() for part in parts):
        return None
    hours, minutes, seconds = [0] * (3 - len(parts)) + [int(p) for p in parts]
    return float(((days * 24 + hours) * 60 + minutes) * 60 + seconds)


def process_age(pid: int, proc: Path = PROC, run: Runner = run_command) -> float | None:
    """Seconds since `pid` started, or None if unknown. With no `proc`, the
    age comes from `ps`."""
    if not proc.is_dir():
        output = run(["ps", "-o", "etime=", "-p", str(pid)])
        return None if output is None else _parse_elapsed(output)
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

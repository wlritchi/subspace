# vim: filetype=python
"""The server URL that the relay connects to, and the credential that it sends.

The design is docs/specs/2026-11-11-relay-credentials.md, with the files and
the order of docs/specs/2026-12-11-relay-config-files.md. Each source is a
step. The first step that gives a value that is not empty wins. The relay calls
resolve() before each connection attempt, so that a change to a file applies at
the next attempt.

The relay must not import server code. So this module has its own copy of the
server's data-dir rule (lib/settings.py in the subspace repo).

stdlib only.
"""

import os
import re
import stat
import tomllib
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path

import wsproto

# A literal address, so that no name is resolved. The port is the port that
# the server listens on when it has no configuration.
DEFAULT_URL = f"ws://{wsproto.DEFAULT_HOST}:{wsproto.DEFAULT_PORT}"

# Claude Code sets these from the plugin options (.mcp.json). It always sets
# them, and an unset option gives an empty string.
OPTION_URL = "SUBSPACE_OPTION_WS_URL"
OPTION_TOKEN = "SUBSPACE_OPTION_TOKEN"

CONFIG_KEY = "server_url"

OPTION = "option"
ENV = "env"
# config.toml and the token file.
CONFIG = "config"
SERVER_FILE = "server file"
DEFAULT = "default"

MISSING = "it does not exist"
DANGLING = "it is a dangling link"
NOT_REGULAR = "it is not a regular file"
UNREADABLE = "it cannot be read"
EMPTY = "it is empty"
NOT_OWNED = "the user that runs the relay does not own it"

# Names of the old notifications setup. The relay ignores them, and logs the
# replacement for each one that is set.
_REMOVED_URL_NAMES = (
    "NOTIFICATIONS_WS_URL",
    "NOTIFICATIONS_WS_HOST",
    "NOTIFICATIONS_WS_PORT",
)
_REMOVED_TOKEN_NAME = "NOTIFICATIONS_TOKEN"

_TOML_POSITION = re.compile(r"\((at line \d+, column \d+|at end of document)\)$")


@dataclass(frozen=True)
class Source:
    """Where a value came from. `label` names it in logs and errors."""

    label: str
    kind: str  # OPTION, ENV, CONFIG, SERVER_FILE, or DEFAULT


@dataclass(frozen=True)
class TokenFile:
    """The result of a read of a token file. `problem` is None if the file is
    usable."""

    path: Path
    value: str | None = field(repr=False)
    problem: str | None
    # True if the problem is a mode that gives access to other users.
    bad_mode: bool = False


@dataclass(frozen=True)
class ConfigFile:
    """The result of a read of config.toml. `problem` is None if the file is
    usable or does not exist."""

    path: Path
    server_url: str | None
    problem: str | None
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class Settings:
    url: str
    url_source: Source
    token: str | None = field(repr=False)
    token_source: Source | None
    # The read of the server's token file. None if the relay did not read it.
    server_token_file: TokenFile | None
    # Lines to log: removed names that are set, and config.toml warnings.
    notices: tuple[str, ...]
    # True if the credential is from the server's token file.
    uses_server_token_file: bool = False
    # The token file, if it exists and is not usable. Then the relay has no
    # credential and does not read a later source.
    token_file: TokenFile | None = None
    # If config.toml is not usable, the error. Then the relay does not
    # connect.
    config_error: str | None = None

    @property
    def mixed_sources(self) -> bool:
        """True if the URL and the credential are from different kinds of
        source. The default URL is not a source."""
        if self.token_source is None or self.url_source.kind == DEFAULT:
            return False
        return self.url_source.kind != self.token_source.kind


def _env(name: str) -> str | None:
    """The value of `name`. An empty value counts as not set."""
    return os.environ.get(name) or None


def _open_regular(path: Path) -> tuple[int, os.stat_result] | str:
    """Open `path` for reading. Return the descriptor and its status, or the
    problem. The caller closes the descriptor. Checks are on the open file, so
    a file that is replaced after the check is not read."""
    try:
        # With O_NONBLOCK, the open of a FIFO does not wait for a writer.
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    except (FileNotFoundError, NotADirectoryError):
        return DANGLING if os.path.islink(path) else MISSING
    except OSError:
        return UNREADABLE
    try:
        info = os.fstat(fd)
    except OSError:
        os.close(fd)
        return UNREADABLE
    if not stat.S_ISREG(info.st_mode):
        os.close(fd)
        return NOT_REGULAR
    return fd, info


def _read_all(fd: int) -> bytes:
    chunks: list[bytes] = []
    while chunk := os.read(fd, 65536):
        chunks.append(chunk)
    return b"".join(chunks)


def read_token_file(path: Path, *, private: bool = False) -> TokenFile:
    """Read a token file. The file is usable only if it is a regular file
    after links are followed, the relay can read it, and it is not empty. If
    `private` is true, the user that runs the relay must also own it, and its
    mode must give no access to the group or to others."""
    opened = _open_regular(path)
    if isinstance(opened, str):
        return TokenFile(path, None, opened)
    fd, info = opened
    try:
        if private:
            if info.st_uid != os.geteuid():
                return TokenFile(path, None, NOT_OWNED)
            mode = stat.S_IMODE(info.st_mode)
            if mode & 0o077:
                return TokenFile(
                    path,
                    None,
                    f"its mode is {mode:04o}, so other users can read it",
                    bad_mode=True,
                )
        data = _read_all(fd)
    except OSError:
        return TokenFile(path, None, UNREADABLE)
    finally:
        os.close(fd)
    try:
        value = data.decode().strip()
    except UnicodeDecodeError:
        return TokenFile(path, None, UNREADABLE)
    if not value:
        return TokenFile(path, None, EMPTY)
    return TokenFile(path, value, None)


def read_config_file(path: Path) -> ConfigFile:
    """Read config.toml. A file that does not exist gives no URL and no
    problem."""
    opened = _open_regular(path)
    if opened == MISSING:
        return ConfigFile(path, None, None)
    if isinstance(opened, str):
        return ConfigFile(path, None, opened)
    fd, _ = opened
    try:
        data = _read_all(fd)
    except OSError:
        return ConfigFile(path, None, UNREADABLE)
    finally:
        os.close(fd)
    try:
        values = tomllib.loads(data.decode())
    except UnicodeDecodeError:
        return ConfigFile(path, None, "it is not valid UTF-8")
    except tomllib.TOMLDecodeError as error:
        # The message can quote a part of the file. Give only the position.
        match = _TOML_POSITION.search(str(error))
        where = f" ({match.group(1)})" if match else ""
        return ConfigFile(path, None, f"it is not valid TOML{where}")
    url = values.get(CONFIG_KEY)
    if url is not None and not isinstance(url, str):
        return ConfigFile(path, None, f"{CONFIG_KEY} is not a string")
    warnings: list[str] = []
    if "token" in values:
        warnings.append(
            f"warning: the config file ({path}) has a token key. The relay does "
            f"not read a credential from it: put the credential in the token "
            f"file ({user_token_path()}), mode 0600"
        )
    # The names are not logged: a key can be a pasted secret.
    if values.keys() - {CONFIG_KEY, "token"}:
        warnings.append(
            f"warning: the config file ({path}) has keys that the relay does not "
            f"read. It reads only {CONFIG_KEY}"
        )
    return ConfigFile(path, url or None, None, tuple(warnings))


def config_dir() -> Path:
    """$XDG_CONFIG_HOME/subspace, else ~/.config/subspace."""
    xdg = _env("XDG_CONFIG_HOME")
    return (Path(xdg) if xdg else Path.home() / ".config") / "subspace"


def config_path() -> Path:
    return config_dir() / "config.toml"


def user_token_path() -> Path:
    return config_dir() / "token"


def legacy_token_path() -> Path:
    """<NOTIFICATIONS_DATA_DIR>/token, default ~/.claude/notifications/token.
    The relay does not read it. The no-credential error names it if it
    exists, so that a user of the old setup can find it."""
    base = _env("NOTIFICATIONS_DATA_DIR")
    return (Path(base) if base else Path.home() / ".claude" / "notifications") / "token"


def server_token_path() -> Path:
    """<data dir>/token, with the server's data-dir rule: SUBSPACE_DATA_DIR,
    else $XDG_DATA_HOME/subspace, else ~/.local/share/subspace."""
    base = _env("SUBSPACE_DATA_DIR")
    if base:
        return Path(base) / "token"
    xdg = _env("XDG_DATA_HOME")
    root = Path(xdg) if xdg else Path.home() / ".local" / "share"
    return root / "subspace" / "token"


def _removed_notices() -> list[str]:
    notices = [
        f"{name} is no longer read: use SUBSPACE_WS_URL or {CONFIG_KEY} in the "
        f"config file ({config_path()})"
        for name in _REMOVED_URL_NAMES
        if _env(name)
    ]
    if _env(_REMOVED_TOKEN_NAME):
        notices.append(
            f"{_REMOVED_TOKEN_NAME} is no longer read: use SUBSPACE_TOKEN or the "
            f"token file ({user_token_path()})"
        )
    return notices


def resolve() -> Settings:
    """Resolve the URL and the credential from all sources, in order."""
    notices = _removed_notices()
    config_error: str | None = None
    url = _env(OPTION_URL)
    if url:
        url_source = Source("the server_url option", OPTION)
    elif url := _env("SUBSPACE_WS_URL"):
        url_source = Source("SUBSPACE_WS_URL", ENV)
    else:
        config = read_config_file(config_path())
        notices.extend(config.warnings)
        if config.problem is not None:
            config_error = (
                f"the config file ({config.path}) is not usable: {config.problem}."
            )
        if config.server_url is not None:
            url = config.server_url
            url_source = Source(f"the config file ({config.path})", CONFIG)
        else:
            url, url_source = DEFAULT_URL, Source("the default URL", DEFAULT)

    def settings(
        token: str | None,
        source: Source | None,
        *,
        server_file: TokenFile | None = None,
        token_file: TokenFile | None = None,
    ) -> Settings:
        return Settings(
            url=url,
            url_source=url_source,
            token=token,
            token_source=source,
            server_token_file=server_file,
            notices=tuple(notices),
            uses_server_token_file=server_file is not None
            and server_file.value is not None,
            token_file=token_file,
            config_error=config_error,
        )

    if config_error is not None:
        return settings(None, None)
    value = _env(OPTION_TOKEN)
    if value:
        return settings(value, Source("the token option", OPTION))
    value = _env("SUBSPACE_TOKEN")
    if value:
        return settings(value, Source("SUBSPACE_TOKEN", ENV))
    token_file = read_token_file(user_token_path(), private=True)
    if token_file.value is not None:
        return settings(
            token_file.value, Source(f"the token file ({token_file.path})", CONFIG)
        )
    if token_file.problem != MISSING:
        # The next step can be the master token of a different server.
        return settings(None, None, token_file=token_file)
    # The server's token file holds the master token of the server on this
    # machine. Only the default URL is sure to reach that server: a URL
    # setting can name a different server, also if its host is local.
    if url_source.kind != DEFAULT:
        return settings(None, None)
    server_file = read_token_file(server_token_path())
    if server_file.value is not None:
        return settings(
            server_file.value,
            Source(f"the server's token file ({server_file.path})", SERVER_FILE),
            server_file=server_file,
        )
    return settings(None, None, server_file=server_file)


def display_url(url: str) -> str:
    """`url` without its query and fragment, for logs and errors. These parts
    can hold a secret. A URL with user information gives only a placeholder."""
    if "@" in url:
        # A "@", "#", "?" or "/" in the password moves the end of the user
        # information. No parse finds that end reliably.
        return "<URL with user information>"
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        return "<invalid URL>"
    if not parts.scheme or not parts.netloc:
        return "<invalid URL>"
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def source_lines(settings: Settings) -> list[str]:
    """The log lines that give the source of each value. They never include
    the credential."""
    if settings.config_error is not None:
        lines = [f"no URL: {settings.config_error}"]
    else:
        credential = (
            f"credential from {settings.token_source.label}"
            if settings.token_source is not None
            else "no credential"
        )
        lines = [f"URL from {settings.url_source.label}, {credential}"]
    if settings.mixed_sources and settings.token_source is not None:
        lines.append(
            f"warning: the URL is from {settings.url_source.label}, but the "
            f"credential is from {settings.token_source.label}. Make sure that "
            f"the credential is for the server at {display_url(settings.url)}"
        )
    lines.extend(settings.notices)
    return lines


def no_credential_error(settings: Settings, *, options: bool = True) -> str:
    """The error when no source gives a credential. `options` is true if the
    harness has plugin options (Claude Code)."""
    token_path = user_token_path()
    if options:
        text = (
            "no credential. Set the plugin's token option "
            "(/plugin configure subspace@subspace), SUBSPACE_TOKEN, or the "
            f"token file ({token_path}, mode 0600)."
        )
    else:
        text = (
            f"no credential. Put it in the token file ({token_path}, mode "
            "0600), or set SUBSPACE_TOKEN."
        )
    token_file = settings.token_file
    if token_file is not None:
        text += (
            f" The token file ({token_file.path}) is not usable: {token_file.problem}."
        )
        if token_file.bad_mode:
            text += f" Run chmod 600 {token_file.path}."
    server_file = settings.server_token_file
    if server_file is not None:
        text += (
            " The relay also read the server's token file "
            f"({server_file.path}): {server_file.problem}."
        )
        if server_file.problem == MISSING:
            text += " For a server on this machine, start the server first."
    legacy = legacy_token_path()
    if os.path.lexists(legacy):
        text += (
            f" The relay no longer reads {legacy}: put the credential in the "
            f"token file ({token_path})."
        )
    return text


def refused_error(settings: Settings) -> str:
    """The error when the server refuses the credential."""
    source = settings.token_source.label if settings.token_source else "no source"
    return (
        f"the server at {display_url(settings.url)} refused the credential from "
        f"{source}."
    )

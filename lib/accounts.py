# vim: filetype=python
"""Accounts and credentials: the accounts file, tokens, and authentication.

An account is the authentication and authorization boundary. Each credential
gives access to one account. The master token always gives access to the default
account. See docs/specs/2026-10-10-identity.md and
docs/specs/2026-10-10-remote-agent-mcp.md.

stdlib only, so scripts/new-credential.py can import it without dependencies.
"""

import asyncio
import concurrent.futures
import hashlib
import hmac
import os
import re
import secrets
import stat
import sys
import threading
import time
import tomllib
import urllib.parse
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path

PERMISSIONS = frozenset({"messaging", "schedule", "pr"})
DEFAULT_PERMISSIONS = frozenset({"messaging"})
_SEVERITY_ORDER = ("low", "normal", "high")
DEFAULT_ACCOUNT_ID = "default"
MASTER_CREDENTIAL_ID = "master"

_ID_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\Z")
_ID_MAX = 64
_CHANNEL_PATTERN_RE = re.compile(r"^(?:\*|[a-z0-9][a-z0-9-]*\*?)\Z")
_CREDENTIAL_ID_RE = re.compile(r"^[a-z2-7]{12}\Z")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")
# ssp_<12 base32 chars>_<base64url secret>. The secret can contain "_", so the
# fixed-length id is what separates the parts.
_TOKEN_RE = re.compile(r"^ssp_([a-z2-7]{12})_([A-Za-z0-9_-]{20,})\Z")
_BEARER = "Bearer "
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_WEBHOOK_KEY_RE = re.compile(r"^[\x21-\x7e]*\Z")
DEFAULT_WAKE_GRACE_SECONDS = 60.0
DEFAULT_WAKE_COOLDOWN_SECONDS = 300.0

# Reasons that disable a credential whose hash comes from a file.
HASH_FILE_MISSING = "missing"
HASH_FILE_UNREADABLE = "unreadable"
HASH_FILE_NOT_REGULAR = "not a regular file"
HASH_FILE_NOT_A_HASH = "not a valid hash"
HASH_FILE_MAX_BYTES = 1024
HASH_FILE_READ_SECONDS = 5.0
HASH_FILE_MAX_LIVE_READS = 64


class AccountsError(ValueError):
    """The accounts file is not valid."""


@dataclass(frozen=True)
class Limits:
    """Limits for an account and its sessions. None means no limit."""

    # For the whole account.
    sessions: int | None = 20
    posts_per_minute: int | None = 30
    # For each session.
    channels: int | None = 10
    pr_subscriptions: int | None = 0
    # Scheduled wakes.
    wakes: int | None = 0


UNLIMITED = Limits(
    sessions=None,
    posts_per_minute=None,
    channels=None,
    pr_subscriptions=None,
    wakes=None,
)
_LIMIT_KEYS = frozenset(Limits.__dataclass_fields__)
# The old name of the wakes limit. It is read as wakes for one release.
_LEGACY_WAKES_LIMIT = "callbacks"
# The shortest gap between two fires of a recurring wake, by default.
DEFAULT_MIN_WAKE_PERIOD_SECONDS = 3600.0


@dataclass(frozen=True)
class Credential:
    """A credential as the accounts file gives it. Exactly one of
    ``secret_sha256`` and ``secret_sha256_file`` is set."""

    id: str
    secret_sha256: str = ""
    expires_at: float | None = None
    secret_sha256_file: str = ""

    def expired(self, now: float) -> bool:
        return self.expires_at is not None and now >= self.expires_at


@dataclass(frozen=True)
class HashFileState:
    """The result of one read of a hash file: the hash, or the reason that
    disables its credential."""

    sha256: str = ""
    reason: str = ""
    # The type name of a system error, for the log. A change of only this
    # name is not a change of state.
    error: str = field(default="", compare=False)

    def describe(self) -> str:
        return f"{self.reason} ({self.error})" if self.error else self.reason


def read_hash_file(path: str) -> HashFileState:
    """Read the hash file at ``path`` once. This never raises for a bad file,
    and the result never contains content that is not a valid hash."""
    try:
        # O_NONBLOCK: the open of a FIFO with no writer must not wait.
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC | os.O_NOCTTY)
    except FileNotFoundError:
        return HashFileState(reason=HASH_FILE_MISSING)
    except OSError as exc:
        return HashFileState(reason=HASH_FILE_UNREADABLE, error=type(exc).__name__)
    try:
        # Check the open file, not the path, so that a change of the path
        # after the open cannot replace the file that is read.
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return HashFileState(reason=HASH_FILE_NOT_REGULAR)
        if info.st_size > HASH_FILE_MAX_BYTES:
            return HashFileState(reason=HASH_FILE_NOT_A_HASH)
        # Read one byte more than the limit: st_size can be wrong, for
        # example 0 on some file systems.
        data = b""
        while len(data) <= HASH_FILE_MAX_BYTES:
            chunk = os.read(fd, HASH_FILE_MAX_BYTES + 1 - len(data))
            if not chunk:
                break
            data += chunk
    except OSError as exc:
        return HashFileState(reason=HASH_FILE_UNREADABLE, error=type(exc).__name__)
    finally:
        os.close(fd)
    if len(data) > HASH_FILE_MAX_BYTES or not data.isascii():
        return HashFileState(reason=HASH_FILE_NOT_A_HASH)
    # bytes.strip() with no argument removes only ASCII white space.
    digest = data.strip().decode("ascii")
    if not _SHA256_RE.match(digest):
        return HashFileState(reason=HASH_FILE_NOT_A_HASH)
    return HashFileState(sha256=digest)


# The reads that run now, in all stores. Changes only with _LIVE_LOCK held.
_live_reads: int = 0
_LIVE_LOCK = threading.Lock()


def live_hash_file_reads() -> int:
    return _live_reads


def _start_hash_file_read(
    path: str,
) -> concurrent.futures.Future[HashFileState] | None:
    """Read the hash file in a new daemon thread. Returns None if
    HASH_FILE_MAX_LIVE_READS reads run now.

    Each read has its own thread, so that a read never waits for the read of
    a different file. The threads are daemon threads, so that a read that a
    stuck file system holds cannot stop the process exit. The store starts
    at most one read of a path at a time, so the live reads are at most the
    number of hash files that are stuck now, and the cap limits them. Only
    when HASH_FILE_MAX_LIVE_READS reads are stuck at the same time does the
    cap refuse the read of a good file."""
    global _live_reads
    future: concurrent.futures.Future[HashFileState] = concurrent.futures.Future()

    def run() -> None:
        global _live_reads
        state: HashFileState | None = None
        error: BaseException | None = None
        try:
            state = read_hash_file(path)
        except BaseException as exc:  # noqa: BLE001 - the waiter must get a result
            error = exc
        # Count the read as ended before the waiter sees the result.
        with _LIVE_LOCK:
            _live_reads -= 1
        if state is not None:
            future.set_result(state)
        else:
            future.set_exception(error or RuntimeError("no result"))

    with _LIVE_LOCK:
        if _live_reads >= HASH_FILE_MAX_LIVE_READS:
            return None
        _live_reads += 1
    try:
        threading.Thread(target=run, name="subspace-hash-file", daemon=True).start()
    except BaseException:
        with _LIVE_LOCK:
            _live_reads -= 1
        raise
    return future


@dataclass(frozen=True)
class Webhook:
    """Wake-up for the session that holds ``handle``, or for each session in the
    account if ``handle`` is empty. See "Webhook wake-up" in
    docs/specs/2026-10-10-remote-agent-mcp.md and
    docs/specs/2026-10-28-launcher-wake.md."""

    handle: str
    # The core replaces "{harness}" in it with the session's harness at each
    # wake.
    url: str
    # Sent as "Authorization: Bearer <key>". Empty means no Authorization header.
    key: str = field(default="", repr=False)
    # A file that holds the key, read for each wake, so that the key can change
    # without a restart (for example, a mounted Kubernetes Secret).
    key_file: str = ""
    request_replies: bool = False
    grace_seconds: float = DEFAULT_WAKE_GRACE_SECONDS
    cooldown_seconds: float = DEFAULT_WAKE_COOLDOWN_SECONDS

    def bearer_key(self) -> str:
        """The key to send now. Raises AccountsError if the key file cannot be
        read or does not hold a valid key. The error does not contain the key."""
        if not self.key_file:
            return self.key
        try:
            key = Path(self.key_file).read_text().strip()
        except (OSError, UnicodeDecodeError) as exc:
            raise AccountsError(
                f"cannot read the key file {self.key_file}: {type(exc).__name__}"
            ) from None
        if not key or not _WEBHOOK_KEY_RE.match(key):
            raise AccountsError(
                f"the key file {self.key_file} must hold printable ASCII with no spaces"
            )
        return key


@dataclass(frozen=True)
class Account:
    id: str
    label: str = ""
    # Channel name patterns. None means every channel.
    channels: tuple[str, ...] | None = None
    permissions: frozenset[str] = DEFAULT_PERMISSIONS
    max_severity: str = "normal"
    limits: Limits = field(default_factory=Limits)
    # The shortest gap that a cron of a recurring wake may have between two
    # fires, because each fire can resume an offline session for a turn.
    min_wake_period_seconds: float = DEFAULT_MIN_WAKE_PERIOD_SECONDS
    credentials: tuple[Credential, ...] = ()
    webhooks: tuple[Webhook, ...] = ()
    # Accounts whose sessions this account can address by session id in a DM.
    session_accounts: frozenset[str] = frozenset()

    def webhook(self, handle: str) -> Webhook | None:
        """The webhook of a session that holds ``handle`` ("" if none): the
        entry for the handle, else the account's webhook, else None."""
        fallback: Webhook | None = None
        for webhook in self.webhooks:
            if webhook.handle == handle:
                return webhook
            if not webhook.handle:
                fallback = webhook
        return fallback

    def allows_channel(self, name: str) -> bool:
        if self.channels is None:
            return True
        for pattern in self.channels:
            if pattern == "*" or pattern == name:
                return True
            if pattern.endswith("*") and name.startswith(pattern[:-1]):
                return True
        return False

    def cap_severity(self, severity: str) -> str:
        """Lower ``severity`` to this account's maximum."""
        if _SEVERITY_ORDER.index(severity) > _SEVERITY_ORDER.index(self.max_severity):
            return self.max_severity
        return severity


def builtin_default(account_id: str) -> Account:
    """The default account when the accounts file does not define it."""
    return Account(
        id=account_id,
        label="default account",
        channels=None,
        permissions=PERMISSIONS,
        max_severity="high",
        limits=UNLIMITED,
    )


def validate_account_id(account_id: str) -> None:
    if not (2 <= len(account_id) <= _ID_MAX) or _ID_RE.match(account_id) is None:
        raise AccountsError(
            f"invalid account id {account_id!r}: must be 2-{_ID_MAX} chars, "
            "lowercase kebab-case"
        )


def default_account_id() -> str:
    """The default account's id: SUBSPACE_DEFAULT_ACCOUNT, else "default"."""
    value = os.environ.get("SUBSPACE_DEFAULT_ACCOUNT") or DEFAULT_ACCOUNT_ID
    validate_account_id(value)
    return value


def hash_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()


def parse_token(token: str) -> tuple[str, str] | None:
    """Split an ``ssp_`` token into (credential id, secret), or None."""
    m = _TOKEN_RE.match(token)
    return (m.group(1), m.group(2)) if m else None


def new_token() -> tuple[str, str, str]:
    """Make a new credential: (token, credential id, sha256 of the secret)."""
    alphabet = "abcdefghijklmnopqrstuvwxyz234567"
    credential_id = "".join(secrets.choice(alphabet) for _ in range(12))
    secret = secrets.token_urlsafe(32)
    return f"ssp_{credential_id}_{secret}", credential_id, hash_secret(secret)


def _timestamp(value: object, where: str) -> float:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.timestamp()
    raise AccountsError(f"{where}: expires_at must be a TOML date-time")


def _check_keys(table: dict, allowed: set[str], where: str) -> None:
    unknown = set(table) - allowed
    if unknown:
        raise AccountsError(f"{where}: unknown keys {sorted(unknown)}")


def _parse_limits(raw: object, where: str, base: Limits) -> Limits:
    if raw is None:
        return base
    if not isinstance(raw, dict):
        raise AccountsError(f"{where}: limits must be a table")
    _check_keys(raw, {*_LIMIT_KEYS, _LEGACY_WAKES_LIMIT}, f"{where}.limits")
    values: dict[str, int] = {}
    for key, value in raw.items():
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise AccountsError(f"{where}.limits.{key} must be an integer >= 0")
        values[key] = value
    if _LEGACY_WAKES_LIMIT in values:
        if "wakes" in values:
            raise AccountsError(
                f"{where}.limits: set wakes, not both wakes and callbacks"
            )
        print(
            f"subspace: {where}.limits.callbacks is read as wakes; rename it, "
            "because a later release will not accept it",
            file=sys.stderr,
        )
        values["wakes"] = values.pop(_LEGACY_WAKES_LIMIT)
    return replace(base, **values)


def _parse_credential(raw: object, where: str) -> Credential:
    if not isinstance(raw, dict):
        raise AccountsError(f"{where} must be a table")
    _check_keys(raw, {"id", "secret_sha256", "secret_sha256_file", "expires_at"}, where)
    credential_id = raw.get("id")
    if not isinstance(credential_id, str) or not _CREDENTIAL_ID_RE.match(credential_id):
        raise AccountsError(f"{where}: id must be 12 characters of a-z and 2-7")
    if ("secret_sha256" in raw) == ("secret_sha256_file" in raw):
        raise AccountsError(f"{where}: set one of secret_sha256 and secret_sha256_file")
    digest = raw.get("secret_sha256", "")
    hash_file = raw.get("secret_sha256_file", "")
    if "secret_sha256" in raw and (
        not isinstance(digest, str) or not _SHA256_RE.match(digest)
    ):
        raise AccountsError(f"{where}: secret_sha256 must be 64 lowercase hex digits")
    if "secret_sha256_file" in raw and (
        not isinstance(hash_file, str) or not Path(hash_file).is_absolute()
    ):
        raise AccountsError(f"{where}: secret_sha256_file must be an absolute path")
    expires = raw.get("expires_at")
    return Credential(
        id=credential_id,
        secret_sha256=digest,
        expires_at=None if expires is None else _timestamp(expires, where),
        secret_sha256_file=hash_file,
    )


def _seconds(raw: dict, key: str, default: float, where: str) -> float:
    value = raw.get(key, default)
    if not isinstance(value, (int, float)) or isinstance(value, bool) or value < 0:
        raise AccountsError(f"{where}: {key} must be a number >= 0")
    return float(value)


def _parse_webhook(raw: object, where: str) -> Webhook:
    if not isinstance(raw, dict):
        raise AccountsError(f"{where} must be a table")
    _check_keys(
        raw,
        {
            "handle",
            "url",
            "key",
            "key_file",
            "grace_seconds",
            "cooldown_seconds",
            "request_replies",
        },
        where,
    )
    # No handle: the account's webhook.
    handle = raw.get("handle", "")
    if "handle" in raw and (
        not isinstance(handle, str)
        or not (2 <= len(handle) <= _ID_MAX)
        or not _ID_RE.match(handle)
    ):
        raise AccountsError(f"{where}: handle must be a kebab-case agent name")
    url = raw.get("url")
    parsed = urllib.parse.urlsplit(url) if isinstance(url, str) else None
    if parsed is None or not parsed.hostname:
        raise AccountsError(f"{where}: url must be an absolute URL")
    if parsed.scheme != "https" and not (
        parsed.scheme == "http" and parsed.hostname in _LOOPBACK_HOSTS
    ):
        raise AccountsError(f"{where}: url must be https (http only on loopback)")
    if "{harness}" in parsed.scheme + parsed.netloc:
        # A client names the harness, so it must not choose the host.
        raise AccountsError(f"{where}: {{harness}} can be only in the path or query")
    key = raw.get("key", "")
    if not isinstance(key, str) or not _WEBHOOK_KEY_RE.match(key):
        # An HTTP header must be ASCII. A key that is not would fail in the
        # client, whose error repeats the header value, key included.
        raise AccountsError(
            f"{where}: key must be a string of printable ASCII with no spaces"
        )
    key_file = raw.get("key_file", "")
    if not isinstance(key_file, str) or (key_file and not Path(key_file).is_absolute()):
        raise AccountsError(f"{where}: key_file must be an absolute path")
    if key and key_file:
        raise AccountsError(f"{where}: set key or key_file, not both")
    replies = raw.get("request_replies", False)
    if not isinstance(replies, bool) or (
        replies
        and (
            handle
            or not (key or key_file)
            or not url.endswith("/v1/wake/{harness}")
            or parsed.query
            or parsed.fragment
        )
    ):
        raise AccountsError(
            f"{where}: request_replies needs a keyed account webhook ending in /v1/wake/{{harness}}"
        )
    return Webhook(
        request_replies=replies,
        handle=handle,
        url=url,
        key=key,
        key_file=key_file,
        grace_seconds=_seconds(raw, "grace_seconds", DEFAULT_WAKE_GRACE_SECONDS, where),
        cooldown_seconds=_seconds(
            raw, "cooldown_seconds", DEFAULT_WAKE_COOLDOWN_SECONDS, where
        ),
    )


def _parse_account(raw: object, index: int, default_id: str) -> Account:
    where = f"account[{index}]"
    if not isinstance(raw, dict):
        raise AccountsError(f"{where} must be a table")
    _check_keys(
        raw,
        {
            "id",
            "label",
            "channels",
            "permissions",
            "max_severity",
            "limits",
            "credential",
            "webhook",
            "session_accounts",
            "min_wake_period_seconds",
        },
        where,
    )
    account_id = raw.get("id")
    if not isinstance(account_id, str):
        raise AccountsError(f"{where}: id is required")
    validate_account_id(account_id)
    where = f"account {account_id!r}"
    # Keys that the default account's entry omits keep the built-in values, so
    # that an entry which only adds a webhook or a credential restricts nothing.
    base = (
        builtin_default(account_id)
        if account_id == default_id
        else Account(id=account_id)
    )
    label = raw.get("label", "")
    if not isinstance(label, str):
        raise AccountsError(f"{where}: label must be a string")
    channels: tuple[str, ...] | None = None
    if "channels" in raw:
        patterns = raw["channels"]
        if not isinstance(patterns, list) or not all(
            isinstance(p, str) and _CHANNEL_PATTERN_RE.match(p) for p in patterns
        ):
            raise AccountsError(
                f"{where}: channels must be a list of names or name prefixes "
                "ending in '*'"
            )
        channels = tuple(patterns)
    permissions = raw.get("permissions", sorted(base.permissions))
    if (
        not isinstance(permissions, list)
        or not all(isinstance(p, str) for p in permissions)
        or not set(permissions) <= PERMISSIONS
    ):
        raise AccountsError(
            f"{where}: permissions must be a list of {sorted(PERMISSIONS)}"
        )
    max_severity = raw.get("max_severity", base.max_severity)
    if not isinstance(max_severity, str) or max_severity not in _SEVERITY_ORDER:
        raise AccountsError(
            f"{where}: max_severity must be one of {list(_SEVERITY_ORDER)}"
        )
    session_accounts = raw.get("session_accounts", [])
    if not isinstance(session_accounts, list) or not all(
        isinstance(a, str) for a in session_accounts
    ):
        raise AccountsError(f"{where}: session_accounts must be a list of account ids")
    if session_accounts and account_id == default_id:
        raise AccountsError(
            f"{where}: the default account cannot have session_accounts"
        )
    credentials = raw.get("credential", [])
    if not isinstance(credentials, list):
        raise AccountsError(f"{where}: credential must be an array of tables")
    raw_webhooks = raw.get("webhook", [])
    if not isinstance(raw_webhooks, list):
        raise AccountsError(f"{where}: webhook must be an array of tables")
    webhooks = tuple(
        _parse_webhook(w, f"{where} webhook[{i}]") for i, w in enumerate(raw_webhooks)
    )
    handles = [w.handle for w in webhooks]
    if handles.count("") > 1:
        raise AccountsError(f"{where}: more than one webhook with no handle")
    if len(set(handles)) != len(handles):
        raise AccountsError(f"{where}: more than one webhook for a handle")
    return Account(
        id=account_id,
        label=label,
        channels=channels,
        permissions=frozenset(permissions),
        max_severity=max_severity,
        limits=_parse_limits(raw.get("limits"), where, base.limits),
        min_wake_period_seconds=_seconds(
            raw, "min_wake_period_seconds", base.min_wake_period_seconds, where
        ),
        credentials=tuple(
            _parse_credential(c, f"{where} credential[{i}]")
            for i, c in enumerate(credentials)
        ),
        webhooks=webhooks,
        session_accounts=frozenset(session_accounts),
    )


def parse(text: str, default_id: str) -> dict[str, Account]:
    """Parse the accounts file. The default account is always in the result.
    This uses only the text: it does not read the hash files, so that the
    result does not depend on whether a hash file exists."""
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise AccountsError(f"not valid TOML: {exc}") from exc
    _check_keys(data, {"account"}, "accounts file")
    raw_accounts = data.get("account", [])
    if not isinstance(raw_accounts, list):
        raise AccountsError("account must be an array of tables ([[account]])")
    accounts: dict[str, Account] = {}
    credential_ids: set[str] = set()
    hash_files: set[str] = set()
    for i, raw in enumerate(raw_accounts):
        account = _parse_account(raw, i, default_id)
        if account.id in accounts:
            raise AccountsError(f"account {account.id!r} is defined twice")
        for credential in account.credentials:
            if credential.id in credential_ids:
                raise AccountsError(f"credential {credential.id!r} is defined twice")
            credential_ids.add(credential.id)
            if not credential.secret_sha256_file:
                continue
            # Two credentials with one hash file would both accept one secret.
            hash_file = os.path.normpath(credential.secret_sha256_file)
            if hash_file in hash_files:
                raise AccountsError(
                    f"credential {credential.id!r}: secret_sha256_file "
                    f"{credential.secret_sha256_file} is used by another credential"
                )
            hash_files.add(hash_file)
        accounts[account.id] = account
    if default_id not in accounts:
        accounts[default_id] = builtin_default(default_id)
    for account in accounts.values():
        unknown = account.session_accounts - set(accounts)
        if unknown:
            raise AccountsError(
                f"account {account.id!r}: session_accounts names unknown "
                f"accounts {sorted(unknown)}"
            )
    return accounts


def accounts_path(data_dir: Path) -> Path:
    """SUBSPACE_ACCOUNTS_FILE, else <data dir>/accounts.toml."""
    override = os.environ.get("SUBSPACE_ACCOUNTS_FILE")
    return Path(override) if override else Path(data_dir) / "accounts.toml"


def _hash_file_paths(accounts: dict[str, Account]) -> list[str]:
    return [
        c.secret_sha256_file
        for a in accounts.values()
        for c in a.credentials
        if c.secret_sha256_file
    ]


class AccountStore:
    """The current accounts, loaded again when the accounts file or the state
    of a hash file changes."""

    def __init__(self, path: Path, master_token: str, default_id: str) -> None:
        self.path: Path = path
        self.default_id: str = default_id
        self._master: str = master_token
        self._stamp: tuple[int, int] | None = None
        self.accounts: dict[str, Account] = {default_id: builtin_default(default_id)}
        # The enabled credentials: credential id -> (account id, hash, credential).
        self._credentials: dict[str, tuple[str, str, Credential]] = {}
        self._states: dict[str, HashFileState] = {}
        # Hash file path -> its last read. Only one check runs at a time, so
        # only one thread uses this at a time.
        self._reads: dict[str, concurrent.futures.Future[HashFileState]] = {}
        # The check lock, and the check that waits for it. Both belong to the
        # event loop in _loop.
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock: asyncio.Lock = asyncio.Lock()
        self._queued: asyncio.Task[bool] | None = None
        # Load at startup. A file that is not valid stops the server here. No
        # event loop serves clients yet, so the wait for the hash files here
        # stops nothing.
        stamp, parsed = self._read_accounts(strict=True)
        self._publish(stamp, parsed, self._read_hash_files(_hash_file_paths(parsed)))
        # time.monotonic() when the last check ended.
        self.last_check_end: float = time.monotonic()

    def _file_stamp(self) -> tuple[int, int] | None:
        try:
            info = self.path.stat()
        except FileNotFoundError:
            return None
        except OSError:
            # Not readable: the read fails, and fails closed.
            return (-1, -1)
        return (info.st_mtime_ns, info.st_size)

    def _read_accounts(
        self, *, strict: bool
    ) -> tuple[tuple[int, int] | None, dict[str, Account]]:
        """The accounts file's stamp, and its accounts. The file is read again
        only if its stamp changed."""
        stamp = self._file_stamp()
        if not strict and stamp == self._stamp:
            return stamp, self.accounts
        try:
            text = self.path.read_text() if stamp is not None else ""
            accounts = parse(text, self.default_id)
        except Exception as exc:  # noqa: BLE001 - any failure must fail closed
            if strict:
                raise
            # Fail closed: an edit that revokes a credential must not leave it
            # valid because the edit also broke the file.
            print(
                f"subspace: {self.path}: {exc}; until the file is fixed, only the "
                "master token is accepted",
                file=sys.stderr,
            )
            accounts = {self.default_id: builtin_default(self.default_id)}
        return stamp, accounts

    def _read_hash_files(self, paths: list[str]) -> dict[str, HashFileState]:
        """Read each hash file once, all at the same time, and wait at most
        HASH_FILE_READ_SECONDS. This blocks, so the event loop calls it in a
        worker thread."""
        states: dict[str, HashFileState] = {}
        futures: dict[str, concurrent.futures.Future[HashFileState]] = {}
        for path in paths:
            previous = self._reads.get(path)
            if previous is not None and not previous.done():
                # Do not start a second read of a file whose read is stuck,
                # so that a stuck file system holds only one thread per file.
                states[path] = HashFileState(
                    reason=HASH_FILE_UNREADABLE, error="TimeoutError"
                )
                continue
            try:
                future = _start_hash_file_read(path)
            except RuntimeError as exc:
                states[path] = HashFileState(
                    reason=HASH_FILE_UNREADABLE, error=type(exc).__name__
                )
                continue
            if future is None:
                states[path] = HashFileState(
                    reason=HASH_FILE_UNREADABLE,
                    error=f"limit of {HASH_FILE_MAX_LIVE_READS} live reads",
                )
                continue
            futures[path] = self._reads[path] = future
        # Forget the ended reads of paths that the accounts file no longer has.
        for path in [p for p, f in self._reads.items() if f.done()]:
            if path not in futures:
                del self._reads[path]
        concurrent.futures.wait(futures.values(), timeout=HASH_FILE_READ_SECONDS)
        for path, future in futures.items():
            if not future.done():
                states[path] = HashFileState(
                    reason=HASH_FILE_UNREADABLE, error="TimeoutError"
                )
                continue
            del self._reads[path]
            exc = future.exception()
            states[path] = (
                future.result()
                if exc is None
                else HashFileState(
                    reason=HASH_FILE_UNREADABLE, error=type(exc).__name__
                )
            )
        return states

    def _publish(
        self,
        stamp: tuple[int, int] | None,
        accounts: dict[str, Account],
        states: dict[str, HashFileState],
    ) -> None:
        """Make ``accounts``, with the hashes in ``states``, the current
        accounts. This does not read a file, so that the result is the one
        that the check read."""
        credentials: dict[str, tuple[str, str, Credential]] = {}
        for account in accounts.values():
            for credential in account.credentials:
                digest = credential.secret_sha256
                if credential.secret_sha256_file:
                    state = states[credential.secret_sha256_file]
                    if not state.sha256:
                        # The content of the file must not go into the log.
                        print(
                            f"subspace: credential {credential.id!r} of account "
                            f"{account.id!r} is disabled: "
                            f"{credential.secret_sha256_file}: {state.describe()}",
                            file=sys.stderr,
                        )
                        continue
                    digest = state.sha256
                credentials[credential.id] = (account.id, digest, credential)
        self.accounts = accounts
        self._credentials = credentials
        self._states = states
        self._stamp = stamp

    async def check(self) -> bool:
        """Check the accounts file and the hash files, and load the accounts
        again if one changed. Returns True if it loaded them again.

        The check starts after this call. A call that comes while a check
        runs waits for it, and then shares the next check with the other calls
        that wait."""
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            # An asyncio lock or task cannot go to a different event loop.
            self._loop, self._lock, self._queued = loop, asyncio.Lock(), None
        if self._queued is None:
            self._queued = loop.create_task(self._locked_check())
        # Shield: a caller that is cancelled must not cancel the shared check.
        return await asyncio.shield(self._queued)

    async def _locked_check(self) -> bool:
        # The lock spans all the reads and the publish, so that an older check
        # cannot publish after a newer one.
        async with self._lock:
            # From here, a new call needs reads that start after it, so it
            # starts the next check.
            self._queued = None
            try:
                stamp, accounts = self._read_accounts(strict=False)
                states = await asyncio.to_thread(
                    self._read_hash_files, _hash_file_paths(accounts)
                )
                if stamp == self._stamp and states == self._states:
                    return False
                self._publish(stamp, accounts, states)
                return True
            except Exception as exc:  # noqa: BLE001 - any failure must fail closed
                self._publish_failed_check(exc)
                return True
            finally:
                self.last_check_end = time.monotonic()

    def _publish_failed_check(self, exc: Exception) -> None:
        """Disable each credential whose hash comes from a file. The check
        did not confirm these hashes, so an old hash must not stay active."""
        print(
            f"subspace: the accounts check failed: {type(exc).__name__}; the "
            "credentials with a secret_sha256_file are disabled until the next "
            "check",
            file=sys.stderr,
        )
        failed = HashFileState(reason=HASH_FILE_UNREADABLE, error=type(exc).__name__)
        accounts = self.accounts
        # A stamp that no file has, so that the next check reads the accounts
        # file again.
        self._publish(
            (-2, -2), accounts, {path: failed for path in _hash_file_paths(accounts)}
        )

    def check_due(self, min_seconds: float) -> bool:
        """True if no check runs or waits, and the last check ended at least
        ``min_seconds`` ago."""
        return (
            self._queued is None
            and not self._lock.locked()
            and time.monotonic() - self.last_check_end >= min_seconds
        )

    def well_formed(self, header: str) -> bool:
        """True if ``header`` holds the master token or a token of the
        credential form. This reads no file, so it can reject a client
        before a check."""
        if hmac.compare_digest(header.encode(), (_BEARER + self._master).encode()):
            return True
        return header.startswith(_BEARER) and (
            parse_token(header[len(_BEARER) :]) is not None
        )

    def get(self, account_id: str) -> Account | None:
        return self.accounts.get(account_id)

    def authenticate(self, header: str, now: float) -> tuple[str, str, str] | None:
        """Check an Authorization header value. Returns (account id, credential
        id, hash of the credential), or None if the token is not valid. The
        hash is empty for the master token."""
        if hmac.compare_digest(header.encode(), (_BEARER + self._master).encode()):
            return self.default_id, MASTER_CREDENTIAL_ID, ""
        if not header.startswith(_BEARER):
            return None
        parsed = parse_token(header[len(_BEARER) :])
        if parsed is None:
            return None
        credential_id, secret = parsed
        entry = self._credentials.get(credential_id)
        if entry is None:
            return None
        account_id, digest, credential = entry
        if not hmac.compare_digest(digest, hash_secret(secret)):
            return None
        if credential.expired(now):
            return None
        return account_id, credential_id, digest

    def credential_valid(
        self, account_id: str, credential_id: str, secret_sha256: str, now: float
    ) -> bool:
        """True if the credential still gives access to the account with the
        hash ``secret_sha256``, which authenticate returned."""
        if credential_id == MASTER_CREDENTIAL_ID:
            return account_id == self.default_id
        entry = self._credentials.get(credential_id)
        if entry is None or entry[0] != account_id:
            return False
        if not hmac.compare_digest(entry[1], secret_sha256):
            return False
        return not entry[2].expired(now)

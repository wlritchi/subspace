# vim: filetype=python
"""Unit tests for accounts: the accounts file, tokens, authentication, reload,
hash files, channel patterns, and the severity cap."""

import asyncio
import os
import shutil
import threading
import time
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

import accounts as a
import subspace_protocol as proto
from _harness import load_server

MASTER = "master-secret"


def _credential_block(token_parts: tuple[str, str, str], expires: str = "") -> str:
    _token, credential_id, digest = token_parts
    extra = f"\nexpires_at = {expires}" if expires else ""
    return (
        f'[[account.credential]]\nid = "{credential_id}"\n'
        f'secret_sha256 = "{digest}"{extra}\n'
    )


def _file_block(credential_id: str, hash_file: Path | str) -> str:
    return (
        f'[[account.credential]]\nid = "{credential_id}"\n'
        f'secret_sha256_file = "{hash_file}"\n'
    )


def _write(path: Path, text: str) -> None:
    path.write_text(text)
    # Make sure the reload check sees a change even within one mtime tick.
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))


def _check(store: a.AccountStore) -> bool:
    return asyncio.run(store.check())


def _bearer(token: str) -> str:
    return f"Bearer {token}"


def test_new_token_parses() -> None:
    token, credential_id, digest = a.new_token()
    assert token.startswith(f"ssp_{credential_id}_")
    parsed = a.parse_token(token)
    assert parsed is not None and parsed[0] == credential_id
    assert a.hash_secret(parsed[1]) == digest


@pytest.mark.parametrize(
    "bad", ["", "ssp_short_secretsecretsecretsecret", "xyz_abcdefghijkl_" + "s" * 30]
)
def test_parse_token_rejects(bad: str) -> None:
    assert a.parse_token(bad) is None


def test_no_file_gives_builtin_default(tmp_path: Path) -> None:
    store = a.AccountStore(tmp_path / "accounts.toml", MASTER, "default")
    default = store.get("default")
    assert default is not None
    assert default.permissions == a.PERMISSIONS
    assert default.channels is None
    assert default.max_severity == "high"
    assert default.limits == a.UNLIMITED
    assert store.authenticate(_bearer(MASTER), 0.0) == ("default", "master", "")
    assert store.authenticate("Bearer wrong", 0.0) is None
    assert store.authenticate("", 0.0) is None


def test_file_account_defaults_and_auth(tmp_path: Path) -> None:
    parts = a.new_token()
    path = tmp_path / "accounts.toml"
    _write(path, '[[account]]\nid = "ci"\n' + _credential_block(parts))
    store = a.AccountStore(path, MASTER, "default")
    ci = store.get("ci")
    assert ci is not None
    assert ci.permissions == {"messaging"}
    assert ci.max_severity == "normal"
    assert ci.limits == a.Limits()
    assert ci.channels is None
    assert store.authenticate(_bearer(parts[0]), 0.0) == ("ci", parts[1], parts[2])
    assert store.authenticate(_bearer(parts[0]) + "x", 0.0) is None
    # The default account is still there, from the built-in definition.
    assert store.get("default").permissions == a.PERMISSIONS


def test_file_can_redefine_default_account(tmp_path: Path) -> None:
    path = tmp_path / "accounts.toml"
    _write(path, '[[account]]\nid = "home"\npermissions = ["messaging", "pr"]\n')
    store = a.AccountStore(path, MASTER, "home")
    home = store.get("home")
    assert home.permissions == {"messaging", "pr"}
    assert store.authenticate(_bearer(MASTER), 0.0) == ("home", "master", "")


def test_default_account_entry_keeps_builtin_values(tmp_path: Path) -> None:
    path = tmp_path / "accounts.toml"
    _write(
        path,
        '[[account]]\nid = "default"\n'
        "[account.limits]\nsessions = 50\n"
        '[[account.webhook]]\nurl = "https://hooks.example.com/wake"\n',
    )
    store = a.AccountStore(path, MASTER, "default")
    default = store.get("default")
    assert default.permissions == a.PERMISSIONS
    assert default.channels is None
    assert default.max_severity == "high"
    # A limit that the entry sets applies; the others stay unlimited.
    assert default.limits == a.Limits(
        sessions=50,
        posts_per_minute=None,
        channels=None,
        pr_subscriptions=None,
        wakes=None,
    )
    assert default.webhook("anyone") is not None


def test_expired_credential(tmp_path: Path) -> None:
    parts = a.new_token()
    path = tmp_path / "accounts.toml"
    _write(
        path,
        '[[account]]\nid = "ci"\n' + _credential_block(parts, "2020-01-01T00:00:00Z"),
    )
    store = a.AccountStore(path, MASTER, "default")
    assert store.authenticate(_bearer(parts[0]), time.time()) is None
    assert not store.credential_valid("ci", parts[1], parts[2], time.time())


def test_reload_revokes(tmp_path: Path) -> None:
    parts = a.new_token()
    path = tmp_path / "accounts.toml"
    _write(path, '[[account]]\nid = "ci"\n' + _credential_block(parts))
    store = a.AccountStore(path, MASTER, "default")
    assert store.credential_valid("ci", parts[1], parts[2], 0.0)
    assert not _check(store)

    _write(path, '[[account]]\nid = "ci"\n')  # credential removed
    assert _check(store)
    assert not store.credential_valid("ci", parts[1], parts[2], 0.0)
    assert store.credential_valid("default", "master", "", 0.0)


def test_broken_file_at_reload_fails_closed(tmp_path: Path) -> None:
    parts = a.new_token()
    path = tmp_path / "accounts.toml"
    _write(path, '[[account]]\nid = "ci"\n' + _credential_block(parts))
    store = a.AccountStore(path, MASTER, "default")
    _write(path, "not = [valid")
    assert _check(store)
    assert store.get("ci") is None
    assert not store.credential_valid("ci", parts[1], parts[2], 0.0)
    assert store.authenticate(_bearer(parts[0]), 0.0) is None
    assert store.authenticate(_bearer(MASTER), 0.0) == ("default", "master", "")
    # Fixing the file brings the account back.
    _write(path, '[[account]]\nid = "ci"\n' + _credential_block(parts))
    assert _check(store)
    assert store.credential_valid("ci", parts[1], parts[2], 0.0)


def test_strict_load_at_startup(tmp_path: Path) -> None:
    path = tmp_path / "accounts.toml"
    _write(path, '[[account]]\nid = "ci"\npermissions = ["root"]\n')
    with pytest.raises(a.AccountsError):
        a.AccountStore(path, MASTER, "default")


@pytest.mark.parametrize(
    "text",
    [
        '[[account]]\nid = "Bad"\n',
        '[[account]]\nid = "ci"\nunknown = 1\n',
        '[[account]]\nid = "ci"\n[[account]]\nid = "ci"\n',
        '[[account]]\nid = "ci"\nchannels = ["a*b"]\n',
        '[[account]]\nid = "ci"\nmax_severity = "loud"\n',
        '[[account]]\nid = "ci"\n[account.limits]\nchannels = -1\n',
        '[[account]]\nid = "ci"\n[account.limits]\nbogus = 1\n',
        '[[account]]\nid = "ci"\n[[account.credential]]\nid = "x"\nsecret_sha256 = "y"\n',
    ],
)
def test_invalid_files(text: str) -> None:
    with pytest.raises(a.AccountsError):
        a.parse(text, "default")


def test_session_accounts_parses() -> None:
    text = (
        '[[account]]\nid = "owner"\npermissions = ["messaging"]\n'
        'session_accounts = ["default"]\n'
        '[[account]]\nid = "ci"\nsession_accounts = ["owner", "default"]\n'
    )
    parsed = a.parse(text, "default")
    assert parsed["owner"].session_accounts == frozenset({"default"})
    assert parsed["ci"].session_accounts == frozenset({"owner", "default"})
    assert parsed["default"].session_accounts == frozenset()


@pytest.mark.parametrize(
    "text",
    [
        # Not valid for the default account, built-in or in the file.
        '[[account]]\nid = "default"\nsession_accounts = ["ci"]\n'
        '[[account]]\nid = "ci"\n',
        # An account id that does not exist.
        '[[account]]\nid = "ci"\nsession_accounts = ["nope"]\n',
        '[[account]]\nid = "ci"\nsession_accounts = "default"\n',
        '[[account]]\nid = "ci"\nsession_accounts = [1]\n',
    ],
)
def test_invalid_session_accounts(text: str) -> None:
    with pytest.raises(a.AccountsError):
        a.parse(text, "default")


def test_duplicate_credential_ids_across_accounts() -> None:
    _token, credential_id, digest = a.new_token()
    block = (
        f'[[account.credential]]\nid = "{credential_id}"\nsecret_sha256 = "{digest}"\n'
    )
    text = '[[account]]\nid = "one"\n' + block + '[[account]]\nid = "two"\n' + block
    with pytest.raises(a.AccountsError):
        a.parse(text, "default")


# --------------------------------------------------------------------------- #
# hash files: parse
# --------------------------------------------------------------------------- #


def test_hash_file_credential_parses(tmp_path: Path) -> None:
    hash_file = tmp_path / "ci.sha256"
    parsed = a.parse(
        '[[account]]\nid = "ci"\n' + _file_block("k3j2x2m4p7qa", hash_file), "default"
    )
    credential = parsed["ci"].credentials[0]
    assert credential.secret_sha256_file == str(hash_file)
    assert credential.secret_sha256 == ""


@pytest.mark.parametrize(
    ("keys", "error"),
    [
        (
            f'secret_sha256 = "{"a" * 64}"\nsecret_sha256_file = "/etc/keys/ci"\n',
            "set one of",
        ),
        ("", "set one of"),
        ('secret_sha256_file = "keys/ci"\n', "absolute path"),
        ('secret_sha256_file = ""\n', "absolute path"),
        ("secret_sha256_file = 1\n", "absolute path"),
    ],
    ids=["both", "neither", "relative", "empty", "not-a-string"],
)
def test_invalid_hash_file_keys(keys: str, error: str) -> None:
    text = (
        f'[[account]]\nid = "ci"\n[[account.credential]]\nid = "k3j2x2m4p7qa"\n{keys}'
    )
    with pytest.raises(a.AccountsError, match=error):
        a.parse(text, "default")


@pytest.mark.parametrize(
    "second",
    ["/etc/keys/ci", "/etc//keys/./ci"],
    ids=["same", "same-after-normalization"],
)
def test_two_credentials_with_one_hash_file(second: str) -> None:
    text = (
        '[[account]]\nid = "one"\n'
        + _file_block("aaaaaaaaaaaa", "/etc/keys/ci")
        + '[[account]]\nid = "two"\n'
        + _file_block("bbbbbbbbbbbb", second)
    )
    with pytest.raises(a.AccountsError, match="used by another credential"):
        a.parse(text, "default")


def test_duplicate_credential_id_with_missing_hash_file(tmp_path: Path) -> None:
    present = tmp_path / "present.sha256"
    present.write_text("a" * 64)
    text = (
        '[[account]]\nid = "one"\n'
        + _file_block("aaaaaaaaaaaa", present)
        + '[[account]]\nid = "two"\n'
        + _file_block("aaaaaaaaaaaa", tmp_path / "missing.sha256")
    )
    with pytest.raises(a.AccountsError, match="defined twice"):
        a.parse(text, "default")
    path = tmp_path / "accounts.toml"
    _write(path, text)
    with pytest.raises(a.AccountsError, match="defined twice"):
        a.AccountStore(path, MASTER, "default")


# --------------------------------------------------------------------------- #
# hash files: state
# --------------------------------------------------------------------------- #


def _two_accounts(tmp_path: Path, hash_file: Path) -> tuple[Path, str, str]:
    """Write an accounts file: "ci" takes its hash from ``hash_file``, and
    "other" has an inline hash. Returns (path, ci token, other token)."""
    _token, ci_id, _digest = a.new_token()
    other = a.new_token()
    path = tmp_path / "accounts.toml"
    _write(
        path,
        '[[account]]\nid = "ci"\n'
        + _file_block(ci_id, hash_file)
        + '[[account]]\nid = "other"\n'
        + _credential_block(other),
    )
    return path, ci_id, other[0]


def _token_for(credential_id: str, secret: str) -> str:
    return f"ssp_{credential_id}_{secret}"


SECRET = "s" * 43
SECRET_HASH = a.hash_secret(SECRET)


def test_valid_hash_file_gives_working_credential(tmp_path: Path) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(f"  {SECRET_HASH}\n")
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    token = _token_for(ci_id, SECRET)
    assert store.authenticate(_bearer(token), 0.0) == ("ci", ci_id, SECRET_HASH)
    assert store.credential_valid("ci", ci_id, SECRET_HASH, 0.0)


def _make_bad_hash_file(tmp_path: Path, kind: str) -> Path:
    path = tmp_path / "ci.sha256"
    if kind == "missing":
        pass
    elif kind == "unreadable":
        path.write_text(SECRET_HASH)
        path.chmod(0)
    elif kind == "parent-not-a-directory":
        (tmp_path / "plain").write_text("")
        path = tmp_path / "plain" / "ci.sha256"
    elif kind == "empty":
        path.write_text("")
    elif kind == "larger-than-limit":
        path.write_text(SECRET_HASH + "\n" * (a.HASH_FILE_MAX_BYTES - 63))
    elif kind == "binary":
        path.write_bytes(b"\xff\xfe" + SECRET_HASH.encode())
    elif kind == "upper-case":
        path.write_text(SECRET_HASH.upper())
    elif kind == "sha256sum":
        path.write_text(f"{SECRET_HASH}  secret.txt\n")
    elif kind == "fifo":
        os.mkfifo(path)
    elif kind == "directory":
        path.mkdir()
    else:
        raise ValueError(kind)
    return path


@pytest.mark.parametrize(
    ("kind", "reason"),
    [
        ("missing", "missing"),
        ("unreadable", "unreadable (PermissionError)"),
        ("parent-not-a-directory", "unreadable (NotADirectoryError)"),
        ("empty", "not a valid hash"),
        ("larger-than-limit", "not a valid hash"),
        ("binary", "not a valid hash"),
        ("upper-case", "not a valid hash"),
        ("sha256sum", "not a valid hash"),
        ("fifo", "not a regular file"),
        ("directory", "not a regular file"),
    ],
)
def test_bad_hash_file_disables_only_its_credential(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], kind: str, reason: str
) -> None:
    if kind == "unreadable" and os.geteuid() == 0:
        pytest.skip("root can read a file with mode 000")
    hash_file = _make_bad_hash_file(tmp_path, kind)
    path, ci_id, other_token = _two_accounts(tmp_path, hash_file)
    start = time.monotonic()
    store = a.AccountStore(path, MASTER, "default")
    # A FIFO must not block: a blocked read gives "unreadable" after the
    # read limit, not "not a regular file".
    assert time.monotonic() - start < a.HASH_FILE_READ_SECONDS
    assert store.get("ci") is not None
    assert store.authenticate(_bearer(_token_for(ci_id, SECRET)), 0.0) is None
    assert not store.credential_valid("ci", ci_id, SECRET_HASH, 0.0)
    assert store.authenticate(_bearer(other_token), 0.0) is not None
    assert store.authenticate(_bearer(MASTER), 0.0) is not None
    err = capsys.readouterr().err
    assert f"credential {ci_id!r} of account 'ci' is disabled" in err
    assert f"{hash_file}: {reason}" in err
    # The log never gives the content.
    if kind in ("upper-case", "sha256sum", "larger-than-limit", "binary"):
        assert SECRET_HASH not in err and SECRET_HASH.upper() not in err


def test_log_line_does_not_give_content(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text("SENTINEL-CONTENT-4f2a\n")
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    a.AccountStore(path, MASTER, "default")
    err = capsys.readouterr().err
    lines = [line for line in err.splitlines() if "is disabled" in line]
    assert lines == [
        f"subspace: credential {ci_id!r} of account 'ci' is disabled: "
        f"{hash_file}: not a valid hash"
    ]
    assert "SENTINEL" not in err


def test_slow_read_gives_unreadable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, other_token = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    release = threading.Event()
    calls: list[str] = []
    real = a.read_hash_file

    def stuck(target: str) -> a.HashFileState:
        calls.append(target)
        release.wait(30)
        return real(target)

    monkeypatch.setattr(a, "read_hash_file", stuck)
    monkeypatch.setattr(a, "HASH_FILE_READ_SECONDS", 0.2)
    try:
        assert _check(store)
        assert store.authenticate(_bearer(_token_for(ci_id, SECRET)), 0.0) is None
        assert store.authenticate(_bearer(other_token), 0.0) is not None
        assert "unreadable (TimeoutError)" in capsys.readouterr().err
        # The stuck read holds its thread. The next check does not start a
        # second read of the same file.
        assert not _check(store)
        assert calls == [str(hash_file)]
    finally:
        release.set()
        _join_reads(store)
    # When the stuck read ended, the next check reads the file again.
    assert _check(store)
    assert store.authenticate(_bearer(_token_for(ci_id, SECRET)), 0.0) is not None


def _join_reads(store: a.AccountStore) -> None:
    """Wait for the reads of ``store`` that did not end, so that no read of
    this test is live in the next test."""
    for future in list(store._reads.values()):
        future.result(timeout=60)


class _Blocker:
    """A fake reader: a read of a path in ``blocked`` waits until ``release``
    is set. Other paths are read as usual."""

    def __init__(self, blocked: list[Path]) -> None:
        self.blocked: set[str] = {str(p) for p in blocked}
        self.release: threading.Event = threading.Event()
        self._real: Callable[[str], a.HashFileState] = a.read_hash_file

    def __call__(self, target: str) -> a.HashFileState:
        if target in self.blocked:
            self.release.wait(60)
        return self._real(target)


def _file_accounts(path: Path, hash_files: list[Path]) -> list[str]:
    """Write an accounts file with one credential for each hash file, in
    order. Returns the credential ids."""
    ids = [a.new_token()[1] for _ in hash_files]
    blocks = "".join(_file_block(i, f) for i, f in zip(ids, hash_files))
    _write(path, '[[account]]\nid = "ci"\n' + blocks)
    return ids


@pytest.fixture
def blocker_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    # A read of a good file ends in much less time than this. A check waits
    # this long for the blocked reads.
    monkeypatch.setattr(a, "HASH_FILE_READ_SECONDS", 1.0)
    assert a.live_hash_file_reads() == 0


@pytest.mark.usefixtures("blocker_limit")
@pytest.mark.parametrize("stuck_count", [8, 16])
def test_stuck_reads_do_not_block_other_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stuck_count: int
) -> None:
    stuck = [tmp_path / f"stuck-{i}.sha256" for i in range(stuck_count)]
    good = tmp_path / "good.sha256"
    good.write_text(SECRET_HASH)
    blocker = _Blocker(stuck)
    monkeypatch.setattr(a, "read_hash_file", blocker)
    path = tmp_path / "accounts.toml"
    # The stuck files come first, so that their reads start first.
    ids = _file_accounts(path, [*stuck, good])
    token = _bearer(_token_for(ids[-1], SECRET))
    store = a.AccountStore(path, MASTER, "default")
    try:
        # The load at startup is the first check.
        assert store.authenticate(token, 0.0) == ("ci", ids[-1], SECRET_HASH)
        for _ in range(2):
            _check(store)
            assert store.authenticate(token, 0.0) is not None
            # One live read for each stuck path, and no more.
            assert a.live_hash_file_reads() == stuck_count
    finally:
        blocker.release.set()
        _join_reads(store)


@pytest.mark.usefixtures("blocker_limit")
def test_new_path_works_while_removed_paths_are_stuck(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stuck = [tmp_path / f"old-{i}.sha256" for i in range(8)]
    blocker = _Blocker(stuck)
    monkeypatch.setattr(a, "read_hash_file", blocker)
    path = tmp_path / "accounts.toml"
    _file_accounts(path, stuck)
    store = a.AccountStore(path, MASTER, "default")
    stuck_reads = list(store._reads.values())
    try:
        good = tmp_path / "new.sha256"
        good.write_text(SECRET_HASH)
        (new_id,) = _file_accounts(path, [good])
        assert _check(store)
        token = _bearer(_token_for(new_id, SECRET))
        assert store.authenticate(token, 0.0) == ("ci", new_id, SECRET_HASH)
    finally:
        blocker.release.set()
        for future in stuck_reads:
            future.result(timeout=60)


@pytest.mark.usefixtures("blocker_limit")
def test_live_read_limit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(a, "HASH_FILE_MAX_LIVE_READS", 4)
    stuck = [tmp_path / f"stuck-{i}.sha256" for i in range(4)]
    good = tmp_path / "good.sha256"
    good.write_text(SECRET_HASH)
    blocker = _Blocker(stuck)
    monkeypatch.setattr(a, "read_hash_file", blocker)
    path = tmp_path / "accounts.toml"
    ids = _file_accounts(path, [*stuck, good])
    token = _bearer(_token_for(ids[-1], SECRET))
    store = a.AccountStore(path, MASTER, "default")
    try:
        assert store.authenticate(token, 0.0) is None
        assert f"{good}: unreadable (limit of 4 live reads)" in capsys.readouterr().err
    finally:
        blocker.release.set()
        _join_reads(store)
    assert a.live_hash_file_reads() == 0
    assert _check(store)
    assert store.authenticate(token, 0.0) == ("ci", ids[-1], SECRET_HASH)


# --------------------------------------------------------------------------- #
# hash files: failures of the check
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(("size", "valid"), [(1024, True), (1025, False)])
def test_size_limit_does_not_trust_st_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, size: int, valid: bool
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH + "\n" * (size - len(SECRET_HASH)))
    real = os.fstat

    def zero_size(fd: int) -> os.stat_result:
        info = real(fd)
        return os.stat_result(
            (
                info.st_mode,
                info.st_ino,
                info.st_dev,
                info.st_nlink,
                info.st_uid,
                info.st_gid,
                0,
                int(info.st_atime),
                int(info.st_mtime),
                int(info.st_ctime),
            )
        )

    monkeypatch.setattr(a.os, "fstat", zero_size)
    state = a.read_hash_file(str(hash_file))
    monkeypatch.undo()
    if valid:
        assert state == a.HashFileState(sha256=SECRET_HASH)
    else:
        assert state == a.HashFileState(reason=a.HASH_FILE_NOT_A_HASH)


def test_reader_that_cannot_start_disables_credential(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, other_token = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    token = _bearer(_token_for(ci_id, SECRET))
    assert store.authenticate(token, 0.0) is not None
    hash_file.unlink()

    def no_thread(self: threading.Thread) -> None:
        raise RuntimeError("can't start new thread")

    async def scenario() -> bool:
        # Start the worker thread of asyncio.to_thread before thread starts
        # fail, so that only the hash file read cannot start.
        await asyncio.to_thread(lambda: None)
        with monkeypatch.context() as m:
            m.setattr(threading.Thread, "start", no_thread)
            return await store.check()

    assert asyncio.run(scenario())
    assert store.authenticate(token, 0.0) is None
    assert store.authenticate(_bearer(other_token), 0.0) is not None
    assert "unreadable (RuntimeError)" in capsys.readouterr().err


def test_failed_check_disables_file_credentials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, other_token = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    token = _bearer(_token_for(ci_id, SECRET))
    hash_file.unlink()

    def broken(paths: list[str]) -> dict[str, a.HashFileState]:
        raise ValueError("unexpected")

    monkeypatch.setattr(store, "_read_hash_files", broken)
    assert _check(store)
    assert store.authenticate(token, 0.0) is None
    assert not store.credential_valid("ci", ci_id, SECRET_HASH, 0.0)
    assert store.authenticate(_bearer(other_token), 0.0) is not None
    assert store.authenticate(_bearer(MASTER), 0.0) is not None
    assert "the accounts check failed: ValueError" in capsys.readouterr().err
    # The next check that works loads the accounts again.
    monkeypatch.undo()
    hash_file.write_text(SECRET_HASH)
    assert _check(store)
    assert store.authenticate(token, 0.0) is not None


# --------------------------------------------------------------------------- #
# hash files: reload
# --------------------------------------------------------------------------- #


def test_changed_hash_file_with_same_time_and_size(tmp_path: Path) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    before = hash_file.stat()
    new_secret = "n" * 43
    hash_file.write_text(a.hash_secret(new_secret))
    os.utime(hash_file, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert hash_file.stat().st_mtime_ns == before.st_mtime_ns
    assert hash_file.stat().st_size == before.st_size
    assert _check(store)
    assert store.authenticate(_bearer(_token_for(ci_id, SECRET)), 0.0) is None
    assert store.authenticate(_bearer(_token_for(ci_id, new_secret)), 0.0) is not None
    assert not _check(store)


def test_hash_file_created_after_startup(tmp_path: Path) -> None:
    hash_file = tmp_path / "ci.sha256"
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    token = _bearer(_token_for(ci_id, SECRET))
    assert store.authenticate(token, 0.0) is None
    assert not _check(store)
    hash_file.write_text(SECRET_HASH)
    assert _check(store)
    assert store.authenticate(token, 0.0) == ("ci", ci_id, SECRET_HASH)


@pytest.mark.parametrize("change", ["missing", "unreadable"])
def test_hash_file_becomes_bad(tmp_path: Path, change: str) -> None:
    directory = tmp_path / "keys"
    directory.mkdir()
    hash_file = directory / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, other_token = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    token = _bearer(_token_for(ci_id, SECRET))
    assert store.authenticate(token, 0.0) is not None
    if change == "missing":
        hash_file.unlink()
    else:
        # A path through a regular file gives a system error for any user.
        shutil.rmtree(directory)
        directory.write_text("")
    assert _check(store)
    assert store.authenticate(token, 0.0) is None
    assert not store.credential_valid("ci", ci_id, SECRET_HASH, 0.0)
    assert store.authenticate(_bearer(other_token), 0.0) is not None


def test_change_between_check_and_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    second, third = "2" * 43, "3" * 43
    hash_file.write_text(a.hash_secret(second))
    real = a.read_hash_file

    def read_then_write(target: str) -> a.HashFileState:
        state = real(target)
        # A write that comes after the read and before the load.
        Path(target).write_text(a.hash_secret(third))
        return state

    monkeypatch.setattr(a, "read_hash_file", read_then_write)
    assert _check(store)
    monkeypatch.setattr(a, "read_hash_file", real)
    # The load used the state that the check read. It did not read again.
    assert store.authenticate(_bearer(_token_for(ci_id, second)), 0.0) is not None
    assert store.authenticate(_bearer(_token_for(ci_id, third)), 0.0) is None
    # The next check sees the write, and the old hash does not stay active.
    assert _check(store)
    assert store.authenticate(_bearer(_token_for(ci_id, second)), 0.0) is None
    assert store.authenticate(_bearer(_token_for(ci_id, third)), 0.0) is not None


def test_checks_run_one_after_the_other(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    old, new = "o" * 43, "n" * 43
    hash_file.write_text(a.hash_secret(old))
    real = a.read_hash_file
    first_read = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    active: list[int] = [0, 0]  # now, highest
    reads: list[a.HashFileState] = []

    def slow_first(target: str) -> a.HashFileState:
        with lock:
            active[0] += 1
            active[1] = max(active)
        state = real(target)
        reads.append(state)
        if len(reads) == 1:
            first_read.set()
            # Hold the check that read the old hash until the new hash is
            # written and the other checks have started.
            release.wait(10)
        with lock:
            active[0] -= 1
        return state

    monkeypatch.setattr(a, "read_hash_file", slow_first)

    async def scenario() -> list[bool]:
        first = asyncio.create_task(store.check())
        await asyncio.to_thread(first_read.wait, 10)
        hash_file.write_text(a.hash_secret(new))
        second = asyncio.create_task(store.check())
        third = asyncio.create_task(store.check())
        await asyncio.sleep(0.2)
        # The other checks wait for the lock: they have not read yet.
        assert len(reads) == 1
        release.set()
        return list(await asyncio.gather(first, second, third))

    assert asyncio.run(scenario()) == [True, True, True]
    assert active[1] == 1
    # The two calls that came during the first check shared one check.
    assert [s.sha256 for s in reads] == [a.hash_secret(old), a.hash_secret(new)]
    assert store.authenticate(_bearer(_token_for(ci_id, old)), 0.0) is None
    assert store.authenticate(_bearer(_token_for(ci_id, new)), 0.0) is not None


# --------------------------------------------------------------------------- #
# hash files: connections
# --------------------------------------------------------------------------- #


class _FakeWS:
    """A server connection with the handshake header ``header``, which sends
    no frame."""

    def __init__(self, header: str = "") -> None:
        self.closed: list[tuple[int, str]] = []
        self.request: SimpleNamespace = SimpleNamespace(
            headers={proto.AUTH_HEADER: header}
        )

    async def close(self, code: int, reason: str) -> None:
        self.closed.append((code, reason))

    def __aiter__(self) -> "_FakeWS":
        return self

    async def __anext__(self) -> str:
        raise StopAsyncIteration


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> ModuleType:
    return load_server(tmp_path_factory.mktemp("server"))


def _connect(server: ModuleType, store: a.AccountStore, token: str) -> _FakeWS:
    auth = store.authenticate(_bearer(token), time.time())
    assert auth is not None
    ws = _FakeWS()
    server.ALL_CONNECTIONS.add(server.Connection(ws, *auth))
    return ws


def _run_check(server: ModuleType) -> None:
    asyncio.run(server._check_credentials())


@pytest.fixture
def isolated(server: ModuleType, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.setattr(server, "ALL_CONNECTIONS", set())
    monkeypatch.setattr(server, "TOPICS", {})
    monkeypatch.setattr(server, "TRACKERS", {})
    return server


def test_changed_hash_file_closes_old_connections(
    isolated: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, other_token = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    monkeypatch.setattr(isolated, "ACCOUNTS", store)
    old_ws = _connect(isolated, store, _token_for(ci_id, SECRET))
    other_ws = _connect(isolated, store, other_token)
    master_ws = _connect(isolated, store, MASTER)
    _run_check(isolated)
    assert old_ws.closed == []

    new_secret = "n" * 43
    hash_file.write_text(a.hash_secret(new_secret))
    _run_check(isolated)
    assert old_ws.closed == [(proto.UNAUTHORIZED_CLOSE_CODE, "credential revoked")]
    assert other_ws.closed == [] and master_ws.closed == []
    assert store.authenticate(_bearer(_token_for(ci_id, SECRET)), 0.0) is None
    new_ws = _connect(isolated, store, _token_for(ci_id, new_secret))
    _run_check(isolated)
    assert new_ws.closed == []


def test_inline_hash_edit_closes_old_connections(
    isolated: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _token, ci_id, _digest = a.new_token()
    path = tmp_path / "accounts.toml"
    old_secret, new_secret = "o" * 43, "n" * 43
    old_block = _credential_block(("", ci_id, a.hash_secret(old_secret)))
    _write(path, '[[account]]\nid = "ci"\n' + old_block)
    store = a.AccountStore(path, MASTER, "default")
    monkeypatch.setattr(isolated, "ACCOUNTS", store)
    old_ws = _connect(isolated, store, _token_for(ci_id, old_secret))
    master_ws = _connect(isolated, store, MASTER)
    new_block = _credential_block(("", ci_id, a.hash_secret(new_secret)))
    _write(path, '[[account]]\nid = "ci"\n' + new_block)
    _run_check(isolated)
    assert old_ws.closed == [(proto.UNAUTHORIZED_CLOSE_CODE, "credential revoked")]
    assert master_ws.closed == []
    assert store.authenticate(_bearer(_token_for(ci_id, old_secret)), 0.0) is None
    assert store.authenticate(_bearer(_token_for(ci_id, new_secret)), 0.0) is not None


def test_disabled_credential_closes_connections(
    isolated: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, other_token = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    monkeypatch.setattr(isolated, "ACCOUNTS", store)
    ws = _connect(isolated, store, _token_for(ci_id, SECRET))
    other_ws = _connect(isolated, store, other_token)
    hash_file.write_text("not a hash")
    _run_check(isolated)
    assert ws.closed == [(proto.UNAUTHORIZED_CLOSE_CODE, "credential revoked")]
    assert other_ws.closed == []
    # A valid hash again enables the credential for new connections.
    hash_file.write_text(SECRET_HASH)
    _run_check(isolated)
    assert store.authenticate(_bearer(_token_for(ci_id, SECRET)), 0.0) is not None


def _count_reads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    reads: list[str] = []
    real = a.read_hash_file

    def counting(target: str) -> a.HashFileState:
        reads.append(target)
        return real(target)

    monkeypatch.setattr(a, "read_hash_file", counting)
    return reads


def test_connect_check_closes_changed_connections(
    isolated: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    monkeypatch.setattr(isolated, "ACCOUNTS", store)
    old_ws = _connect(isolated, store, _token_for(ci_id, SECRET))
    hash_file.write_text(a.hash_secret("n" * 43))
    store.last_check_end = time.monotonic() - 10
    new_ws = _FakeWS(_bearer(MASTER))
    asyncio.run(isolated._handle(new_ws))
    # The check that the connect started closed the old connection.
    assert old_ws.closed == [(proto.UNAUTHORIZED_CLOSE_CODE, "credential revoked")]
    assert new_ws.closed == []


@pytest.mark.parametrize(
    "header",
    ["", "Basic abc", "Bearer", "Bearer junk", "Bearer ssp_short_x", "master-secret"],
)
def test_malformed_connects_read_no_hash_file(
    isolated: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    header: str,
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, _ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    monkeypatch.setattr(isolated, "ACCOUNTS", store)
    reads = _count_reads(monkeypatch)
    store.last_check_end = time.monotonic() - 10

    async def burst() -> list[_FakeWS]:
        sockets = [_FakeWS(header) for _ in range(20)]
        await asyncio.gather(*(isolated._handle(ws) for ws in sockets))
        return sockets

    for ws in asyncio.run(burst()):
        assert ws.closed == [(proto.UNAUTHORIZED_CLOSE_CODE, "unauthorized")]
    assert reads == []


def test_connect_burst_runs_at_most_one_check(
    isolated: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hash_file = tmp_path / "ci.sha256"
    hash_file.write_text(SECRET_HASH)
    path, ci_id, _other = _two_accounts(tmp_path, hash_file)
    store = a.AccountStore(path, MASTER, "default")
    monkeypatch.setattr(isolated, "ACCOUNTS", store)
    reads = _count_reads(monkeypatch)
    store.last_check_end = time.monotonic() - 10
    token = _bearer(_token_for(ci_id, SECRET))

    async def burst() -> None:
        await asyncio.gather(*(isolated._handle(_FakeWS(token)) for _ in range(10)))
        for _ in range(10):
            await isolated._handle(_FakeWS(token))

    asyncio.run(burst())
    assert reads == [str(hash_file)]


# --------------------------------------------------------------------------- #
# channel patterns, severity, limits, webhooks
# --------------------------------------------------------------------------- #


def test_channel_patterns() -> None:
    account = a.Account(id="ci", channels=("ops", "ci-*"))
    assert account.allows_channel("ops")
    assert account.allows_channel("ci-builds")
    assert not account.allows_channel("ci")
    assert not account.allows_channel("ops-2")
    assert a.Account(id="x", channels=("*",)).allows_channel("anything")
    assert a.Account(id="x").allows_channel("anything")
    assert not a.Account(id="x", channels=()).allows_channel("anything")


def test_cap_severity() -> None:
    account = a.Account(id="ci", max_severity="normal")
    assert account.cap_severity("high") == "normal"
    assert account.cap_severity("normal") == "normal"
    assert account.cap_severity("low") == "low"


def test_limits_parse() -> None:
    accounts = a.parse(
        '[[account]]\nid = "ci"\n[account.limits]\nposts_per_minute = 5\nwakes = 2\n',
        "default",
    )
    limits = accounts["ci"].limits
    assert limits.posts_per_minute == 5 and limits.wakes == 2
    assert limits.channels == 10 and limits.pr_subscriptions == 0
    assert limits.sessions == 20


def test_callbacks_limit_is_read_as_wakes(capsys: pytest.CaptureFixture[str]) -> None:
    accounts = a.parse(
        '[[account]]\nid = "ci"\n[account.limits]\ncallbacks = 3\n', "default"
    )
    assert accounts["ci"].limits.wakes == 3
    assert "callbacks is read as wakes" in capsys.readouterr().err
    with pytest.raises(a.AccountsError, match="not both"):
        a.parse(
            '[[account]]\nid = "ci"\n[account.limits]\ncallbacks = 3\nwakes = 1\n',
            "default",
        )


def test_min_wake_period() -> None:
    accounts = a.parse(
        '[[account]]\nid = "ci"\n'
        '[[account]]\nid = "fast"\nmin_wake_period_seconds = 60\n',
        "default",
    )
    assert accounts["ci"].min_wake_period_seconds == 3600.0
    assert accounts["default"].min_wake_period_seconds == 3600.0
    assert accounts["fast"].min_wake_period_seconds == 60.0
    with pytest.raises(a.AccountsError, match="min_wake_period_seconds"):
        a.parse('[[account]]\nid = "ci"\nmin_wake_period_seconds = -1\n', "default")


def test_default_account_id_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SUBSPACE_DEFAULT_ACCOUNT", raising=False)
    assert a.default_account_id() == "default"
    monkeypatch.setenv("SUBSPACE_DEFAULT_ACCOUNT", "home")
    assert a.default_account_id() == "home"
    monkeypatch.setenv("SUBSPACE_DEFAULT_ACCOUNT", "Not Valid")
    with pytest.raises(a.AccountsError):
        a.default_account_id()


@pytest.mark.parametrize(
    "text",
    [
        '[[account]]\nid = "ci"\npermissions = [["messaging"]]\n',
        '[[account]]\nid = "ci"\nmax_severity = ["high"]\n',
    ],
)
def test_wrong_types_are_accounts_errors(text: str) -> None:
    with pytest.raises(a.AccountsError):
        a.parse(text, "default")


def test_webhook_parse() -> None:
    accounts = a.parse(
        '[[account]]\nid = "bots"\n'
        '[[account.webhook]]\nhandle = "runner"\n'
        'url = "https://hooks.example.com/run/1"\nkey = "s3cret"\n'
        "grace_seconds = 5\n"
        '[[account.webhook]]\nhandle = "local"\nurl = "http://127.0.0.1:9/hook"\n',
        "default",
    )
    account = accounts["bots"]
    runner = account.webhook("runner")
    assert runner is not None
    assert runner.url == "https://hooks.example.com/run/1"
    assert runner.key == "s3cret" and "s3cret" not in repr(runner)
    assert runner.grace_seconds == 5.0
    assert runner.cooldown_seconds == a.DEFAULT_WAKE_COOLDOWN_SECONDS
    local = account.webhook("local")
    assert local is not None and local.key == ""
    assert account.webhook("other") is None


@pytest.mark.parametrize(
    "webhook",
    [
        'handle = "runner"\nurl = "http://hooks.example.com/run"\n',
        'handle = "runner"\nurl = "ftp://hooks.example.com/run"\n',
        'handle = "runner"\nurl = "not a url"\n',
        'handle = "Runner"\nurl = "https://hooks.example.com/run"\n',
        'handle = "runner"\nurl = "https://hooks.example.com/run"\nkey = 1\n',
        'handle = "runner"\nurl = "https://hooks.example.com/run"\nkey = "kéy"\n',
        'handle = "runner"\nurl = "https://hooks.example.com/run"\nkey = "a b"\n',
        'handle = "runner"\nurl = "https://hooks.example.com/run"\n'
        "cooldown_seconds = -1\n",
        'handle = "runner"\nurl = "https://hooks.example.com/run"\nretries = 3\n',
        # A client names the harness, so it must not choose the host.
        'handle = "runner"\nurl = "https://{harness}.example.com/run"\n',
        'handle = "runner"\nurl = "https://hooks.example.com:{harness}/run"\n',
    ],
)
def test_invalid_webhooks(webhook: str) -> None:
    with pytest.raises(a.AccountsError):
        a.parse(f'[[account]]\nid = "bots"\n[[account.webhook]]\n{webhook}', "default")


def test_one_webhook_per_handle() -> None:
    block = '[[account.webhook]]\nhandle = "runner"\nurl = "https://h.example.com/"\n'
    with pytest.raises(a.AccountsError):
        a.parse('[[account]]\nid = "bots"\n' + block + block, "default")


def test_account_webhook_and_precedence() -> None:
    accounts = a.parse(
        '[[account]]\nid = "bots"\n'
        '[[account.webhook]]\nurl = "https://h.example.com/account"\n'
        '[[account.webhook]]\nhandle = "runner"\nurl = "https://h.example.com/runner"\n',
        "default",
    )
    account = accounts["bots"]
    runner = account.webhook("runner")
    assert runner is not None and runner.url == "https://h.example.com/runner"
    other = account.webhook("other")
    assert other is not None and other.url == "https://h.example.com/account"
    assert other.handle == ""
    # A session with no handle also matches the account's webhook.
    assert account.webhook("") is other


def test_one_account_webhook() -> None:
    block = '[[account.webhook]]\nurl = "https://h.example.com/"\n'
    with pytest.raises(a.AccountsError, match="no handle"):
        a.parse('[[account]]\nid = "bots"\n' + block + block, "default")


def test_empty_handle_is_not_the_account_webhook() -> None:
    with pytest.raises(a.AccountsError, match="handle"):
        a.parse(
            '[[account]]\nid = "bots"\n[[account.webhook]]\nhandle = ""\n'
            'url = "https://h.example.com/"\n',
            "default",
        )


def test_webhook_key_file(tmp_path: Path) -> None:
    key_file = tmp_path / "runner.key"
    accounts = a.parse(
        '[[account]]\nid = "bots"\n[[account.webhook]]\nhandle = "runner"\n'
        f'url = "https://h.example.com/"\nkey_file = "{key_file}"\n',
        "default",
    )
    webhook = accounts["bots"].webhook("runner")
    assert webhook is not None
    with pytest.raises(a.AccountsError) as missing:
        webhook.bearer_key()
    assert str(key_file) in str(missing.value)
    key_file.write_text("first-key\n")
    assert webhook.bearer_key() == "first-key"
    # Read for each wake: a new key takes effect without a reload.
    key_file.write_text("second-key")
    assert webhook.bearer_key() == "second-key"
    key_file.write_text("has a space")
    with pytest.raises(a.AccountsError) as invalid:
        webhook.bearer_key()
    assert "space" not in str(invalid.value).replace("no spaces", "")


@pytest.mark.parametrize(
    "webhook",
    [
        'key_file = "relative/path"\n',
        'key = "k"\nkey_file = "/etc/subspace/k"\n',
        "key_file = 1\n",
    ],
)
def test_invalid_webhook_key_files(webhook: str) -> None:
    with pytest.raises(a.AccountsError):
        a.parse(
            '[[account]]\nid = "bots"\n[[account.webhook]]\nhandle = "runner"\n'
            f'url = "https://h.example.com/"\n{webhook}',
            "default",
        )

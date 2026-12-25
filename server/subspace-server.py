#!/usr/bin/env -S uv run -qs
# vim: filetype=python
"""
subspace server

A persistent, single-instance WebSocket server that owns notification state for
Claude sessions. Clients (the per-session stdio MCP relay, or the remote-agent
gateway) authenticate with a credential, which selects an account, attach to a
session in that account, and exchange notifications. See
../docs/specs/2026-10-10-identity.md.

It provides two capabilities:
  - scheduled wakes (../lib/scheduler.py, ../lib/cron.py): a prompt that a
    session asks to get later, once or on a cron schedule. A due wake wakes an
    offline session through its webhook. See
    ../docs/specs/2026-12-15-scheduled-wakes.md.
  - GitHub PR monitoring (../lib/pr_monitor.py): polls subscribed PRs for checks,
    reviews, comments and mergeability, and pushes rich notifications. Polling
    cadence backs off but is capped during business hours (../lib/pr_schedule.py).
    Updates are cached (content-addressed event ids) and each subscriber tracks
    the ids it has acked; new subscribers join polling without replay. Polling
    continues while a subscriber is connected or can be woken. A merged PR
    auto-unsubscribes everyone and stops polling.

Run manually or via systemd --user (see ./README.md). The relay never spawns it.

Config (env):  SUBSPACE_WS_HOST (default 127.0.0.1)
               SUBSPACE_WS_PORT (default 8137)
               SUBSPACE_DATA_DIR (default $XDG_DATA_HOME/subspace)
               SUBSPACE_TOKEN (default: auto-created <DATA_DIR>/token)
               SUBSPACE_DEFAULT_ACCOUNT (default "default")
               SUBSPACE_ACCOUNTS_FILE (default <DATA_DIR>/accounts.toml)
               SUBSPACE_PR_WARM_TTL_SECONDS (default 1800)
               SUBSPACE_PR_CHECK_SUMMARY_THRESHOLD (default 5; 0 disables)
               SUBSPACE_HANDLE_IDLE_SECONDS (default 900)
               SUBSPACE_SESSION_TTL_DAYS (default 30)
               SUBSPACE_CHANNEL_TTL_SECONDS (default 86400)
               SUBSPACE_CHANNEL_HISTORY (default 20)
               GITHUB_TOKEN, GITHUB_API_URL (default https://api.github.com)
"""

# /// script
# requires-python = ">=3.12"
# dependencies = ["websockets", "httpx", "tzdata", "subspace-protocol"]
#
# [tool.uv.sources]
# subspace-protocol = { path = "../protocol", editable = true }
# ///

import asyncio
import itertools
import json
import logging
import math
import os
import random
import re
import signal
import sys
import time
import uuid
import weakref
from datetime import datetime, timezone
from pathlib import Path

import httpx
import subspace_protocol as proto
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))

import accounts  # noqa: E402
import cron  # noqa: E402
import forgejo_client  # noqa: E402
import github_client  # noqa: E402
import messaging  # noqa: E402
import message_topic  # noqa: E402
import migrate_identity  # noqa: E402
import pr_errors  # noqa: E402
import pr_monitor  # noqa: E402
import pr_schedule  # noqa: E402
import scheduler  # noqa: E402
import sessions  # noqa: E402
import settings  # noqa: E402
import storage  # noqa: E402
import wake  # noqa: E402

# consecutive-no-update level that forces ~max (8h) backoff after an auth failure.
AUTH_BACKOFF_LEVEL = 14
# How long an unsubscribed (subscriber-less, non-terminal) tracker is kept warm
# before the reaper deletes it, so a quick re-subscribe reuses its cached state.
WARM_TTL_DEFAULT_SECONDS = 1800.0
# How long a handle stays with a session that has no connection before another
# session in the account can register it without takeover.
HANDLE_IDLE_DEFAULT_SECONDS = 900.0
# How long a session with no connection is kept before the reaper removes it.
SESSION_TTL_DEFAULT_DAYS = 30.0
# The largest message body that post and dm accept, in UTF-8 bytes.
MAX_BODY_BYTES = 16 * 1024
# The longest channel topic, in characters.
MAX_TOPIC_CHARS = 200
# The longest reopen reason on a dm, in characters.
MAX_REOPEN_CHARS = 200
# The longest prompt of a scheduled wake, in characters.
MAX_WAKE_PROMPT_CHARS = 4000
# The farthest a wake's time can be ahead of now.
MAX_WAKE_AHEAD_YEARS = 100
MAX_WAKE_AHEAD_SECONDS = MAX_WAKE_AHEAD_YEARS * 366 * 86400.0
# How often to check the accounts file for changes and credentials for expiry.
ACCOUNTS_CHECK_SECONDS = 5.0
# A connect starts an accounts check only if the last check ended at least this
# long ago, so that a stream of connects cannot read the hash files in a loop.
CONNECT_CHECK_MIN_SECONDS = 1.0
# How long a memberless+silent message topic (channel or DM) is kept before the
# reaper deletes it, and how many recent messages a join reply renders as scrollback.
CHANNEL_TTL_DEFAULT_SECONDS = 86400.0
CHANNEL_HISTORY_DEFAULT = 20
# How much of a reacted-to message's body to echo back when rendering a reaction,
# so `agent-b reacted "👍" to agent-a's "<snippet>"` stays a single readable line.
REACTION_SNIPPET_MAX = 40


def _warm_ttl_seconds() -> float:
    raw = os.environ.get("SUBSPACE_PR_WARM_TTL_SECONDS")
    if raw:
        try:
            return float(raw)
        except ValueError:
            pass
    return WARM_TTL_DEFAULT_SECONDS


def _handle_idle_seconds() -> float:
    raw = os.environ.get("SUBSPACE_HANDLE_IDLE_SECONDS")
    if raw:
        try:
            return float(raw)
        except ValueError:
            pass
    return HANDLE_IDLE_DEFAULT_SECONDS


def _wake_retry_delays() -> tuple[float, ...]:
    """Delays before each retry of a webhook wake (comma-separated seconds)."""
    raw = os.environ.get("SUBSPACE_WAKE_RETRY_SECONDS")
    if raw:
        try:
            return tuple(float(part) for part in raw.split(","))
        except ValueError:
            pass
    return wake.RETRY_DELAYS


def _session_ttl_seconds() -> float:
    raw = os.environ.get("SUBSPACE_SESSION_TTL_DAYS")
    if raw:
        try:
            return float(raw) * 86400.0
        except ValueError:
            pass
    return SESSION_TTL_DEFAULT_DAYS * 86400.0


def _accounts_check_seconds() -> float:
    raw = os.environ.get("SUBSPACE_ACCOUNTS_CHECK_SECONDS")
    if raw:
        try:
            return max(0.1, float(raw))
        except ValueError:
            pass
    return ACCOUNTS_CHECK_SECONDS


def _channel_ttl_seconds() -> float:
    raw = os.environ.get("SUBSPACE_CHANNEL_TTL_SECONDS")
    if raw:
        try:
            return float(raw)
        except ValueError:
            pass
    return CHANNEL_TTL_DEFAULT_SECONDS


def _channel_history_n() -> int:
    raw = os.environ.get("SUBSPACE_CHANNEL_HISTORY")
    if raw:
        try:
            return int(raw)
        except ValueError:
            pass
    return CHANNEL_HISTORY_DEFAULT


# Session key -> the connections attached to it, oldest first.
CONNECTIONS: dict[str, list["Connection"]] = {}
# Every open connection, attached or not, for the credential checks.
ALL_CONNECTIONS: set["Connection"] = set()
# "owner/repo#number" -> PRTracker
TRACKERS: dict[str, pr_monitor.PRTracker] = {}
# The rest of the state loads in main(), after the identity migration.
ACCOUNTS: accounts.AccountStore
SESSIONS: sessions.SessionRegistry
# Message topics: topic key ("chan:<name>" / "dm:<...>") -> MessageTopic,
# persisted under <data_dir>/msg/<safe_key>/.
TOPICS: dict[str, message_topic.MessageTopic] = {}
# Account id -> (tokens, last refill time) for the post rate limit.
POST_BUCKETS: dict[str, tuple[float, float]] = {}
# session key -> the task that sends that session's webhook wake-ups, and the
# event that makes the task check again.
WAKE_TASKS: dict[str, tuple[asyncio.Task, asyncio.Event]] = {}
# Scheduled wakes of all sessions. _load_state() reads them from disk.
WAKES = scheduler.WakeStore()
# Set to make the wake timer look at the soonest fire again. Set in main().
WAKE_TIMER: asyncio.Event | None = None
# session key -> (time of the last try, tries, time of the next try) for the
# scheduled wakes that no webhook POST accepted. A connect resets it.
WAKE_RETRIES: dict[str, tuple[float, int, float]] = {}
# How long to wait for a webhook to answer.
WAKE_TIMEOUT_SECONDS = 10.0
# How long whoami waits for the first delivery pass of a session.
WHOAMI_DELIVERY_SECONDS = 5.0
# When this process started. The webhook grace time counts from here at the
# earliest, so that clients can connect again after a restart.
STARTED_AT = time.time()


def _next_ordinal_path() -> Path:
    """Where the global message-handle counter is persisted: a single int file under
    the message root, so it survives topic reaps (which delete per-topic dirs)."""
    return message_topic._msg_root(settings.data_dir()) / ".next_ordinal"


def _load_next_ordinal() -> int:
    """Read the persisted next-ordinal counter, tolerantly (default 0 when absent)."""
    try:
        return int(_next_ordinal_path().read_text().strip())
    except (OSError, ValueError):
        return 0


def _init_next_ordinal() -> int:
    """Starting value for the global handle counter: strictly past both the persisted
    counter and the highest ordinal across loaded messages, so handles stay unique and
    strictly monotonic across restarts and topic reaps. Ordinals start at 1."""
    max_seen = max(
        (m.ordinal for topic in TOPICS.values() for m in topic.messages),
        default=0,
    )
    return max(_load_next_ordinal(), 1 + max_seen)


# Server-global, monotonic message-handle counter. The lib stays counter-agnostic;
# the server allocates an ordinal per post and passes it into MessageTopic.post, so
# every channel/DM/reaction message gets a stable, globally unique `#N` handle
# agents can pass back to react / message_status. Set in main().
_NEXT_ORDINAL: int = 0


def _alloc_ordinal() -> int:
    """Return the current global ordinal, then advance and persist it. Persisting the
    advanced value keeps handles strictly monotonic across restarts and reaps."""
    global _NEXT_ORDINAL
    value = _NEXT_ORDINAL
    _NEXT_ORDINAL += 1
    storage.atomic_write(_next_ordinal_path(), str(_NEXT_ORDINAL))
    return value


GH: github_client.GitHubClient | None = None
# The DEFAULT Forgejo/Gitea client, built in main() only when FORGEJO_API_URL is
# configured; None means this server does not serve default-instance Forgejo PR
# subscriptions.
FJ: forgejo_client.ForgejoClient | None = None
# NAMED Forgejo instances: alias (lowercase-kebab) -> ForgejoClient, built in main() from
# FORGEJO_<ALIAS>_API_URL / FORGEJO_<ALIAS>_TOKEN env pairs. Empty when only the default
# instance is configured (the v1 shape), so the default path stays byte-identical.
FJ_INSTANCES: dict[str, forgejo_client.ForgejoClient] = {}


def _forgejo_client(instance: str):
    """The Forgejo client for an alias, or None if that alias isn't configured here.
    instance "" (or None) is the DEFAULT instance (FJ)."""
    if not instance:
        return FJ if (FJ is not None and FJ.configured) else None
    return FJ_INSTANCES.get(instance)


def _forgejo_aliases() -> list[str]:
    """Configured named-instance aliases, sorted (names only — never URLs), for the
    'unknown Forgejo instance' error and diagnostics."""
    return sorted(FJ_INSTANCES)


def _pr_client(provider: str, instance: str = ""):
    """The PR client for a (provider, instance), or None if it isn't wired here. For
    github the instance is ignored (no multi-instance dimension in v1); for forgejo,
    instance "" is the default client and a named alias resolves to its registered
    client (or None when the alias isn't configured)."""
    if provider == "forgejo":
        return _forgejo_client(instance)
    return GH


def _pr_clients() -> dict:
    """The clients map for load_trackers, covering the default + every configured named
    instance. The DEFAULT instance keys on the bare provider string (byte-identical to
    the v1 {provider: client} shape); a NAMED forgejo instance keys on a
    ("forgejo", alias) tuple. Only configured (provider, instance)s are included, so a
    tracker whose instance is unconfigured is skipped rather than loaded with no client."""
    clients: dict = {"github": GH}
    if FJ is not None and FJ.configured:
        clients["forgejo"] = FJ
    for alias, client in FJ_INSTANCES.items():
        clients[("forgejo", alias)] = client
    return clients


# A named Forgejo instance is one env pair: FORGEJO_<ALIAS>_API_URL + FORGEJO_<ALIAS>_TOKEN.
# The alias is the env segment between the FORGEJO_ prefix and the _API_URL suffix,
# lowercased with '_' -> '-' to recover the ref/tool alias (e.g. FORGEJO_EXTERNAL_API_URL
# -> "external", FORGEJO_SELF_HOSTED_API_URL -> "self-hosted").
_FORGEJO_ALIAS_URL_RE = re.compile(r"^FORGEJO_(?P<alias>[A-Z0-9][A-Z0-9_]*)_API_URL\Z")
# The alias must round-trip to lowercase kebab-case (same rule as agent/channel names and
# the relay's ref parser), so infrastructure names stay clean and a full host can never be
# mistaken for an alias.
_FORGEJO_ALIAS_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\Z")


def _forgejo_token_env(instance: str) -> str:
    """The env var holding a Forgejo instance's token: FORGEJO_TOKEN for the default, and
    FORGEJO_<ALIAS>_TOKEN (alias uppercased, '-' -> '_') for a named instance. Used to
    name the exact var in the auth-error message so an operator knows which secret to fix."""
    if not instance:
        return "FORGEJO_TOKEN"
    return f"FORGEJO_{instance.upper().replace('-', '_')}_TOKEN"


def _build_forgejo_instances(env: dict[str, str], default_url: str) -> dict:
    """Parse FORGEJO_<ALIAS>_API_URL / FORGEJO_<ALIAS>_TOKEN env pairs into named
    ForgejoClients. ``default_url`` is the default instance's NORMALIZED base_url ("" when
    the default instance is unconfigured), used for the canonicalization check.

    Rules (per spec):
      - The alias env segment must recover a lowercase kebab-case alias; a segment that
        doesn't (e.g. a stray FORGEJO_API_URL — no alias segment — or an all-numeric one)
        is ignored, not turned into an instance.
      - CANONICALIZATION: an alias whose normalized URL equals the default instance's URL
        would grow a SECOND tracker for one PR. That is a configuration error — it is
        logged loudly and the alias is SKIPPED (never created).
      - An alias missing its URL is skipped; a token is optional (public repos), matching
        the default client's contract.
    """
    instances: dict = {}
    # Every accepted instance's normalized URL -> a label, for the collision message.
    # Seeded with the default so an alias == default is caught; grows as aliases are
    # accepted so an alias == an EARLIER alias is caught too (two aliases must not
    # double-poll one PR — same duplicate-tracker class canonicalization exists to prevent).
    seen_urls: dict[str, str] = (
        {default_url: "the default instance (FORGEJO_API_URL)"} if default_url else {}
    )
    for name, value in sorted(env.items()):
        m = _FORGEJO_ALIAS_URL_RE.match(name)
        if not m or not (value or "").strip():
            continue
        alias = m.group("alias").lower().replace("_", "-")
        if _FORGEJO_ALIAS_RE.match(alias) is None:
            print(
                f"subspace: ignoring {name} — alias {alias!r} is not valid "
                "lowercase kebab-case",
                file=sys.stderr,
            )
            continue
        token = env.get(_forgejo_token_env(alias))
        client = forgejo_client.ForgejoClient(base_url=value, token=token)
        if not client.configured:  # normalized to empty; nothing to poll
            continue
        # Canonicalization: an alias whose normalized URL is already served — by the
        # default instance OR an earlier-accepted alias — must NOT create a duplicate:
        # one PR would resolve to two trackers double-polling it. Refuse and tell the
        # operator which pair to drop.
        if client.base_url in seen_urls:
            print(
                f"subspace: CONFIG ERROR — Forgejo instance {alias!r} "
                f"({name}) resolves to the same URL as {seen_urls[client.base_url]}; "
                f"refusing to create a duplicate instance for one PR. Drop the {name} / "
                f"{_forgejo_token_env(alias)} pair.",
                file=sys.stderr,
            )
            continue
        seen_urls[client.base_url] = f"instance {alias!r} ({name})"
        instances[alias] = client
    return instances


# The master token. It always gives access to the default account. Set in main().
TOKEN = ""


def _live(key: str) -> bool:
    """True if at least one connection is attached to the session."""
    return bool(CONNECTIONS.get(key))


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


# --------------------------------------------------------------------------- #
# scheduled wakes (see docs/specs/2026-12-15-scheduled-wakes.md)
# --------------------------------------------------------------------------- #


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _local_iso(epoch: float, tz: str) -> str:
    """``epoch`` as an ISO 8601 time to the minute in zone ``tz``."""
    try:
        zone = cron.zone(tz)
    except ValueError:
        zone = timezone.utc
    return datetime.fromtimestamp(epoch, zone).isoformat(timespec="minutes")


def _duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 120:
        return f"{seconds} s"
    if seconds < 7200:
        return f"{seconds // 60} min"
    if seconds < 2 * 86400:
        return f"{seconds // 3600} h"
    return f"{seconds // 86400} days"


def _wake_schedule_text(entry: dict) -> str:
    tz = str(entry.get("tz") or scheduler.UTC)
    if scheduler.is_recurring(entry):
        return f'cron "{entry["schedule"]["cron"]}", {tz}'
    return f"one-shot, {tz}"


def _build_wake_notification(entry: dict, now: float) -> dict:
    """The NOTIFY frame for the wake's pending occurrence. The text says that
    the session set the wake, so that the agent reads the prompt as its own
    instruction and not as an event from outside."""
    pending = entry["pending"]
    tz = str(entry.get("tz") or scheduler.UTC)
    due = float(pending["due_at"])
    late = max(0, int(now - due))
    missed = int(pending.get("missed", 0))
    created = _local_iso(float(entry.get("created_at", due)), tz)[:10]
    lines = [
        f"Scheduled wake {entry['id']} that you set on {created} "
        f"({_wake_schedule_text(entry)}). Due {_local_iso(due, tz)}, "
        f"{_duration(late)} late."
    ]
    if missed:
        lines.append(
            f"{missed} earlier fire(s) were not acknowledged in time and are "
            "merged into this one."
        )
    next_at = entry.get("next_at")
    if next_at is not None:
        lines.append(f"Next: {_local_iso(float(next_at), tz)}.")
    elif scheduler.is_recurring(entry):
        lines.append("This was the last fire.")
    prompt = str(entry.get("prompt") or "")
    if not prompt:
        prompt = "(no prompt: a test wake from schedule_test_notification)"
    meta: dict[str, object] = {
        "severity": "high",
        "kind": "wake",
        "wake_id": entry["id"],
        "due_at": due,
        "late_by": late,
        "missed": missed,
    }
    if next_at is not None:
        meta["next_at"] = float(next_at)
    return {
        "type": proto.NOTIFY,
        "id": scheduler.notify_id(entry),
        "content": " ".join(lines) + "\n\n" + prompt,
        "meta": meta,
    }


def _wake_info(entry: dict) -> dict:
    """A wake as the wake_list reply gives it (proto.WakeInfo)."""
    info: dict[str, object] = {
        "id": entry["id"],
        "tz": str(entry.get("tz") or scheduler.UTC),
        "next_at": entry.get("next_at"),
        "until": entry.get("until"),
        "fires": int(entry.get("fires", 0)),
        "created_at": float(entry.get("created_at", 0.0)),
        "prompt": str(entry.get("prompt") or ""),
        "pending": entry.get("pending") is not None,
    }
    info.update(entry["schedule"])
    return info


def _schedule_wake_timer() -> None:
    """Make the wake timer look at the soonest fire again."""
    if WAKE_TIMER is not None:
        WAKE_TIMER.set()


async def _wake_timer_loop() -> None:
    """Fire the wakes that are due, then sleep until the soonest next fire.
    At start, this fires each wake that came due while the core was down,
    once."""
    assert WAKE_TIMER is not None
    while True:
        WAKE_TIMER.clear()
        try:
            for key in WAKES.fire_due(time.time()):
                _wake(key)
        except Exception as exc:  # noqa: BLE001 - the timer must keep running
            print(f"subspace: wake timer failed: {exc!r}", file=sys.stderr)
        due = WAKES.next_due()
        timeout = None if due is None else max(0.0, due - time.time())
        try:
            await asyncio.wait_for(WAKE_TIMER.wait(), timeout)
        except TimeoutError:
            pass


def _epoch(msg: dict, name: str, now: float) -> float:
    """The epoch time ``msg[name]``. Raises RequestError for a value that is
    not a finite number, or that is too far in the future. JSON parsing
    accepts NaN and Infinity, and the timer's heap must not get them."""
    value = msg[name]
    if (
        not isinstance(value, int | float)
        or isinstance(value, bool)
        or not math.isfinite(value)
    ):
        raise RequestError(f"{name} must be an epoch time")
    if value > now + MAX_WAKE_AHEAD_SECONDS:
        raise RequestError(f"{name} is more than {MAX_WAKE_AHEAD_YEARS} years ahead")
    return float(value)


def _parse_wake_request(msg: dict, account: accounts.Account, now: float) -> dict:
    """The schedule arguments of WakeStore.create from a wake_create frame.
    Raises RequestError."""
    prompt = msg.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip():
        raise RequestError("prompt must be a non-empty string")
    if len(prompt) > MAX_WAKE_PROMPT_CHARS:
        raise RequestError(f"prompt is longer than {MAX_WAKE_PROMPT_CHARS} characters")
    given = [n for n in ("at", "delay_seconds", "cron") if msg.get(n) is not None]
    if len(given) != 1:
        raise RequestError("give exactly one of at, delay_seconds and cron")
    tz = msg.get("tz") or scheduler.UTC
    try:
        zone = cron.zone(tz)
    except ValueError as exc:
        raise RequestError(
            f"{exc}; give an IANA zone name, such as America/Toronto"
        ) from None
    until: float | None = None
    if msg.get("until") is not None:
        if given[0] != "cron":
            raise RequestError("until is only for a cron")
        until = _epoch(msg, "until", now)
    if given[0] == "at":
        at = _epoch(msg, "at", now)
        if at <= now:
            raise RequestError(f"at {_local_iso(at, tz)} is in the past")
        return {"schedule": {"at": at}, "tz": tz, "until": None, "next_at": at}
    if given[0] == "delay_seconds":
        delay = msg["delay_seconds"]
        if not isinstance(delay, int) or isinstance(delay, bool) or delay < 1:
            raise RequestError("delay_seconds must be an integer >= 1")
        if delay > MAX_WAKE_AHEAD_SECONDS:
            raise RequestError(
                f"delay_seconds is more than {MAX_WAKE_AHEAD_YEARS} years"
            )
        at = now + delay
        return {"schedule": {"at": at}, "tz": tz, "until": None, "next_at": at}
    try:
        expr = cron.parse(msg["cron"])
    except cron.CronError as exc:
        raise RequestError(f"cron does not parse: {exc}") from None
    next_at = cron.next_fire(expr, zone, now)
    if next_at is None:
        raise RequestError(f'cron "{expr.expr}" never matches a date')
    if until is not None and next_at > until:
        raise RequestError(
            f"until {_local_iso(until, tz)} is before the first fire, "
            f"{_local_iso(next_at, tz)}"
        )
    floor = account.min_wake_period_seconds
    if floor > 0:
        # From the first fire, not from now: a cron such as "* * 29 2 *" can
        # have its first fire more than a year away.
        gap = cron.shortest_gap(expr, zone, next_at - 1.0, floor=floor)
        if gap is not None and gap < floor:
            raise RequestError(
                f'cron "{expr.expr}" fires {_duration(gap)} apart, and this '
                f"account allows at least {_duration(floor)} between fires"
            )
    return {
        "schedule": {"cron": expr.expr},
        "tz": tz,
        "until": until,
        "next_at": next_at,
    }


# --------------------------------------------------------------------------- #
# connection handling + delivery
# --------------------------------------------------------------------------- #


class Connection:
    def __init__(
        self,
        websocket: ServerConnection,
        account_id: str,
        credential_id: str,
        secret_sha256: str,
    ) -> None:
        self.ws: ServerConnection = websocket
        self.account_id: str = account_id
        self.credential_id: str = credential_id
        # The hash that the connection authenticated with, so that a new hash
        # for the same credential id closes the connection.
        self.secret_sha256: str = secret_sha256
        # The session key this connection is attached to, or None.
        self.session_key: str | None = None
        # The session id as the client sent it in register, for example
        # "@<handle>". Each notify carries it.
        self.session_id: str | None = None
        self.reply_harness: str | None = None
        self.inflight: set[str] = set()  # notification ids sent, awaiting ack
        self.topic_truncations: dict[str, tuple[str, int]] = {}  # id -> (topic, count)
        self.wake = asyncio.Event()  # set to nudge the dispatch loop to deliver now
        # Set when the dispatch loop finished a pass for the current session.
        self.delivered = asyncio.Event()
        self.dispatch_task: asyncio.Task | None = None

    @property
    def account(self) -> accounts.Account | None:
        return ACCOUNTS.get(self.account_id)


async def _safe_send(conn: Connection, payload: dict) -> bool:
    try:
        await conn.ws.send(json.dumps(payload))
        return True
    except ConnectionClosed:
        return False


async def _send_notify(conn: Connection, key: str, payload: dict) -> bool:
    """Send a NOTIFY frame for the session ``key``. While more than one
    connection is attached to the session, the meta carries the count, so that
    the client can warn that delivery is split."""
    # A frame for a session that the connection left gets the id of that
    # session, so that the client can drop it.
    if key == conn.session_key and conn.session_id:
        session_id = conn.session_id
    else:
        session_id = sessions.split_key(key)[1]
    payload = {**payload, "session_id": session_id}
    count = len(CONNECTIONS.get(key, ()))
    if count > 1:
        payload = {**payload, "meta": {**payload["meta"], "connections": count}}
    return await _safe_send(conn, payload)


class _SessionChanged(Exception):
    """The connection attached to another session during a delivery pass."""


def _check_attached(conn: Connection, key: str) -> None:
    """Raise _SessionChanged if the connection no longer has session ``key``.
    Call it after each send of a delivery pass, before the next change to
    ``conn.inflight``. The new session can need the same ids, so the old pass
    must not mark them."""
    if conn.session_key != key:
        raise _SessionChanged


def _wake(key: str | None) -> None:
    """Nudge the dispatch loops of a session's connections to deliver newly
    available notifications. Setting an asyncio.Event is sync and safe anywhere."""
    if not key:
        return
    conns = CONNECTIONS.get(key, ())
    for conn in conns:
        conn.wake.set()
    if not conns:
        _poke_webhook(key)


def _wake_subscribers(tracker: pr_monitor.PRTracker) -> None:
    """Wake every subscriber of a tracker after new events are appended."""
    for key in tracker.subscribers:
        _wake(key)


class RequestError(Exception):
    """A request fails; _handle_frame sends the message as an ERROR reply."""


def _ensure_session(key: str) -> None:
    """Make sure the session has a record, so that expiry finds its state.
    Raises RequestError if the session's account is at its sessions limit."""
    if SESSIONS.get(key) is not None:
        return
    account_id = sessions.split_key(key)[0]
    account = ACCOUNTS.get(account_id)
    limit = account.limits.sessions if account is not None else 0
    if limit is not None:
        used = sum(1 for r in SESSIONS.records() if r.account == account_id)
        if used >= limit:
            raise RequestError(
                f"limit reached: sessions is {limit} for this account; reuse a "
                "session id, or wait until old sessions expire"
            )
    SESSIONS.ensure(key, time.time())


def _session_key_for(conn: Connection, msg: dict) -> str | None:
    """The session a request acts for: the attached session, else the frame's
    ``session_id`` in the connection's account. None if there is neither."""
    if conn.session_key:
        return conn.session_key
    session_id = msg.get("session_id")
    if not isinstance(session_id, str) or not session_id:
        return None
    try:
        sessions.validate_session_id(session_id)
    except sessions.SessionError:
        return None
    key = sessions.session_key(conn.account_id, session_id)
    _ensure_session(key)
    return key


_NOTICE_SEQ = itertools.count(1)


async def _announce_connections(key: str) -> None:
    """Tell every connection of a session how many connections it has, after the
    count goes above one or back to one."""
    conns = list(CONNECTIONS.get(key, ()))
    count = len(conns)
    if count > 1:
        content = (
            f"⚠️ {count} connections are attached to this session. Delivery can be "
            "split or duplicated between them: a message that one connection acks "
            "does not reach the others. This is usually a mistake, for example two "
            "runs that use the same session id or name."
        )
    else:
        content = (
            "Only one connection is attached to this session now. Delivery is no "
            "longer split."
        )
    payload = {
        "type": proto.NOTIFY,
        "id": f"connections:{next(_NOTICE_SEQ)}",
        "content": content,
        "meta": {
            "kind": "multiple_connections",
            "connections": count,
            "level": "direct",
            "threshold": "direct",
        },
    }
    for conn in conns:
        await _send_notify(conn, key, payload)


async def _attach(conn: Connection, key: str, session_id: str) -> None:
    """Attach a connection to a session, and detach it from its previous one.
    ``session_id`` is the id as the client sent it."""
    if conn.session_key == key:
        conn.session_id = session_id
        return
    _ensure_session(key)
    await _detach(conn)
    now = time.time()
    conns = CONNECTIONS.setdefault(key, [])
    conns.append(conn)
    conn.session_key = key
    conn.session_id = session_id
    conn.inflight.clear()
    conn.topic_truncations.clear()
    conn.delivered.clear()
    WAKE_RETRIES.pop(key, None)
    SESSIONS.ensure(key, now).wake_refused = False
    SESSIONS.touch(key, now, persist=True)
    _resume_pr_polling(key)
    if conn.dispatch_task is None:
        conn.dispatch_task = asyncio.create_task(_dispatch_loop(conn))
    else:
        conn.wake.set()
    if len(conns) > 1:
        await _announce_connections(key)


async def _detach(conn: Connection) -> None:
    key = conn.session_key
    if key is None:
        return
    conn.session_key = None
    conn.session_id = None
    conns = CONNECTIONS.get(key, [])
    if conn in conns:
        conns.remove(conn)
    if not conns:
        CONNECTIONS.pop(key, None)
    # The handle idle rule, session expiry, and the webhook grace time count
    # from here.
    SESSIONS.touch(key, time.time(), persist=True)
    if len(conns) == 1:
        await _announce_connections(key)
    if not conns:
        _poke_webhook(key)


def _scope(key: str) -> accounts.Account | None:
    """The current account of a session, or None if the account is gone."""
    return ACCOUNTS.get(sessions.split_key(key)[0])


def _topic_in_scope(account: accounts.Account | None, topic) -> bool:
    """True if the account may receive messages from ``topic`` now. Delivery
    checks this, so that a narrower accounts file takes effect at once."""
    if account is None or "messaging" not in account.permissions:
        return False
    return topic.kind != "channel" or account.allows_channel(_channel_name(topic))


def _enforce_scopes() -> None:
    """Remove state that the accounts file no longer allows: channel and DM
    memberships, and PR subscriptions. Runs at startup and after each reload."""
    for topic in list(TOPICS.values()):
        for key in list(topic.members):
            if not _topic_in_scope(_scope(key), topic):
                topic.leave(key)
                message_topic.delete_subscriber(settings.data_dir(), topic, key)
                message_topic.save_state(settings.data_dir(), topic)
    for tracker in list(TRACKERS.values()):
        for key in list(tracker.subscribers):
            account = _scope(key)
            if account is None or "pr" not in account.permissions:
                _unsubscribe(tracker, key)


async def _dispatch_loop(conn: Connection) -> None:
    """Deliver undelivered notifications (scheduled wakes, PR events, messages)
    to the session that this connection is attached to.

    Event-driven: each pass delivers everything currently deliverable, then
    blocks on the wake event until new content arrives (_wake; the wake timer
    calls it when a scheduled wake fires). Idle with nothing pending costs zero
    CPU."""
    while True:
        key = conn.session_key
        account = _scope(key) if key else None
        try:
            if key and account is not None:
                for hint in _reply_hints(key):
                    if (
                        conn.reply_harness != hint["harness"]
                        or conn.session_id != hint["session_id"]
                    ):
                        continue
                    meta = {k: hint[k] for k in ("harness", "ticket", "mode")}
                    if not await _send_notify(
                        conn,
                        key,
                        {
                            "type": proto.NOTIFY,
                            "id": "reply:" + hint["ticket"],
                            "content": "",
                            "meta": {"kind": "request_reply", **meta},
                        },
                    ):
                        return
                    _check_attached(conn, key)
                due = WAKES.pending(key) if "schedule" in account.permissions else []
                for entry in due:
                    # An ack on another connection of the session can clear
                    # the occurrence while this loop waits on a send.
                    if (
                        entry.get("pending") is None
                        or WAKES.get(key, entry["id"]) is not entry
                    ):
                        continue
                    nid = scheduler.notify_id(entry)
                    if nid in conn.inflight:
                        continue
                    payload = _build_wake_notification(entry, time.time())
                    if not await _send_notify(conn, key, payload):
                        return
                    _check_attached(conn, key)
                    conn.inflight.add(nid)
                for tracker in list(TRACKERS.values()):
                    if (
                        key not in tracker.subscribers
                        or "pr" not in account.permissions
                    ):
                        continue
                    # If events were dropped from the cache while this subscriber was
                    # away, surface a one-time "history truncated" notice ahead of the
                    # surviving events, so they know to check the PR for what was lost.
                    missed = tracker.missed.get(key, 0)
                    trunc_id = f"trunc:{tracker.storage_key}"
                    if missed > 0 and trunc_id not in conn.inflight:
                        content = (
                            f"⚠️ {tracker.key}: {missed} earlier update(s) were dropped "
                            "from the cache before they reached you (the PR was very "
                            "active while this session was away). Check the PR directly "
                            "for anything important."
                        )
                        meta = {
                            "severity": "high",
                            "kind": "pr_truncated",
                            "pr": tracker.key,
                        }
                        if not await _send_notify(
                            conn,
                            key,
                            {
                                "type": proto.NOTIFY,
                                "id": trunc_id,
                                "content": content,
                                "meta": meta,
                            },
                        ):
                            return
                        _check_attached(conn, key)
                        conn.inflight.add(trunc_id)
                    acked = tracker.acked.get(key, set())
                    for event in tracker.events:
                        event_id = event["id"]
                        if event_id in acked:
                            continue
                        nid = f"pr:{tracker.storage_key}:{event_id}"
                        if nid in conn.inflight:
                            continue
                        payload = {
                            "type": proto.NOTIFY,
                            "id": nid,
                            "content": event["content"],
                            "meta": event["meta"],
                        }
                        if not await _send_notify(conn, key, payload):
                            return
                        _check_attached(conn, key)
                        conn.inflight.add(nid)
                if not await _deliver_messages(conn, key):
                    return
        except _SessionChanged:
            continue
        conn.delivered.set()
        await conn.wake.wait()
        conn.wake.clear()


async def _handle_wake_create(websocket, conn: Connection, msg: dict) -> None:
    key = _session_key_for(conn, msg)
    if key is None:
        raise RequestError("no session id")
    account = conn.account
    assert account is not None  # _handle_frame checked it
    if (err := _limit_error(conn, key, "wakes")) is not None:
        raise RequestError(err)
    now = time.time()
    args = _parse_wake_request(msg, account, now)
    entry = WAKES.create(key, prompt=msg["prompt"], now=now, **args)
    _schedule_wake_timer()
    await _send(
        websocket,
        proto.WAKE_CREATED,
        msg,
        id=entry["id"],
        next_at=entry["next_at"],
        tz=entry["tz"],
        wakeable=_webhook_for(key) is not None,
    )


async def _handle_wake_list(websocket, conn: Connection, msg: dict) -> None:
    key = _session_key_for(conn, msg)
    wakes = [_wake_info(e) for e in WAKES.wakes(key)] if key else []
    await _send(websocket, proto.WAKE_LIST_RESULT, msg, wakes=wakes)


async def _handle_wake_delete(websocket, conn: Connection, msg: dict) -> None:
    key = _session_key_for(conn, msg)
    if key is None:
        raise RequestError("no session id")
    wake_id = msg.get("id")
    if not isinstance(wake_id, str) or not scheduler.WAKE_ID_RE.match(wake_id):
        raise RequestError("id must be a wake id from wake_list")
    deleted = WAKES.delete(key, wake_id)
    await _send(websocket, proto.WAKE_DELETED, msg, id=wake_id, deleted=deleted)


async def _handle_schedule(websocket, conn: Connection, msg: dict) -> None:
    """The deprecated schedule frame of old relays: a one-shot wake with an
    empty prompt."""
    key = _session_key_for(conn, msg)
    if key is None:
        await _send(websocket, proto.ERROR, msg, error="no session id")
        return
    if (err := _limit_error(conn, key, "wakes")) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    try:
        delay = max(0, int(msg.get("delay_seconds", 300)))
    except (TypeError, ValueError):
        delay = 300
    now = time.time()
    entry = WAKES.create(
        key,
        prompt="",
        schedule={"at": now + delay},
        tz=scheduler.UTC,
        until=None,
        next_at=now + delay,
        now=now,
    )
    _schedule_wake_timer()
    await _send(websocket, proto.SCHEDULED, msg, id=entry["id"], due_at=now + delay)


def _legacy_list_items(key: str | None) -> list[dict]:
    """The deprecated list frame's items: one for each wake."""
    items = []
    for entry in WAKES.wakes(key) if key else []:
        pending = entry.get("pending")
        due = pending["due_at"] if pending is not None else entry.get("next_at")
        items.append({"id": entry["id"], "due_at": due, "kind": "scheduled"})
    return items


# Frame type -> the account permission that it needs. Other frames need none.
_FRAME_PERMISSIONS: dict[str, str] = {
    proto.SCHEDULE: "schedule",
    proto.LIST: "schedule",
    proto.WAKE_CREATE: "schedule",
    proto.WAKE_LIST: "schedule",
    proto.WAKE_DELETE: "schedule",
    proto.SUBSCRIBE_PR: "pr",
    proto.UNSUBSCRIBE_PR: "pr",
    proto.REFRESH_PR: "pr",
    proto.LIST_PR_SUBSCRIPTIONS: "pr",
    proto.SUBSCRIBE_FORGEJO_PR: "pr",
    proto.UNSUBSCRIBE_FORGEJO_PR: "pr",
    proto.REFRESH_FORGEJO_PR: "pr",
    proto.LIST_FORGEJO_PR_SUBSCRIPTIONS: "pr",
    proto.LIST_AGENTS: "messaging",
    proto.SET_AVAILABILITY: "messaging",
    proto.JOIN_CHANNEL: "messaging",
    proto.LEAVE_CHANNEL: "messaging",
    proto.POST: "messaging",
    proto.DM: "messaging",
    proto.SET_THRESHOLD: "messaging",
    proto.SET_CHANNEL_TOPIC: "messaging",
    proto.LIST_CHANNELS: "messaging",
    proto.LIST_SUBSCRIPTIONS: "messaging",
    proto.REACT: "messaging",
    proto.MESSAGE_STATUS: "messaging",
}


async def _handle(websocket) -> None:
    # Authenticate once, at connect. The account and the credential stay with the
    # connection. _credential_check_loop closes it if the credential goes away.
    provided = websocket.request.headers.get(proto.AUTH_HEADER) or ""
    # Reject a token of no valid form before the check, so that such a client
    # cannot make the server read the hash files.
    if not ACCOUNTS.well_formed(provided):
        await websocket.close(code=proto.UNAUTHORIZED_CLOSE_CODE, reason="unauthorized")
        return
    # The check reads the hash files in worker threads, so a slow file delays
    # only the clients that connect now.
    if ACCOUNTS.check_due(CONNECT_CHECK_MIN_SECONDS) and await ACCOUNTS.check():
        _accounts_changed()
        await _close_invalid_connections()
    auth = ACCOUNTS.authenticate(provided, time.time())
    if auth is None:
        await websocket.close(code=proto.UNAUTHORIZED_CLOSE_CODE, reason="unauthorized")
        return
    conn = Connection(websocket, *auth)
    ALL_CONNECTIONS.add(conn)
    try:
        async for raw in websocket:
            try:
                msg = json.loads(raw)
            except (json.JSONDecodeError, ValueError):
                continue
            if not isinstance(msg, dict):
                continue
            if conn.session_key:
                SESSIONS.touch(conn.session_key, time.time(), persist=False)
            await _handle_frame(conn, msg)
    except ConnectionClosed:
        pass
    finally:
        ALL_CONNECTIONS.discard(conn)
        if conn.dispatch_task is not None:
            conn.dispatch_task.cancel()
        await _detach(conn)


async def _handle_frame(conn: Connection, msg: dict) -> None:
    websocket = conn.ws
    kind = msg.get("type")
    account = conn.account
    if account is None:  # removed from the accounts file since connect
        await websocket.close(
            code=proto.UNAUTHORIZED_CLOSE_CODE, reason="account removed"
        )
        return
    permission = _FRAME_PERMISSIONS.get(kind) if isinstance(kind, str) else None
    if permission is not None and permission not in account.permissions:
        await _send(websocket, proto.ERROR, msg, error=f"forbidden: {permission}")
        return
    try:
        await _dispatch_frame(conn, msg, kind)
    except RequestError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))


async def _dispatch_frame(conn: Connection, msg: dict, kind: object) -> None:
    websocket = conn.ws
    if kind == proto.REGISTER:
        await _handle_register(conn, msg)

    elif kind == proto.WHOAMI:
        await _handle_whoami(conn, msg)

    elif kind == proto.SCHEDULE:
        await _handle_schedule(websocket, conn, msg)

    elif kind == proto.ACK:
        _handle_ack(conn, msg)

    elif kind == proto.LIST:
        key = _session_key_for(conn, msg)
        await _send(websocket, proto.LIST_RESULT, msg, items=_legacy_list_items(key))

    elif kind == proto.WAKE_CREATE:
        await _handle_wake_create(websocket, conn, msg)

    elif kind == proto.WAKE_LIST:
        await _handle_wake_list(websocket, conn, msg)

    elif kind == proto.WAKE_DELETE:
        await _handle_wake_delete(websocket, conn, msg)

    elif kind == proto.SUBSCRIBE_PR:
        await _handle_subscribe(websocket, conn, msg)

    elif kind == proto.UNSUBSCRIBE_PR:
        _handle_unsubscribe(conn, msg)
        await _send(websocket, proto.UNSUBSCRIBED, msg, pr=_msg_key(msg))

    elif kind == proto.LIST_PR_SUBSCRIPTIONS:
        await _handle_list_pr_subscriptions(websocket, conn, msg)

    elif kind == proto.SUBSCRIBE_FORGEJO_PR:
        await _handle_subscribe(websocket, conn, msg, provider="forgejo")

    elif kind == proto.UNSUBSCRIBE_FORGEJO_PR:
        _handle_unsubscribe(conn, msg, provider="forgejo")
        _uinst = _msg_instance(msg)  # named-only echo; default stays v1-shaped
        await _send(
            websocket,
            proto.UNSUBSCRIBED,
            msg,
            pr=_msg_key(msg),
            **({"instance": _uinst} if _uinst else {}),
        )

    elif kind == proto.LIST_FORGEJO_PR_SUBSCRIPTIONS:
        await _handle_list_pr_subscriptions(websocket, conn, msg, provider="forgejo")

    elif kind == proto.REFRESH_PR:
        await _handle_refresh(websocket, conn, msg)

    elif kind == proto.REFRESH_FORGEJO_PR:
        await _handle_refresh(websocket, conn, msg, provider="forgejo")

    elif kind == proto.REGISTER_AGENT:
        await _handle_register_agent(websocket, conn, msg)

    elif kind == proto.UNREGISTER_AGENT:
        await _handle_unregister_agent(websocket, conn, msg)

    elif kind == proto.LIST_AGENTS:
        await _handle_list_agents(websocket, conn, msg)

    elif kind == proto.SET_AVAILABILITY:
        await _handle_set_availability(websocket, conn, msg)

    elif kind == proto.JOIN_CHANNEL:
        await _handle_join_channel(websocket, conn, msg)

    elif kind == proto.LEAVE_CHANNEL:
        await _handle_leave_channel(websocket, conn, msg)

    elif kind == proto.POST:
        await _handle_post(websocket, conn, msg)

    elif kind == proto.DM:
        await _handle_dm(websocket, conn, msg)

    elif kind == proto.SET_THRESHOLD:
        await _handle_set_threshold(websocket, conn, msg)

    elif kind == proto.SET_CHANNEL_TOPIC:
        await _handle_set_channel_topic(websocket, conn, msg)

    elif kind == proto.LIST_CHANNELS:
        await _handle_list_channels(websocket, conn, msg)

    elif kind == proto.LIST_SUBSCRIPTIONS:
        await _handle_list_subscriptions(websocket, conn, msg)

    elif kind == proto.REACT:
        await _handle_react(websocket, conn, msg)

    elif kind == proto.MESSAGE_STATUS:
        await _handle_message_status(websocket, conn, msg)

    elif kind == proto.MOVE_SESSION:
        await _handle_move_session(websocket, conn, msg)

    else:
        # No silent drops: an unknown type means a newer client is speaking a verb
        # this server predates. Reply ERROR so the skew fails loudly on the client
        # (which otherwise blocks on a reply that never comes) instead of hanging.
        await _send(
            websocket,
            proto.ERROR,
            msg,
            error=f"unknown message type: {kind}",
        )


async def _handle_register(conn: Connection, msg: dict) -> None:
    """Attach the connection to a session. A session id ``@<handle>`` attaches to
    the session with that id if it exists. If not, it attaches to the session
    that holds the handle in this account, or else to a new session with that
    id, which then takes the handle. A valid ``harness`` in the frame replaces
    the session's harness, for the wake. A missing or invalid one keeps it: a
    gateway client of the session sends none."""
    session_id = msg.get("session_id") or None
    if session_id is None:
        await _detach(conn)
        return
    try:
        if not isinstance(session_id, str):
            raise sessions.InvalidSessionId(f"invalid session id {session_id!r}")
        sessions.validate_session_id(session_id)
        handle = ""
        if session_id.startswith(sessions.HANDLE_SESSION_PREFIX):
            handle = session_id[len(sessions.HANDLE_SESSION_PREFIX) :]
            sessions.validate_name(handle)
    except sessions.SessionError as exc:
        await _send(conn.ws, proto.ERROR, msg, error=str(exc))
        return
    raw_harness = msg.get("harness")
    harness = (
        sessions.normalize_harness(raw_harness)
        if sessions.is_valid_harness(raw_harness)
        else None
    )
    conn.reply_harness = (
        harness if not handle and msg.get("request_replies") is True else None
    )
    key = sessions.session_key(conn.account_id, session_id)
    if handle and SESSIONS.get(key) is None:
        holder = SESSIONS.by_handle(conn.account_id, handle)
        if holder is not None:
            await _attach(conn, holder.key, session_id)
            if harness is not None:
                SESSIONS.set_harness(holder.key, harness)
            return
    existed = SESSIONS.get(key) is not None
    await _attach(conn, key, session_id)
    if harness is not None:
        SESSIONS.set_harness(key, harness)
    record = SESSIONS.get(key)
    if record is not None and harness is not None and not handle:
        capable = conn.reply_harness is not None
        if record.request_replies != capable:
            record.request_replies = capable
            SESSIONS.persist(record)
        conn.wake.set()
    if record is not None and record.moved_to:
        # For example the relay of an agents-view host that reconnects after the
        # move: tell it again, so that it stops using the old id.
        await _send_moved_notice(conn, key, SESSIONS.follow_moves(key))
    # Only a new session takes the handle. An existing one keeps whatever handle
    # it has now, so a reconnect does not undo a rename or an unregister.
    if handle and not existed and SESSIONS.by_handle(conn.account_id, handle) is None:
        SESSIONS.register_handle(
            key,
            handle,
            now=time.time(),
            is_live=_live,
            idle=_handle_idle_seconds(),
        )
        _wake(key)


_MOVE_SEQ = itertools.count(1)


async def _send_moved_notice(conn: Connection, old: str, new: str) -> None:
    """Tell a connection of session ``old`` that the session moved to ``new``,
    and detach it."""
    payload = {
        "type": proto.NOTIFY,
        "id": f"moved:{next(_MOVE_SEQ)}",
        "content": (
            "This session moved to "
            f"{sessions.session_ref(sessions.split_key(new)[1])}, and its "
            "messages go there now."
        ),
        "meta": {
            "kind": "session_moved",
            "session": sessions.split_key(new)[1],
            "level": "direct",
            "threshold": "direct",
        },
    }
    await _send_notify(conn, old, payload)
    if conn.session_key == old:
        await _detach(conn)


def _move_limit_error(conn: Connection, old: str, new: str) -> str | None:
    """An error string if session ``new`` with the state of ``old`` would be
    above a per-session limit of the account, else None. Without this check,
    moves could put the state of many sessions into one."""
    account = conn.account
    if account is None:
        return "account removed"
    both = {old, new}
    used = {
        "channels": sum(
            1
            for t in TOPICS.values()
            if t.kind == "channel" and not both.isdisjoint(t.members)
        ),
        "pr_subscriptions": sum(
            1 for t in TRACKERS.values() if not both.isdisjoint(t.subscribers)
        ),
        "wakes": WAKES.count(old) + WAKES.count(new),
    }
    for limit, count in used.items():
        value: int | None = getattr(account.limits, limit)
        if value is not None and count > value:
            return (
                f"limit reached: {limit} is {value} for this account, and the "
                f"moved session would have {count}"
            )
    return None


async def _handle_move_session(websocket, conn: Connection, msg: dict) -> None:
    """Move the state of the session ``from_session_id`` to the session of the
    request, after the agent program moved its conversation to a new session
    id. See MoveSession in the protocol."""
    new = _session_key_for(conn, msg)
    if not new:
        await _send(websocket, proto.ERROR, msg, error="no session id")
        return
    from_id = msg.get("from_session_id")
    try:
        if not isinstance(from_id, str):
            raise sessions.InvalidSessionId(f"invalid session id {from_id!r}")
        sessions.validate_session_id(from_id)
    except sessions.SessionError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    old = sessions.session_key(conn.account_id, from_id)
    if old == new:
        await _send(
            websocket, proto.ERROR, msg, error="a session cannot move to itself"
        )
        return
    counts: dict[str, object] = {
        "topics": 0,
        "pr_subscriptions": 0,
        "callbacks": 0,
        "wakes": 0,
        "handle": "",
    }
    source = SESSIONS.get(old)
    if source is not None and source.moved_to:
        if source.moved_to != new:
            await _send(
                websocket,
                proto.ERROR,
                msg,
                error=(
                    f"session {from_id!r} already moved to another session, "
                    f"{sessions.session_ref(sessions.split_key(source.moved_to)[1])}"
                ),
            )
            return
        await _send(websocket, proto.SESSION_MOVED, msg, **counts)
        return
    if (err := _move_limit_error(conn, old, new)) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    if source is None:
        # The old session never connected, so it has no state. The record
        # keeps the link for a message that names the old id.
        _ensure_session(old)
    SESSIONS.ensure(new, time.time())
    data_dir = settings.data_dir()
    topics = 0
    for topic in TOPICS.values():
        if old not in topic.members:
            continue
        topic.rekey_member(old, new)
        message_topic.delete_subscriber(data_dir, topic, old)
        if new in topic.members:
            message_topic.save_subscriber(data_dir, topic, new)
        message_topic.save_state(data_dir, topic)
        topics += 1
    trackers = 0
    for tracker in TRACKERS.values():
        if pr_monitor.rekey_subscriber(tracker, old, new):
            trackers += 1
            tracker.wake.set()
    wakes = WAKES.move_session(old, new)
    WAKE_RETRIES.pop(old, None)
    handle = SESSIONS.move(old, new, time.time())
    counts.update(
        topics=topics,
        pr_subscriptions=trackers,
        callbacks=wakes,
        wakes=wakes,
        handle=handle,
    )
    print(
        f"subspace: moved session {old} to {new}: {topics} topics, {trackers} PR "
        f"subscriptions, {wakes} wakes, handle {handle or '-'}",
        file=sys.stderr,
    )
    for other in list(CONNECTIONS.get(old, ())):
        await _send_moved_notice(other, old, new)
    _wake(new)
    await _send(websocket, proto.SESSION_MOVED, msg, **counts)


async def _handle_whoami(conn: Connection, msg: dict) -> None:
    account = conn.account
    assert account is not None  # _handle_frame checked it
    key = conn.session_key
    if key:
        # Reply after the pending items, on the same WebSocket. A client that
        # connects for each request (the gateway) sends whoami after register,
        # and then knows that a pull sees everything that was pending.
        try:
            await asyncio.wait_for(conn.delivered.wait(), WHOAMI_DELIVERY_SECONDS)
        except TimeoutError:
            pass
    record = SESSIONS.get(key) if key else None
    limits = {
        name: getattr(account.limits, name)
        for name in accounts.Limits.__dataclass_fields__
    }
    # The old name of the wakes limit, for clients of protocol 1.9 and older.
    limits["callbacks"] = account.limits.wakes
    await _send(
        conn.ws,
        proto.WHOAMI_RESULT,
        msg,
        account=account.id,
        label=account.label,
        default_account=ACCOUNTS.default_id,
        permissions=sorted(account.permissions),
        channels=list(account.channels) if account.channels is not None else None,
        max_severity=account.max_severity,
        limits=limits,
        session_id=sessions.split_key(key)[1] if key else None,
        handle=record.handle if record is not None else "",
        connections=len(CONNECTIONS.get(key, ())) if key else 0,
        session_accounts=sorted(account.session_accounts),
    )


def _handle_ack(conn: Connection, msg: dict) -> None:
    nid = msg.get("id")
    key = conn.session_key
    if not isinstance(nid, str) or not nid or key is None:
        return
    if nid.startswith("reply:"):
        return  # Only Hyperspace can settle a reply.
    # Any ack means this session's client just surfaced a delivery into a runnable
    # context — stamp last_acked for the context-wedge liveness signal (a connected
    # session that stops acking while messages pend is the wedge fingerprint).
    SESSIONS.mark_acked(key, time.time())
    if nid.startswith("trunc:msg:"):
        delivered = conn.topic_truncations.pop(nid, None)
        if delivered is None:
            return  # unsolicited or duplicate ACK (including an older notice)
        topic_key, count = delivered
        topic = TOPICS.get(topic_key)
        if topic is not None and key in topic.members:
            topic.missed[key] = max(0, topic.missed.get(key, 0) - count)
            message_topic.save_subscriber(settings.data_dir(), topic, key)
        conn.inflight.discard(nid)
        conn.wake.set()  # report any additional loss accumulated during delivery
    elif nid.startswith("trunc:"):
        # trunc:{storage_key}. Acking the notice clears the missed counter until
        # the next truncation.
        tracker = TRACKERS.get(nid[len("trunc:") :])
        if tracker is not None and key in tracker.subscribers:
            tracker.missed[key] = 0
            pr_monitor.save_subscriber(tracker, key)
        conn.inflight.discard(nid)
    elif nid.startswith("pr:"):
        storage_key, _, event_id = nid[3:].rpartition(":")
        tracker = TRACKERS.get(storage_key)
        if tracker is not None and key in tracker.acked:
            tracker.acked[key].add(event_id)
            conn.inflight.discard(nid)
            pr_monitor.save_subscriber(tracker, key)
            _finalize_terminal(tracker, key)
    elif nid.startswith("msg:"):
        # nid is the message id "msg:<topic_key>:<seq>". The topic key itself carries
        # a ':' ("chan:"/"dm:") but the trailing seq never does, so rpartition(':')
        # peels the seq off and the remainder (after the "msg:" prefix) is the key.
        topic_key, _, _seq = nid[len("msg:") :].rpartition(":")
        topic = TOPICS.get(topic_key)
        if topic is not None and key in topic.members:
            topic.acked.setdefault(key, set()).add(nid)
            conn.inflight.discard(nid)
            message_topic.save_subscriber(settings.data_dir(), topic, key)
    elif nid.startswith("wake:"):
        WAKES.ack(key, nid)
        conn.inflight.discard(nid)


# --------------------------------------------------------------------------- #
# PR subscription handling
# --------------------------------------------------------------------------- #


def _msg_key(msg: dict) -> str:
    return pr_monitor.pr_key(msg.get("owner"), msg.get("repo"), msg.get("number"))


def _msg_instance(msg: dict) -> str:
    """The Forgejo instance alias carried on a PR message payload, "" for the default
    instance (absent, null, or empty). github never carries one."""
    return msg.get("instance") or ""


def _forgejo_config_error(provider: str, instance: str) -> str | None:
    """Validate that a forgejo (provider, instance) is served here, returning a clear
    error string when it isn't (else None). github is always served.

    - Default instance ("") unconfigured -> the v1 "set FORGEJO_API_URL / FORGEJO_TOKEN"
      message (byte-identical, so the default path is unchanged).
    - A named alias that isn't configured -> "unknown Forgejo instance '<alias>' —
      configured: <aliases>" (names only, never URLs, per spec). When no named instances
      exist at all, say so explicitly rather than list an empty set."""
    if provider != "forgejo":
        return None
    if not instance:
        if _forgejo_client("") is None:
            return (
                "Forgejo PR monitoring is not configured on this server "
                "(set FORGEJO_API_URL / FORGEJO_TOKEN)."
            )
        return None
    if _forgejo_client(instance) is not None:
        return None
    aliases = _forgejo_aliases()
    configured = ", ".join(aliases) if aliases else "(none configured)"
    return (
        f"unknown Forgejo instance {instance!r} — configured: {configured}. Name a "
        "configured instance's alias, or omit the prefix for the default instance."
    )


def _msg_storage_key(msg: dict, provider: str) -> str:
    return pr_monitor.storage_key(
        provider,
        msg.get("owner"),
        msg.get("repo"),
        msg.get("number"),
        _msg_instance(msg) if provider == "forgejo" else "",
    )


# Active holders/waiters retain their lock; unused keys need no permanent entry.
_SUBSCRIBE_LOCKS: weakref.WeakValueDictionary[str, asyncio.Lock] = (
    weakref.WeakValueDictionary()
)


async def _handle_subscribe(
    websocket, conn: Connection, msg: dict, provider: str = "github"
) -> None:
    # Serialize only competing creation of the same PR. An unrelated PR's fetch
    # must not block admission; the post-fetch quota check handles shared limits.
    skey = _msg_storage_key(msg, provider)
    lock = _SUBSCRIBE_LOCKS.setdefault(skey, asyncio.Lock())
    async with lock:
        await _subscribe_locked(websocket, conn, msg, provider)


async def _subscribe_locked(
    websocket, conn: Connection, msg: dict, provider: str
) -> None:
    key = _session_key_for(conn, msg)
    owner, repo, number = msg.get("owner"), msg.get("repo"), msg.get("number")
    if not key or not owner or not repo or number is None:
        await _send(
            websocket, proto.ERROR, msg, error="missing session id or PR reference"
        )
        return
    instance = _msg_instance(msg) if provider == "forgejo" else ""
    if err := _forgejo_config_error(provider, instance):
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    client = _pr_client(provider, instance)
    pr_ref = pr_monitor.pr_key(owner, repo, number)  # display ref for replies/errors
    # TRACKERS/dir key — alias-tagged for a named forgejo instance, unprefixed default.
    skey = pr_monitor.storage_key(provider, owner, repo, number, instance)
    tracker = TRACKERS.get(skey)
    if tracker is None or key not in tracker.subscribers:
        if (err := _limit_error(conn, key, "pr_subscriptions")) is not None:
            await _send(websocket, proto.ERROR, msg, error=err)
            return

    if tracker is None:
        tracker = pr_monitor.PRTracker(
            owner,
            repo,
            int(number),
            client,
            provider=provider,
            base_url=client.base_url if provider == "forgejo" else None,
            instance=instance,
        )
        try:
            summary = await tracker.initial_poll()
        except Exception as exc:  # noqa: BLE001 - report any fetch failure to the agent
            await _send(
                websocket, proto.ERROR, msg, error=f"could not fetch {pr_ref}: {exc}"
            )
            return
        # Another PR can consume quota while this fetch is in flight. There must
        # be no await between this check and installation/membership admission.
        if (err := _limit_error(conn, key, "pr_subscriptions")) is not None:
            await _send(websocket, proto.ERROR, msg, error=err)
            return
        TRACKERS[skey] = tracker
        tracker.next_poll_at = time.time() + _poll_delay(
            tracker
        )  # baseline done; schedule first real poll
        pr_monitor.save_state(tracker)
        tracker.task = asyncio.create_task(_tracker_loop(tracker))
    else:
        summary = pr_monitor.summarize(tracker.snapshot)

    if tracker.terminal:
        # Echo `instance` ONLY for a named instance — the skew belt only needs it there,
        # and omitting it keeps the default (and github) reply byte-identical to v1.
        inst = {"instance": instance} if instance else {}
        await _send(
            websocket,
            proto.SUBSCRIBED,
            msg,
            pr=pr_ref,
            summary=summary,
            merged=tracker.merged,
            closed=True,
            **inst,
        )
        return

    tracker.subscribers.add(key)
    tracker.idle_since = None  # reactivated; clear any warm marker
    pr_monitor.save_state(
        tracker
    )  # persist so a restart in the gap can't re-idle/reap it
    tracker.wake_through.pop(key, None)
    tracker.acked[key] = set(tracker.event_ids)  # join without replaying old events
    tracker.missed[key] = 0  # caught up by definition; no truncation to report
    pr_monitor.save_subscriber(tracker, key)
    tracker.wake.set()  # resume polling for this PR
    _wake(key)  # deliver any catch-up / future events immediately
    inst = {"instance": instance} if instance else {}  # named-only echo (see above)
    await _send(
        websocket,
        proto.SUBSCRIBED,
        msg,
        pr=pr_ref,
        summary=summary,
        merged=tracker.merged,
        closed=False,
        **inst,
    )


def _handle_unsubscribe(conn: Connection, msg: dict, provider: str = "github") -> None:
    key = _session_key_for(conn, msg)
    tracker = TRACKERS.get(_msg_storage_key(msg, provider))
    if tracker is not None and key is not None:
        _unsubscribe(tracker, key)


def _unsubscribe(tracker: pr_monitor.PRTracker, key: str) -> None:
    if key in tracker.subscribers:
        skey = tracker.storage_key
        tracker.subscribers.discard(key)
        tracker.wake_through.pop(key, None)
        tracker.acked.pop(key, None)
        tracker.missed.pop(key, None)
        pr_monitor.delete_subscriber(tracker, key)
        if not tracker.subscribers:
            # Keep a non-terminal tracker warm (polling auto-suspends with no
            # subscribers) so a quick re-subscribe reuses its cached snapshot; the
            # reaper deletes it after the TTL. A terminal tracker, or warm retention
            # disabled, is removed immediately as before.
            if _warm_ttl_seconds() > 0 and not tracker.terminal:
                tracker.idle_since = time.time()
                pr_monitor.save_state(tracker)
            else:
                _remove_tracker(skey)


async def _handle_list_pr_subscriptions(
    websocket, conn: Connection, msg: dict, provider: str = "github"
) -> None:
    key = _session_key_for(conn, msg)
    items = [
        {
            "pr": t.key,  # human-facing ref (owner/repo#number), not the storage key
            "merged": t.merged,
            "pending": len(t.unacked_for(key)),
            # Named-instance alias so the relay can render "<alias>:owner/repo#n";
            # omitted for the default instance (and github) so those items stay v1-shaped.
            **(
                {"instance": t.instance}
                if (t.provider == "forgejo" and t.instance)
                else {}
            ),
        }
        for t in TRACKERS.values()
        if key in t.subscribers and t.provider == provider
    ]
    await _send(websocket, proto.SUBSCRIPTIONS_RESULT, msg, items=items)


async def _handle_refresh(
    websocket, conn: Connection, msg: dict, provider: str = "github"
) -> None:
    """Poll a tracked PR now instead of at its scheduled time. Any session may ask,
    not only a subscriber: the use case is one agent telling another's PR watcher
    that something just happened. Events still reach subscribers the normal way."""
    skey = _msg_storage_key(msg, provider)
    tracker = TRACKERS.get(skey)
    key = _msg_key(msg)
    if tracker is None:
        await _send(websocket, proto.ERROR, msg, error=f"{key} is not tracked")
        return
    instance = _msg_instance(msg) if provider == "forgejo" else ""
    inst = {"instance": instance} if instance else {}  # named-only echo, as elsewhere
    reply: dict[str, object] = {
        "pr": key,
        "subscribers": len(tracker.subscribers),
        **inst,
    }
    reason: str | None = None
    if tracker.terminal:
        reason = "merged" if tracker.merged else "closed or gone"
    elif not any(_poll_for(k) for k in tracker.subscribers):
        reason = "no connected subscribers"
    else:
        throttle_until = (
            tracker.client.should_throttle() if tracker.client is not None else None
        )
        if throttle_until is not None:
            reason = f"rate limited until {_iso(throttle_until)}"
    if reason is not None:
        await _send(
            websocket, proto.PR_REFRESHED, msg, polled=False, reason=reason, **reply
        )
        return
    tracker.refresh_pending = True
    tracker.next_poll_at = time.time()
    tracker.wake.set()
    await _send(websocket, proto.PR_REFRESHED, msg, polled=True, **reply)


# --------------------------------------------------------------------------- #
# handles: the agent directory
# --------------------------------------------------------------------------- #


def _agent_view(record: sessions.SessionRecord, reader_account: str) -> dict:
    """A session record as the wire AgentRecord, for a reader in ``reader_account``.
    The session id is visible only in the same account. Deprecated fields get stub
    values."""
    return {
        "name": sessions.display_handle(record, reader_account),
        "session_id": record.session_id if record.account == reader_account else "",
        "description": record.description,
        "capabilities": record.capabilities,
        "working_dir": "",
        "default_threshold": record.default_threshold,
        "registered_at": record.registered_at,
        "last_seen": record.last_seen,
        "reclaim_key_hash": "",
        "generation": 1,
        "last_acked": record.last_acked,
        "account": record.account,
    }


async def _handle_register_agent(websocket, conn: Connection, msg: dict) -> None:
    key = _session_key_for(conn, msg)
    if not key:
        await _send(websocket, proto.ERROR, msg, error="no session id")
        return
    name = msg.get("name")
    if not name or not isinstance(name, str):
        await _send(websocket, proto.ERROR, msg, error="missing agent name")
        return
    try:
        record, displaced = SESSIONS.register_handle(
            key,
            name,
            now=time.time(),
            is_live=_live,
            idle=_handle_idle_seconds(),
            takeover=bool(msg.get("takeover")),
            description=msg.get("description") or "",
            capabilities=msg.get("capabilities") or "",
            default_threshold=msg.get("default_threshold"),
        )
    except sessions.SessionError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    if displaced is not None:
        await _send_handle_lost(displaced, name, conn.account_id)
    await _send(
        websocket, proto.AGENT_OK, msg, agent=_agent_view(record, conn.account_id)
    )


async def _send_handle_lost(key: str, handle: str, account_id: str) -> None:
    """Tell a session whose handle another session took. Only connected sessions
    get the notice."""
    payload = {
        "type": proto.NOTIFY,
        "id": f"handle_lost:{next(_NOTICE_SEQ)}",
        "content": (
            f"⟳ Another session took over your name '{handle}'. You no longer hold "
            "it: you cannot send messages until you register a name, and DMs to "
            f"'{handle}' now reach the other session. Your channel memberships and "
            "your unread messages stay with this session."
        ),
        "meta": {
            "kind": "handle_lost",
            "handle": handle,
            "level": "direct",
            "threshold": "direct",
        },
    }
    for conn in CONNECTIONS.get(key, ()):
        await _send_notify(conn, key, payload)


async def _handle_unregister_agent(websocket, conn: Connection, msg: dict) -> None:
    """Release the session's handle and leave every channel and DM."""
    key = _session_key_for(conn, msg)
    if not key:
        await _send(websocket, proto.ERROR, msg, error="no session id")
        return
    before = SESSIONS.release_handle(key)
    if before is not None:
        _leave_all_topics(key)
    await _send(
        websocket,
        proto.AGENT_OK,
        msg,
        agent=_agent_view(before, conn.account_id) if before is not None else None,
    )


def _leave_all_topics(key: str) -> None:
    for topic in list(TOPICS.values()):
        if key in topic.members:
            topic.leave(key)
            message_topic.delete_subscriber(settings.data_dir(), topic, key)
            message_topic.save_state(settings.data_dir(), topic)


async def _handle_set_availability(websocket, conn: Connection, msg: dict) -> None:
    key = _session_key_for(conn, msg)
    if not key:
        await _send(websocket, proto.ERROR, msg, error="no session id")
        return
    try:
        record = SESSIONS.set_threshold(key, msg.get("default_threshold") or "")
    except sessions.SessionError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    await _send(
        websocket, proto.AGENT_OK, msg, agent=_agent_view(record, conn.account_id)
    )


async def _handle_list_agents(websocket, conn: Connection, msg: dict) -> None:
    agents = [
        {
            **_agent_view(record, conn.account_id),
            "connected": _live(record.key),
            "wakeable": _webhook_for(record.key) is not None,
        }
        for record in SESSIONS.records()
        if record.handle
    ]
    await _send(websocket, proto.AGENT_LIST, msg, agents=agents)


# --------------------------------------------------------------------------- #
# webhook wake-up (see "Webhook wake-up" in docs/specs/2026-10-10-remote-agent-mcp.md)
# --------------------------------------------------------------------------- #


def _mentions(message: message_topic.Message, key: str) -> bool:
    """True if the message mentions session ``key``. A mention keeps the key
    that it had when the message was posted, so a mention of a session that
    moved to ``key`` counts too."""
    return any(m == key or SESSIONS.follow_moves(m) == key for m in message.mentions)


def _webhook_for(key: str) -> tuple[accounts.Account, accounts.Webhook] | None:
    """The account and webhook of the session: the entry for its handle, else
    the account's webhook. None if there is neither."""
    record = SESSIONS.get(key)
    account = _scope(key)
    if record is None or account is None:
        return None
    webhook = account.webhook(record.handle)
    return (account, webhook) if webhook is not None else None


def _wake_items(key: str, after: int) -> list[tuple[int, dict]]:
    """Unacked messages for the session at or above its threshold, with an
    ordinal above ``after``: (ordinal, description) pairs, oldest first.

    A session with no handle gets only DM messages. A session that lost its
    handle keeps its channels and unread messages; without this rule, each old
    run would wake for each @here. It keeps its DM threads too, but a new
    message reaches an old thread only when a sender addresses the session by
    its id."""
    record = SESSIONS.get(key)
    if record is None:
        return []
    reader_account = sessions.split_key(key)[0]
    scope = _scope(key)
    found: list[tuple[int, dict]] = []
    for topic in TOPICS.values():
        if key not in topic.members or not _topic_in_scope(scope, topic):
            continue
        if not record.handle and topic.kind != "dm":
            continue
        acked = topic.acked.get(key, set())
        threshold = messaging.effective_threshold(
            topic.thresholds.get(key), record.default_threshold
        )
        for message in topic.messages:
            if (
                message.intent == "reaction"
                or message.ordinal <= after
                or message.id in acked
            ):
                continue
            level = messaging.compute_level(
                severity=message.severity,
                addressed=topic.kind == "dm" or _mentions(message, key),
                intent=message.intent,
            )
            if not messaging.should_surface(level, threshold):
                continue
            found.append(
                (
                    message.ordinal,
                    {
                        "id": message.id,
                        "short_id": f"#{message.ordinal}",
                        "context": topic.key,
                        "from": _sender_display(message, reader_account),
                        "level": level,
                        "severity": message.severity,
                        "intent": message.intent,
                    },
                )
            )
    found.sort(key=lambda item: item[0])
    return found


def _pr_wake_items(key: str) -> dict[pr_monitor.PRTracker, list[str]]:
    """Snapshot the events this wake covers. PR subscriptions belong to the
    session, even without a handle, and have no message threshold."""
    account = _scope(key)
    if account is None or "pr" not in account.permissions:
        return {}
    return {
        tracker: ids
        for tracker in TRACKERS.values()
        if key in tracker.subscribers and (ids := tracker.wake_ids(key))
    }


def _scheduled_wake_items(key: str) -> list[dict]:
    """The session's scheduled wakes with an occurrence that no webhook POST
    accepted. None if the account lost the schedule permission."""
    account = _scope(key)
    if account is None or "schedule" not in account.permissions:
        return []
    return [e for e in WAKES.pending(key) if not e["pending"].get("woken")]


# The durable queue is the Hyperspace event log. Only cache routing
# hints here. Poll again after failure, a lost notify, restart or ACK loss.
REPLY_HINTS: dict[str, tuple[accounts.Webhook, list[dict]]] = {}


def _reply_hints(key: str) -> list[dict]:
    source = REPLY_HINTS.get(key)
    if not source:
        return []
    record = SESSIONS.get(key)
    target = _webhook_for(key)
    if (
        not record
        or record.moved_to
        or not record.request_replies
        or not target
        or target[1] is not source[0]
    ):
        return []
    return [h for h in source[1] if h["harness"] == record.harness]


def _immediate_reply(key: str) -> dict | None:
    return next((h for h in _reply_hints(key) if h["mode"] == "immediate"), None)


async def _poll_replies(account: accounts.Account, hook: accounts.Webhook) -> None:
    url = hook.url.removesuffix("/wake/{harness}") + "/reply-notifications"
    found: dict[str, list[dict]] = {}
    after = 0
    async with httpx.AsyncClient(timeout=WAKE_TIMEOUT_SECONDS) as client:
        while True:
            if ACCOUNTS.get(account.id) is not account:
                return
            response = await client.get(
                url,
                headers={"Authorization": "Bearer " + hook.bearer_key()},
                params={"after": after},
            )
            response.raise_for_status()
            page = response.json()
            for hint in page["replies"]:
                if (
                    not isinstance(hint, dict)
                    or hint.get("mode") not in ("immediate", "queued")
                    or not isinstance(hint.get("ticket"), str)
                    or not re.fullmatch("[a-f0-9]{32}", hint["ticket"])
                    or not isinstance(hint.get("session_id"), str)
                    or not re.fullmatch(
                        r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", hint["session_id"]
                    )
                    or not isinstance(hint.get("harness"), str)
                    or not re.fullmatch("[a-z0-9][a-z0-9-]{0,31}", hint["harness"])
                ):
                    continue
                key = sessions.session_key(account.id, hint["session_id"])
                found.setdefault(key, []).append(
                    {
                        field: hint[field]
                        for field in ("harness", "session_id", "ticket", "mode")
                    }
                )
            if "next" not in page:
                break
            if not isinstance(page["next"], int) or page["next"] <= after:
                raise ValueError("invalid cursor")
            after = page["next"]
    if ACCOUNTS.get(account.id) is not account:
        return
    for key in list(REPLY_HINTS):
        if sessions.split_key(key)[0] == account.id and key not in found:
            del REPLY_HINTS[key]
    for key, hints in found.items():
        REPLY_HINTS[key] = hook, hints
        if _reply_hints(key):
            _wake(key)


async def _reply_loop() -> None:
    while True:
        for account in list(ACCOUNTS.accounts.values()):
            hook = account.webhook("")
            if hook and hook.request_replies:
                try:
                    await _poll_replies(account, hook)
                except Exception as exc:
                    # Never log a credential, URL, response body or ticket.
                    print(
                        f"subspace: reply poll failed: {type(exc).__name__}",
                        file=sys.stderr,
                    )
        await asyncio.sleep(3)


def _poke_webhook(key: str) -> None:
    """Make the session's wake task check whether a wake is due. Start the task
    if the session has a webhook and no task runs."""
    running = WAKE_TASKS.get(key)
    if running is not None:
        running[1].set()
        return
    if _webhook_for(key) is None:
        return
    event = asyncio.Event()
    WAKE_TASKS[key] = (asyncio.create_task(_webhook_loop(key, event)), event)


async def _webhook_loop(key: str, event: asyncio.Event) -> None:
    """Send the session's wakes as the rules allow. Ends when no wake is due."""
    try:
        while True:
            event.clear()
            target = _webhook_for(key)
            record = SESSIONS.get(key)
            if target is None or record is None:
                return
            account, webhook = target
            items = _wake_items(key, record.wake_covered)
            prs = _pr_wake_items(key)
            scheduled = _scheduled_wake_items(key)
            if not scheduled:
                # The backoff is for the wakes that failed. A later wake
                # starts again from the first delay.
                WAKE_RETRIES.pop(key, None)
            # A request to reopen does not wait out the cooldown: the refusal
            # that it answers usually started one.
            reopening = _reopen_request(items) is not None
            retry = WAKE_RETRIES.get(key)
            dues = [
                due
                for due in (
                    wake.due_at(
                        live=_live(key),
                        has_new=bool(items or prs or _immediate_reply(key)),
                        last_seen=record.last_seen,
                        sent_at=record.wake_sent_at,
                        grace=webhook.grace_seconds,
                        cooldown=0.0 if reopening else webhook.cooldown_seconds,
                        started_at=STARTED_AT,
                    ),
                    wake.scheduled_due_at(
                        live=_live(key),
                        has_due=bool(scheduled),
                        last_seen=record.last_seen,
                        grace=webhook.grace_seconds,
                        retry_at=retry[2] if retry is not None else 0.0,
                        started_at=STARTED_AT,
                    ),
                )
                if due is not None
            ]
            if not dues:
                return
            delay = min(dues) - time.time()
            if delay > 0:
                try:
                    await asyncio.wait_for(event.wait(), delay)
                except TimeoutError:
                    pass
                continue
            if not (items or prs or scheduled):
                await _send_reply_wake(key, webhook)
                return
            await _send_wake(key, account, webhook, items, scheduled, prs)
    except Exception as exc:  # noqa: BLE001 - log; the next poke starts a new task
        # Only the type: the message of an HTTP client error can hold the key.
        print(
            f"subspace: wake task for {key} failed: {type(exc).__name__}",
            file=sys.stderr,
        )
    finally:
        if WAKE_TASKS.get(key, (None,))[0] is asyncio.current_task():
            del WAKE_TASKS[key]


async def _send_reply_wake(key: str, webhook: accounts.Webhook) -> None:
    """Keep the conditional wake separate. A reply can never reopen a
    session, even if a scheduled wake or DM also waits for it."""
    hint = _immediate_reply(key)
    if not hint:
        return
    started = time.time()
    for delay in (0.0, *_wake_retry_delays()):
        if delay:
            await asyncio.sleep(delay)
        record = SESSIONS.get(key)
        if (
            not record
            or _live(key)
            or record.last_seen > started
            or _immediate_reply(key) != hint
            or _webhook_for(key)[1] is not webhook
        ):
            return
        url = (
            webhook.url.removesuffix("/wake/{harness}")
            + f"/sessions/{record.harness}/{record.session_id}/requests/wake"
        )
        status, _ = await _post_webhook(
            url, webhook.bearer_key(), {"ticket": hint["ticket"]}
        )
        if not wake.retryable(status):
            break
    if SESSIONS.get(key) is record and record.last_seen <= started:
        record.wake_sent_at = started
        SESSIONS.persist(record)


async def _send_wake(
    key: str,
    account: accounts.Account,
    webhook: accounts.Webhook,
    items: list[tuple[int, dict]],
    scheduled: list[dict] | None = None,
    prs: dict[pr_monitor.PRTracker, list[str]] | None = None,
) -> None:
    """POST one wake for messages, PR events and scheduled wakes. Record
    what the last attempt covered. Stop retrying if the session connects:
    the relay takes the pending items and the next disconnect starts the
    rules again.

    A scheduled wake that no POST accepted is tried again later, with a
    longer delay each time (see wake.scheduled_retry_delay)."""
    scheduled = scheduled or []
    prs = prs or {}
    status = None
    started = time.time()
    accepted = False
    covered: list[tuple[str, float]] = []
    for delay in (0.0, *_wake_retry_delays()):
        if delay:
            await asyncio.sleep(delay)
        record = SESSIONS.get(key)
        if record is None or _live(key) or record.last_seen > started:
            return
        # Configuration and handle ownership may change during the retry sleep.
        target = _webhook_for(key)
        if target is None:
            return
        account, webhook = target
        session_id = sessions.split_key(key)[1]
        url = wake.webhook_url(webhook.url, record.harness)
        # The URL can hold a secret: log only its host.
        where = (
            f"{record.handle or '(no handle)'}@{account.id} (session {session_id}, "
            f"{httpx.URL(url).host})"
        )
        if delay:
            # Items can have been acked or added during the delay.
            items = _wake_items(key, record.wake_covered)
            prs = _pr_wake_items(key)
            scheduled = _scheduled_wake_items(key)
            if not items and not scheduled and not prs:
                return
        # The occurrences that this POST is for. A fire during the POST makes
        # a new one, which needs its own wake.
        covered = [(e["id"], float(e["pending"]["due_at"])) for e in scheduled]
        body = wake.body(
            account.id,
            session_id,
            record.handle,
            record.harness,
            [
                *(wake.scheduled_item(wake_id, due) for wake_id, due in covered),
                *(item for _, item in items),
                *(
                    {"kind": "pr", "id": f"pr:{tracker.storage_key}:{event_id}"}
                    for tracker, ids in prs.items()
                    for event_id in ids
                ),
            ],
        )
        if scheduled:
            # A session wakes for its own wake also when it is done.
            body["reopen"] = wake.scheduled_reopen(scheduled[0]["id"], session_id)
        elif (reopen := _reopen_request(items)) is not None:
            body["reopen"] = reopen
        try:
            bearer = webhook.bearer_key()
        except accounts.AccountsError as exc:
            print(f"subspace: wake of {where} failed: {exc}", file=sys.stderr)
            break
        status, content = await _post_webhook(url, bearer, body)
        note = wake.response_note(content)
        suffix = f" ({note})" if note else ""
        if (detail := wake.done_detail(status, content)) is not None:
            print(f"subspace: {where} is done{suffix}", file=sys.stderr)
            _bounce(key, items, detail)
            break
        if status is not None and 200 <= status < 300:
            print(
                f"subspace: woke {where} for {len(scheduled)} wake(s) and "
                f"{len(items)} message(s) and {sum(map(len, prs.values()))} "
                f"PR event(s){suffix}",
                file=sys.stderr,
            )
            accepted = True
            break
        print(
            f"subspace: wake of {where} failed: {status or 'no response'}{suffix}",
            file=sys.stderr,
        )
        if not wake.retryable(status):
            break
    record = SESSIONS.get(key)
    if record is not None:
        # The time before the first attempt: a connect during the POST then
        # counts as a connect after the wake.
        record.wake_sent_at = started
        if status == 409 and record.last_seen <= started:
            record.wake_refused = True
        elif accepted and record.wake_refused:
            record.wake_refused = False
            _resume_pr_polling(key)
        for tracker, ids in prs.items():
            # The relay may have acked the terminal event during the POST.
            if key in tracker.subscribers:
                tracker.wake_through[key] = ids[-1]
                pr_monitor.save_subscriber(tracker, key)
        if items:
            record.wake_covered = max(record.wake_covered, max(o for o, _ in items))
        SESSIONS.persist(record)
    if not scheduled:
        return
    if accepted:
        WAKES.mark_woken(key, covered)
        WAKE_RETRIES.pop(key, None)
    else:
        tries = WAKE_RETRIES.get(key, (0.0, 0, 0.0))[1] + 1
        retry_at = time.time() + wake.scheduled_retry_delay(
            tries, webhook.cooldown_seconds
        )
        WAKE_RETRIES[key] = (started, tries, retry_at)


async def _post_webhook(url: str, bearer: str, body: dict) -> tuple[int | None, bytes]:
    """Return the HTTP status (None on a network error or timeout), and the
    response body."""
    headers = {"User-Agent": "subspace"}
    if bearer:
        headers["Authorization"] = f"Bearer {bearer}"
    try:
        async with httpx.AsyncClient(timeout=WAKE_TIMEOUT_SECONDS) as client:
            response = await client.post(url, json=body, headers=headers)
    except httpx.HTTPError:
        return None, b""
    return response.status_code, response.content


def _reopen_request(items: list[tuple[int, dict]]) -> dict | None:
    """The wake's reopen request: from the newest message in ``items`` that asks
    to reopen the session, or None if no message asks."""
    for _, item in sorted(items, key=lambda pair: pair[0], reverse=True):
        message = _covered_message(item)
        if message is not None and message.reopen and "/" in message.sender:
            return {
                "reason": message.reopen,
                "by": sessions.split_key(message.sender)[1],
            }
    return None


def _covered_message(item: dict) -> message_topic.Message | None:
    """The message that a wake item (from _wake_items) describes, or None."""
    topic = TOPICS.get(str(item.get("context", "")))
    if topic is None:
        return None
    for message in topic.messages:
        if message.id == item.get("id"):
            return message
    return None


def _bounce(key: str, items: list[tuple[int, dict]], detail: str) -> None:
    """Tell the senders of the DMs in ``items`` that the session ``key`` is done:
    one system line in each DM thread. The messages stay unacked, so the session
    gets them if it is reopened. The session itself does not get the line, so
    the line cannot cause another wake."""
    record = SESSIONS.get(key)
    if record is None:
        return
    name = record.handle or sessions.session_ref(record.session_id)
    by_topic: dict[str, list[str]] = {}
    for _, item in items:
        message = _covered_message(item)
        topic = TOPICS.get(str(item.get("context", "")))
        if message is None or topic is None or topic.kind != "dm":
            continue
        by_topic.setdefault(topic.key, []).append(_msg_handle(message) or message.id)
    now = time.time()
    for topic_key, handles in by_topic.items():
        topic = TOPICS[topic_key]
        line = topic.post(
            "system",
            now=now,
            body=f"{', '.join(handles)} to {name} not delivered yet: {detail}",
            ordinal=_alloc_ordinal(),
        )
        topic.acked.setdefault(key, set()).add(line.id)
        message_topic.append_messages(settings.data_dir(), topic, [line])
        message_topic.save_state(settings.data_dir(), topic)
        message_topic.save_subscriber(settings.data_dir(), topic, key)
        _wake_topic_members(topic)


# --------------------------------------------------------------------------- #
# agent messaging: channels + DMs over the message-topic primitive
# --------------------------------------------------------------------------- #


async def _resolve_sender(
    websocket, conn: Connection, msg: dict
) -> tuple[str | None, sessions.SessionRecord | None]:
    """Resolve (session key, record) for a messaging request, or (None, None)
    after sending an ERROR. A session with no handle can send: other sessions see
    it as ``session:<id>``."""
    key = _session_key_for(conn, msg)
    if not key:
        await _send(websocket, proto.ERROR, msg, error="no session id")
        return None, None
    record = SESSIONS.get(key) or SESSIONS.ensure(key, time.time())
    return key, record


def _resolve_handle(ref: str, own_account: str) -> sessions.SessionRecord | None:
    """The session that holds ``handle`` or ``handle@account``, or None."""
    try:
        account, handle = sessions.parse_handle_ref(ref.removeprefix("@"), own_account)
    except sessions.SessionError:
        return None
    return SESSIONS.by_handle(account, handle)


def _resolve_recipient(conn: Connection, ref: str) -> sessions.SessionRecord | None:
    """The session that a DM recipient ``ref`` names: ``session:<id>`` in the
    caller's account, ``session:<id>@<account>`` in an account of the caller's
    grant, else a handle. A session id that the server has not seen gets a
    record, so that the message waits for the session. None if ``ref`` names no
    session. Raises RequestError if the session's account is at its sessions
    limit, or if the caller has no grant for the account."""
    account = conn.account
    granted = account.session_accounts if account is not None else frozenset()
    try:
        key = sessions.parse_dm_session_ref(
            ref, conn.account_id, granted, ACCOUNTS.accounts
        )
    except sessions.ForbiddenAccount as exc:
        raise RequestError(str(exc)) from exc
    except sessions.SessionError:
        return None
    if key is None:
        return _resolve_handle(ref, conn.account_id)
    key = SESSIONS.follow_moves(key)
    _ensure_session(key)
    return SESSIONS.get(key)


def _mention_key(conn: Connection, ref: str) -> str:
    """The session key for a mention, or ``ref`` unchanged if it names no
    session. A mention does not make a session record."""
    try:
        key = sessions.parse_session_ref(ref, conn.account_id)
    except sessions.SessionError:
        return ref
    if key is not None:
        return SESSIONS.follow_moves(key)
    target = _resolve_handle(ref, conn.account_id)
    return target.key if target is not None else ref


def _qualified(record: sessions.SessionRecord) -> str:
    name = record.handle or sessions.session_ref(record.session_id)
    return f"{name}@{record.account}"


def _unnamed_display(key: str, reader_account: str) -> str:
    """A session with no handle as a reader sees it, in a form that the reader
    can address: ``session:<id>`` in its own account, ``session:<id>@<account>``
    in an account of the reader's grant. Else ``(unnamed@<account>)``."""
    account, session_id = sessions.split_key(key)
    if account == reader_account:
        return sessions.session_ref(session_id)
    reader = ACCOUNTS.get(reader_account)
    if reader is not None and account in reader.session_accounts:
        return f"{sessions.session_ref(session_id)}@{account}"
    return f"(unnamed@{account})"


def _member_display(key: str, reader_account: str) -> str:
    """How a topic member appears to a reader: its handle, else as
    _unnamed_display."""
    record = SESSIONS.get(key)
    if record is not None and record.handle:
        return sessions.display_handle(record, reader_account)
    return _unnamed_display(key, reader_account)


def _sender_display(message: message_topic.Message, reader_account: str) -> str:
    """The sender as a reader sees it: the handle it held when it posted, bare in
    the reader's account, else qualified. A sender with no handle shows as
    _unnamed_display."""
    if "/" not in message.sender:  # "system"
        return message.sender
    account = sessions.split_key(message.sender)[0]
    if not message.sender_handle:
        return _unnamed_display(message.sender, reader_account)
    handle = message.sender_handle
    return handle if account == reader_account else f"{handle}@{account}"


def _sender_session(message: message_topic.Message, reader_account: str) -> str:
    """The sender's session id for a reader in the same account, else ""."""
    if "/" not in message.sender:
        return ""
    account, session_id = sessions.split_key(message.sender)
    return session_id if account == reader_account else ""


def _sender_account(message: message_topic.Message) -> str:
    return sessions.split_key(message.sender)[0] if "/" in message.sender else ""


def _mentions_display(message: message_topic.Message, reader_account: str) -> list[str]:
    """Mentions are session keys for handles that resolved at post time, and raw
    strings otherwise."""
    return [
        _member_display(m, reader_account) if "/" in m else m for m in message.mentions
    ]


def _message_view(message: message_topic.Message, reader_account: str) -> dict:
    view = message.to_dict()
    del view["sender_handle"]
    return {
        **view,
        "sender": _sender_display(message, reader_account),
        "mentions": _mentions_display(message, reader_account),
        "account": _sender_account(message),
    }


def _channel_name(topic: message_topic.MessageTopic) -> str:
    return topic.key[len("chan:") :] if topic.key.startswith("chan:") else topic.key


def _topic_prefix(topic: message_topic.MessageTopic) -> str:
    """The `[dm]` / `[#name]` lead-in shared by every rendered line in a topic."""
    return "[dm]" if topic.kind == "dm" else f"[#{_channel_name(topic)}]"


def _snippet(body: str) -> str:
    """A short, single-line excerpt of a message body for inline reaction rendering."""
    flat = " ".join(body.split())
    if len(flat) <= REACTION_SNIPPET_MAX:
        return flat
    return flat[: REACTION_SNIPPET_MAX - 1].rstrip() + "…"


def _msg_handle(message: message_topic.Message) -> str:
    """The bare `#N` handle for a message, or `""` when its ordinal is unset (legacy)."""
    return f"#{message.ordinal}" if message.ordinal else ""


def _handle_prefix(message: message_topic.Message) -> str:
    """The leading `#N ` a rendered line opens with, or `""` for an unset ordinal."""
    handle = _msg_handle(message)
    return f"{handle} " if handle else ""


def _render_reaction(
    topic: message_topic.MessageTopic,
    message: message_topic.Message,
    reader_account: str,
) -> str:
    """Render a reaction against the message it targets, e.g.
    `#150 [#room] agent-b reacted "👍" to #147 (agent-a's "<snippet>")`. The line leads
    with the reaction's own handle and references the target's handle; if the target has
    been compacted out of the log, fall back to a generic `… to an earlier message`."""
    prefix = _topic_prefix(topic)
    lead = _handle_prefix(message)
    sender = _sender_display(message, reader_account)
    target = next((m for m in topic.messages if m.id == message.target), None)
    if target is None:
        return f'{lead}{prefix} {sender} reacted "{message.body}" to an earlier message'
    target_handle = _msg_handle(target)
    ref = f"{target_handle} " if target_handle else ""
    return (
        f'{lead}{prefix} {sender} reacted "{message.body}" to '
        f"{ref}({_sender_display(target, reader_account)}'s "
        f'"{_snippet(target.body)}")'
    )


def _one_block(text: str) -> str:
    """Indent every line after the first, so that text from a message cannot
    make a line that looks like another message. splitlines() knows every line
    break (\v, \f, \x85, \u2028, and others), not only \n and \r."""
    return "\n    ".join(text.splitlines()) or text


def _render_message(
    topic: message_topic.MessageTopic,
    message: message_topic.Message,
    addressed: bool,
    reader_account: str,
) -> str:
    """The one-line rendering a recipient sees. Every line leads with the message's
    `#N` handle (omitted only for a legacy/unset ordinal). DMs read
    `#N [dm] sender: body`; channels read `#N [#name] sender: body`; an addressed (DM /
    mentioned / @here) message gets a trailing ` (→ you)` marker so the recipient can
    tell it was aimed at them. A sender in another account shows as
    `handle@account`. A reaction renders against its target instead (see
    `_render_reaction`)."""
    if message.intent == "reaction":
        return _render_reaction(topic, message, reader_account)
    marker = " (→ you)" if addressed else ""
    return (
        f"{_handle_prefix(message)}{_topic_prefix(topic)} "
        f"{_sender_display(message, reader_account)}: {_one_block(message.body)}{marker}"
    )


def _wake_topic_members(topic: message_topic.MessageTopic) -> None:
    """Nudge every member's dispatch loop after a new message is appended, so each
    delivers it on the next pass (mirrors _wake_subscribers for PR trackers)."""
    for key in topic.members:
        _wake(key)


async def _deliver_messages(conn: Connection, key: str) -> bool:
    """Ship every not-yet-acked message in every topic this session belongs to.

    Sender-side loudness only: each NOTIFY is stamped with the per-recipient `level`
    (compute_level) and `threshold` (the per-topic override or the session's default)
    so the client can make the surface-vs-hold decision. The server never gates — it
    ships eagerly, exactly as the PR path does. Returns False if the send failed (so
    the dispatch loop tears down), True otherwise. Raises _SessionChanged if the
    connection attaches to another session during a send."""
    record = SESSIONS.get(key)
    default_threshold = (
        record.default_threshold if record is not None else sessions.DEFAULT_THRESHOLD
    )
    reader_account = sessions.split_key(key)[0]
    scope = _scope(key)
    for topic in list(TOPICS.values()):
        if key not in topic.members or not _topic_in_scope(scope, topic):
            continue
        acked = topic.acked.get(key, set())
        threshold = messaging.effective_threshold(
            topic.thresholds.get(key), default_threshold
        )
        missed = topic.missed.get(key, 0)
        if missed > 0 and not any(
            topic_key == topic.key for topic_key, _ in conn.topic_truncations.values()
        ):
            # A fresh id prevents a delayed duplicate ACK from consuming a newer
            # notice. Register before sending, since sending can yield to an ACK.
            trunc_id = f"trunc:msg:{topic.key}:{uuid.uuid4().hex}"
            conn.topic_truncations[trunc_id] = (topic.key, missed)
            conn.inflight.add(trunc_id)
            if not await _send_notify(
                conn,
                key,
                {
                    "type": proto.NOTIFY,
                    "id": trunc_id,
                    "content": (
                        f"{topic.key}: {missed} earlier message(s) were dropped "
                        "from the cache before they reached you."
                    ),
                    "meta": {
                        "kind": "message_truncated",
                        "context": topic.key,
                        "severity": "high",
                        "level": "urgent",
                        "threshold": threshold,
                    },
                },
            ):
                conn.topic_truncations.pop(trunc_id, None)
                conn.inflight.discard(trunc_id)
                return False
            _check_attached(conn, key)
        is_dm = topic.kind == "dm"
        for message in topic.messages:
            if message.id in acked or message.id in conn.inflight:
                continue
            addressed = is_dm or _mentions(message, key)
            level = messaging.compute_level(
                severity=message.severity,
                addressed=addressed,
                intent=message.intent,
            )
            meta: dict[str, object] = {
                "kind": "message",
                "context": topic.key,
                "from": _sender_display(message, reader_account),
                "intent": message.intent,
                "severity": message.severity,
                "mentions": _mentions_display(message, reader_account),
                "level": level,
                "threshold": threshold,
            }
            if sender_account := _sender_account(message):
                meta["account"] = sender_account
            if sender_session := _sender_session(message, reader_account):
                meta["session"] = sender_session
            payload = {
                "type": proto.NOTIFY,
                "id": message.id,
                "content": _render_message(topic, message, addressed, reader_account),
                "meta": meta,
            }
            if not await _send_notify(conn, key, payload):
                return False
            _check_attached(conn, key)
            conn.inflight.add(message.id)
    return True


def _get_or_create_topic(key: str, kind: str) -> message_topic.MessageTopic:
    topic = TOPICS.get(key)
    if topic is None:
        topic = message_topic.MessageTopic(key, kind)
        TOPICS[key] = topic
    return topic


def _limit_error(conn: Connection, key: str, limit: str) -> str | None:
    """An error string if the session (or, for posts_per_minute, the account) is
    at the account's ``limit``, else None. For posts_per_minute, a None result
    also spends one post."""
    account = conn.account
    if account is None:
        return "account removed"
    value: int | None = getattr(account.limits, limit)
    if value is None:
        return None
    if limit == "posts_per_minute":  # for the whole account
        now = time.time()
        bucket = conn.account_id
        tokens, last = POST_BUCKETS.get(bucket, (float(value), now))
        tokens = min(float(value), tokens + (now - last) * value / 60.0)
        if tokens < 1.0:
            POST_BUCKETS[bucket] = (tokens, now)
            return f"rate limited: at most {value} posts, DMs, and reactions a minute"
        POST_BUCKETS[bucket] = (tokens - 1.0, now)
        return None
    if limit == "channels":
        used = sum(
            1 for t in TOPICS.values() if t.kind == "channel" and key in t.members
        )
    elif limit == "pr_subscriptions":
        used = sum(1 for t in TRACKERS.values() if key in t.subscribers)
    elif limit == "wakes":
        used = WAKES.count(key)
    else:
        raise ValueError(f"unknown limit {limit!r}")
    if used >= value:
        return f"limit reached: {limit} is {value} for this account"
    return None


def _channel_error(conn: Connection, channel: str) -> str | None:
    """An error string if the account cannot use ``channel``, else None."""
    account = conn.account
    if account is None or not account.allows_channel(channel):
        return f"forbidden: channel {channel!r}"
    return None


async def _handle_join_channel(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None:
        return
    try:
        channel_key = messaging.channel_key(msg.get("channel") or "")
        threshold = msg.get("threshold")
        if threshold is not None:
            messaging.validate_threshold(threshold)
        requested_topic = (
            _clean_topic(msg["topic"]) if msg.get("topic") is not None else ""
        )
    except messaging.MessagingError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    if (err := _channel_error(conn, msg["channel"])) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    topic = TOPICS.get(channel_key)
    if topic is None or key not in topic.members:
        if (err := _limit_error(conn, key, "channels")) is not None:
            await _send(websocket, proto.ERROR, msg, error=err)
            return
    created = channel_key not in TOPICS
    topic = _get_or_create_topic(channel_key, "channel")
    if requested_topic and (created or not topic.messages):
        topic.topic = requested_topic
    topic.join(key, now=time.time(), threshold=threshold)
    message_topic.save_state(settings.data_dir(), topic)
    message_topic.save_subscriber(settings.data_dir(), topic, key)
    await _send(
        websocket,
        proto.CHANNEL_JOINED,
        msg,
        channel=_channel_name(topic),
        members=sorted(_member_display(m, conn.account_id) for m in topic.members),
        topic=topic.topic,
        history=[
            _message_view(m, conn.account_id)
            for m in topic.history_tail(_channel_history_n())
        ],
    )


async def _handle_leave_channel(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None:
        return
    try:
        channel_key = messaging.channel_key(msg.get("channel") or "")
    except messaging.MessagingError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    topic = TOPICS.get(channel_key)
    if topic is not None and key in topic.members:
        topic.leave(key)
        message_topic.delete_subscriber(settings.data_dir(), topic, key)
        message_topic.save_state(settings.data_dir(), topic)
    await _send(websocket, proto.AGENT_OK, msg)


def _clean_topic(value: object) -> str:
    """A channel topic as one line of at most MAX_TOPIC_CHARS characters.
    Raises MessagingError."""
    if not isinstance(value, str):
        raise messaging.MessagingError("topic must be a string")
    topic = " ".join(value.split())
    if len(topic) > MAX_TOPIC_CHARS:
        raise messaging.MessagingError(
            f"topic too long: at most {MAX_TOPIC_CHARS} characters"
        )
    return topic


def _validate_message_fields(
    conn: Connection, msg: dict, default_intent: str
) -> tuple[str, str]:
    """Validate a post/dm and return (intent, severity), with the severity lowered
    to the account's maximum. Raises MessagingError."""
    intent = msg.get("intent") or default_intent
    severity = msg.get("severity") or "normal"
    messaging.validate_intent(intent)
    messaging.validate_severity(severity)
    body = msg.get("body") or ""
    if not isinstance(body, str):
        raise messaging.MessagingError("body must be a string")
    if len(body.encode("utf-8")) > MAX_BODY_BYTES:
        raise messaging.MessagingError(
            f"message body too long: at most {MAX_BODY_BYTES} bytes"
        )
    account = conn.account
    if account is not None:
        severity = account.cap_severity(severity)
    return intent, severity


def _persist_post(
    topic: message_topic.MessageTopic,
    sender_key: str,
    message: message_topic.Message,
) -> None:
    """Common persistence after authoring a message: the sender pre-acks its own post
    (no self-delivery), the log is appended, and state/subscriber are flushed."""
    topic.acked.setdefault(sender_key, set()).add(message.id)
    message_topic.append_messages(settings.data_dir(), topic, [message])
    message_topic.save_state(settings.data_dir(), topic)
    message_topic.save_subscriber(settings.data_dir(), topic, sender_key)


async def _handle_post(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None or record is None:
        return
    try:
        channel_key = messaging.channel_key(msg.get("channel") or "")
        intent, severity = _validate_message_fields(conn, msg, "fyi")
    except messaging.MessagingError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    if (err := _channel_error(conn, msg["channel"])) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    topic = TOPICS.get(channel_key)
    if topic is None or key not in topic.members:
        if (err := _limit_error(conn, key, "channels")) is not None:
            await _send(websocket, proto.ERROR, msg, error=err)
            return
    if (err := _limit_error(conn, key, "posts_per_minute")) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    mentions = [
        _mention_key(conn, ref)
        for ref in msg.get("mentions") or ()
        if isinstance(ref, str)
    ]
    now = time.time()
    topic = _get_or_create_topic(channel_key, "channel")
    if key not in topic.members:  # posting auto-joins the sender
        topic.join(key, now=now)
    message = topic.post(
        key,
        now=now,
        body=msg.get("body") or "",
        sender_handle=record.handle,
        intent=intent,
        severity=severity,
        mentions=tuple(mentions),
        ordinal=_alloc_ordinal(),
    )
    _persist_post(topic, key, message)
    _wake_topic_members(topic)
    await _send(
        websocket,
        proto.POSTED,
        msg,
        id=message.id,
        ordinal=message.ordinal,
        context=topic.key,
        members=len(topic.members),
    )


def _dm_topic(participants: list[sessions.SessionRecord]) -> message_topic.MessageTopic:
    """The DM thread for exactly these sessions. A new thread's key is made from
    the qualified handles, with a ``#N`` suffix if an older thread (for other
    sessions that held the same handles) already uses it."""
    keys = {r.key for r in participants}
    for topic in TOPICS.values():
        if topic.kind == "dm" and topic.members == keys:
            return topic
    base = messaging.dm_key([_qualified(r) for r in participants])
    topic_key, n = base, 1
    while topic_key in TOPICS:
        n += 1
        topic_key = f"{base}#{n}"
    return _get_or_create_topic(topic_key, "dm")


async def _handle_dm(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None or record is None:
        return
    to = msg.get("to")
    to = [to] if isinstance(to, str) else list(to or [])
    try:
        intent, severity = _validate_message_fields(conn, msg, "request")
    except messaging.MessagingError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    if not to:
        await _send(
            websocket, proto.ERROR, msg, error="dm needs at least one recipient"
        )
        return
    participants: dict[str, sessions.SessionRecord] = {key: record}
    recipients: list[str] = []
    for ref in to:
        target = _resolve_recipient(conn, ref) if isinstance(ref, str) else None
        if target is None:
            await _send(websocket, proto.ERROR, msg, error=f"unknown agent {ref!r}")
            return
        participants[target.key] = target
        recipients.append(_member_display(target.key, conn.account_id))
    reopen = msg.get("reopen") or ""
    if reopen and (err := _reopen_error(reopen, key, participants)) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    if (err := _limit_error(conn, key, "posts_per_minute")) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    now = time.time()
    topic = _dm_topic(list(participants.values()))
    for member in participants:  # a DM thread's members are its participant sessions
        if member not in topic.members:
            topic.join(member, now=now)
            message_topic.save_subscriber(settings.data_dir(), topic, member)
    message = topic.post(
        key,
        now=now,
        body=msg.get("body") or "",
        sender_handle=record.handle,
        intent=intent,
        severity=severity,
        ordinal=_alloc_ordinal(),
        reopen=reopen,
    )
    _persist_post(topic, key, message)
    _wake_topic_members(topic)
    await _send(
        websocket,
        proto.POSTED,
        msg,
        id=message.id,
        ordinal=message.ordinal,
        context=topic.key,
        members=len(topic.members),
        to=recipients,
    )


def _reopen_error(
    reopen: object, sender: str, participants: dict[str, sessions.SessionRecord]
) -> str | None:
    """Why a DM cannot ask to reopen its recipient, or None if it can. A reopen
    names exactly one recipient in the sender's account: the reopen acts for the
    sender, and other accounts do not see whether a session is done."""
    if not isinstance(reopen, str) or not reopen.strip() or "\n" in reopen:
        return "reopen must be one non-empty line"
    if len(reopen) > MAX_REOPEN_CHARS:
        return f"reopen is longer than {MAX_REOPEN_CHARS} characters"
    recipients = [k for k in participants if k != sender]
    if len(recipients) != 1:
        return "reopen needs exactly one recipient"
    if sessions.split_key(recipients[0])[0] != sessions.split_key(sender)[0]:
        return "reopen needs a recipient in your account"
    return None


async def _handle_set_threshold(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None:
        return
    threshold = msg.get("threshold")
    try:
        messaging.validate_threshold(threshold or "")
    except messaging.MessagingError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    context = msg.get("context") or ""
    topic = TOPICS.get(context)
    if topic is None or key not in topic.members:
        await _send(websocket, proto.ERROR, msg, error=f"not a member of {context!r}")
        return
    topic.thresholds[key] = threshold
    message_topic.save_subscriber(settings.data_dir(), topic, key)
    await _send(websocket, proto.AGENT_OK, msg)


async def _handle_set_channel_topic(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None:
        return
    try:
        channel_key = messaging.channel_key(msg.get("channel") or "")
        new_topic = _clean_topic(msg.get("topic") or "")
    except messaging.MessagingError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    if (err := _channel_error(conn, msg["channel"])) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    topic = TOPICS.get(channel_key)
    if topic is None or key not in topic.members:
        await _send(
            websocket,
            proto.ERROR,
            msg,
            error=f"not a member of #{msg.get('channel')}",
        )
        return
    if (err := _limit_error(conn, key, "posts_per_minute")) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    topic.topic = new_topic
    message_topic.save_state(settings.data_dir(), topic)
    await _send(websocket, proto.AGENT_OK, msg)


async def _handle_list_channels(websocket, conn: Connection, msg: dict) -> None:
    account = conn.account
    channels = [
        {
            "name": _channel_name(topic),
            "topic": topic.topic,
            "members": len(topic.members),
            "last_activity": topic.last_activity,
        }
        for topic in TOPICS.values()
        if topic.kind == "channel"
        and account is not None
        and account.allows_channel(_channel_name(topic))
    ]
    await _send(websocket, proto.CHANNEL_LIST, msg, channels=channels)


async def _handle_list_subscriptions(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None or record is None:
        return
    subscriptions = [
        {
            "context": topic.key,
            "kind": topic.kind,
            "threshold": messaging.effective_threshold(
                topic.thresholds.get(key), record.default_threshold
            ),
        }
        for topic in TOPICS.values()
        if key in topic.members
    ]
    await _send(websocket, proto.SUBSCRIPTION_LIST, msg, subscriptions=subscriptions)


# --------------------------------------------------------------------------- #
# receipts + reactions: both ride the message-topic primitive
# --------------------------------------------------------------------------- #


def _topic_for_message(message_id: str) -> message_topic.MessageTopic | None:
    """Resolve the topic owning ``message_id`` (``msg:<topic_key>:<seq>``), or None.

    Mirrors the ``_handle_ack`` ``msg:`` parsing: the topic key carries a ``:``
    (``chan:`` / ``dm:``) but the trailing seq never does, so ``rpartition(':')``
    peels the seq and the remainder (after the ``msg:`` prefix) is the topic key."""
    if not message_id.startswith("msg:"):
        return None
    topic_key, _, _seq = message_id[len("msg:") :].rpartition(":")
    return TOPICS.get(topic_key)


def _message_by_ordinal(
    n: int,
) -> tuple[message_topic.MessageTopic, message_topic.Message] | None:
    """The (topic, message) for global ordinal ``n``, found by scanning TOPICS. Ordinals
    are globally unique, so there is at most one match; react/message_status are
    low-frequency, so a scan beats maintaining a dedicated index."""
    for topic in TOPICS.values():
        for message in topic.messages:
            if message.ordinal == n:
                return topic, message
    return None


def _resolve_target(
    s: str,
) -> tuple[message_topic.MessageTopic, message_topic.Message] | None:
    """Resolve an agent-supplied message reference to (topic, message).

    Accepts a ``#N`` / ``N`` global handle (resolved by ordinal) or a full ``msg:`` id
    (the always-available escape hatch). Returns None when nothing matches."""
    ordinal = messaging.parse_handle(s)
    if ordinal is not None:
        return _message_by_ordinal(ordinal)
    if s.startswith("msg:"):
        topic = _topic_for_message(s)
        if topic is None:
            return None
        message = next((m for m in topic.messages if m.id == s), None)
        return (topic, message) if message is not None else None
    return None


async def _handle_react(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None or record is None:
        return
    raw_target = msg.get("target") or ""
    reaction = msg.get("reaction") or ""
    resolved = _resolve_target(raw_target)
    if resolved is None:
        await _send(
            websocket, proto.ERROR, msg, error=f"unknown message {raw_target!r}"
        )
        return
    topic, target_message = resolved
    if key not in topic.members:  # reacting does not auto-join
        # The same error as for no message, so that ordinals do not show which
        # threads exist.
        await _send(
            websocket, proto.ERROR, msg, error=f"unknown message {raw_target!r}"
        )
        return
    try:
        messaging.validate_reaction(reaction)
    except messaging.MessagingError as exc:
        await _send(websocket, proto.ERROR, msg, error=str(exc))
        return
    if (err := _limit_error(conn, key, "posts_per_minute")) is not None:
        await _send(websocket, proto.ERROR, msg, error=err)
        return
    # A reaction is a real message (intent="reaction", target=<resolved id>) on the
    # normal post path: it persists, appears in scrollback/catch_up, and ships at ambient
    # (forced by compute_level), so it is seen but never wakes — not even the author. It
    # gets its own handle too (uniform). target is the resolved full id so reactions_for
    # / the render lookup key correctly even when the agent reacted via a #N handle.
    message = topic.post(
        key,
        now=time.time(),
        body=reaction,
        sender_handle=record.handle,
        intent="reaction",
        target=target_message.id,
        ordinal=_alloc_ordinal(),
    )
    _persist_post(topic, key, message)
    _wake_topic_members(topic)
    await _send(websocket, proto.AGENT_OK, msg, id=message.id)


async def _handle_message_status(websocket, conn: Connection, msg: dict) -> None:
    key, record = await _resolve_sender(websocket, conn, msg)
    if key is None:
        return
    raw_target = msg.get("target") or ""
    resolved = _resolve_target(raw_target)
    if resolved is None:
        await _send(
            websocket, proto.ERROR, msg, error=f"unknown message {raw_target!r}"
        )
        return
    topic, target_msg = resolved
    if key not in topic.members:
        await _send(
            websocket, proto.ERROR, msg, error=f"unknown message {raw_target!r}"
        )
        return
    # delivery_status / reactions_for key on the resolved message's full id, regardless
    # of whether the agent referenced it by #N handle or full id. The message's own
    # author pre-acks its post, so excluding it keeps the receipt an honest tally of
    # *recipients*.
    target = target_msg.id
    delivered_keys, pending_keys = topic.delivery_status(target)
    delivered = [k for k in delivered_keys if k != target_msg.sender]
    pending = [k for k in pending_keys if k != target_msg.sender]

    def _recipient_info(keys: list[str]) -> dict:
        """Per-recipient liveness so the sender can tell 'delivered into a running
        session' from 'delivered to an agent idle since X'. `last_acked` lets the
        client flag a connected recipient that does not ack a pending message as
        possibly context-wedged."""
        info: dict = {}
        for k in keys:
            rec = SESSIONS.get(k)
            info[_member_display(k, conn.account_id)] = {
                "connected": _live(k),
                "last_seen": rec.last_seen if rec is not None else None,
                "last_acked": rec.last_acked if rec is not None else None,
            }
        return info

    await _send(
        websocket,
        proto.MESSAGE_STATUS_RESULT,
        msg,
        id=target,
        delivered=[_member_display(k, conn.account_id) for k in delivered],
        pending=[_member_display(k, conn.account_id) for k in pending],
        recipients=_recipient_info(delivered + pending),
        reactions=[
            {"by": _sender_display(m, conn.account_id), "reaction": m.body}
            for m in topic.messages
            if m.intent == "reaction" and m.target == target
        ],
    )


def _reap_idle_topics(now: float) -> list[str]:
    """Delete message topics that have been both memberless and silent past the TTL,
    dropping them from TOPICS and from disk. Returns the keys removed."""
    ttl = _channel_ttl_seconds()
    removed: list[str] = []
    for key, topic in list(TOPICS.items()):
        if topic.reapable(now=now, ttl=ttl):
            del TOPICS[key]
            message_topic.delete_topic(settings.data_dir(), key)
            removed.append(key)
    return removed


def _finalize_terminal(tracker: pr_monitor.PRTracker, session_id: str) -> None:
    """After a subscriber acks the terminal (merged/gone) event, drop them."""
    if (
        tracker.terminal
        and tracker.terminal_id
        and tracker.terminal_id in tracker.acked.get(session_id, set())
    ):
        _unsubscribe(tracker, session_id)


def _poll_delay(tracker: pr_monitor.PRTracker) -> float:
    """Seconds until this tracker's next poll. SUBSPACE_PR_POLL_SECONDS forces
    a fixed cadence (testing / manual override); otherwise use the backoff schedule."""
    override = os.environ.get("SUBSPACE_PR_POLL_SECONDS")
    if override:
        try:
            return max(0.2, float(override))
        except ValueError:
            pass
    nxt = pr_schedule.compute_next_poll(_now_utc(), tracker.consecutive_no_update)
    return max(1.0, (nxt - _now_utc()).total_seconds())


def _remove_tracker(key: str) -> None:
    tracker = TRACKERS.pop(key, None)
    if tracker is not None and tracker.task is not None:
        tracker.task.cancel()
    pr_monitor.delete_tracker(key)


def _reap_idle_trackers(now: float) -> list[str]:
    """Remove warm (subscriber-less, non-terminal) trackers idle past the TTL.
    Self-heals: a subscriber-less non-terminal tracker with no idle marker
    (e.g. loaded from older on-disk state) gets its clock started here.
    Returns the keys removed. No-op when warm retention is disabled."""
    ttl = _warm_ttl_seconds()
    if ttl <= 0:
        return []
    removed: list[str] = []
    for key, tracker in list(TRACKERS.items()):
        if tracker.subscribers or tracker.terminal:
            continue
        if tracker.idle_since is None:
            tracker.idle_since = now
            pr_monitor.save_state(tracker)
            continue
        if now - tracker.idle_since >= ttl:
            _remove_tracker(key)
            removed.append(key)
    return removed


async def _reaper_loop() -> None:
    while True:
        # Wake often enough to honor the soonest of the warm-PR and channel TTLs (half
        # each), but never busier than every second nor idler than every 5 minutes.
        halves = [
            t / 2.0 for t in (_warm_ttl_seconds(), _channel_ttl_seconds()) if t > 0
        ]
        interval = max(1.0, min([*halves, 300.0]))
        await asyncio.sleep(interval)
        for reap in (_reap_expired_sessions, _reap_idle_trackers, _reap_idle_topics):
            try:
                reap(time.time())
            except Exception as exc:  # noqa: BLE001 - retry cleanup next pass
                print(f"subspace: {reap.__name__} failed: {exc!r}", file=sys.stderr)


def _reap_expired_sessions(now: float) -> list[str]:
    """Remove sessions that have had no connection for the session TTL: their
    handle, topic memberships, PR subscriptions, and scheduled wakes. Returns
    the keys removed.

    A session with a wake that fires again does not expire. Else the TTL
    counts from the later of its last connection and the last fire that it
    did not ack."""
    ttl = _session_ttl_seconds()
    removed = []
    for key in SESSIONS.expired(now, ttl, _live):
        last_fire = WAKES.last_fire(key)
        if last_fire is None or now - last_fire < ttl:
            continue
        _leave_all_topics(key)
        for tracker in list(TRACKERS.values()):
            _unsubscribe(tracker, key)
        WAKES.delete_session(key)
        WAKE_RETRIES.pop(key, None)
        SESSIONS.remove(key)
        removed.append(key)
    return removed


async def _credential_check_loop() -> None:
    """Load the accounts again when the accounts file or a hash file changes,
    and close every connection whose credential or account is no longer valid."""
    while True:
        await asyncio.sleep(_accounts_check_seconds())
        try:
            await _check_credentials()
        except Exception as exc:  # noqa: BLE001 - the check must keep running
            print(f"subspace: credential check failed: {exc!r}", file=sys.stderr)


def _accounts_changed() -> None:
    _enforce_scopes()
    for topic in TOPICS.values():
        _wake_topic_members(topic)
    # A new webhook can enable polling and cover events already on disk.
    for tracker in TRACKERS.values():
        tracker.wake.set()
        _wake_subscribers(tracker)


async def _check_credentials() -> None:
    if await ACCOUNTS.check():
        _accounts_changed()
    # Each time, also with no change: a credential can expire.
    await _close_invalid_connections()


async def _close_invalid_connections() -> None:
    """Close each connection whose account or credential is no longer valid,
    or whose credential now has a different hash."""
    now = time.time()
    for conn in list(ALL_CONNECTIONS):
        if ACCOUNTS.get(conn.account_id) is None or not ACCOUNTS.credential_valid(
            conn.account_id, conn.credential_id, conn.secret_sha256, now
        ):
            await conn.ws.close(
                code=proto.UNAUTHORIZED_CLOSE_CODE, reason="credential revoked"
            )


def _emit(tracker: pr_monitor.PRTracker, event: dict) -> None:
    """Record a server-originated event (e.g. gone/auth) and append it to the log."""
    pr_monitor.append_events(tracker, tracker.record([event]))
    _wake_subscribers(tracker)  # deliver the gone/auth event without waiting


async def _wait_or_wake(tracker: pr_monitor.PRTracker, seconds: float) -> None:
    try:
        await asyncio.wait_for(tracker.wake.wait(), timeout=max(0.2, seconds))
        tracker.wake.clear()
    except asyncio.TimeoutError:
        pass


def _resume_pr_polling(key: str) -> None:
    for tracker in TRACKERS.values():
        if key in tracker.subscribers:
            tracker.wake.set()


def _poll_for(key: str) -> bool:
    """Does this subscriber keep the PR active? A 409 pauses polling for
    this subscriber without blocking later wakes."""
    if _live(key):
        return True
    record = SESSIONS.get(key)
    if record is None or record.wake_refused:
        return False
    target = _webhook_for(key)
    return target is not None and "pr" in target[0].permissions


async def _tracker_loop(tracker: pr_monitor.PRTracker) -> None:
    """Poll a PR while a subscriber is connected or can be woken."""
    while not tracker.terminal:
        if not any(_poll_for(k) for k in tracker.subscribers):
            tracker.wake.clear()
            await tracker.wake.wait()
            continue
        # Honor the persisted next-poll time, so a server restart or flap doesn't
        # stampede GitHub: each tracker waits out the remainder of its backoff.
        due_in = (tracker.next_poll_at or 0) - time.time()
        if due_in > 0:
            await _wait_or_wake(tracker, due_in)
            continue
        delay: float | None = None
        forced = tracker.refresh_pending
        tracker.refresh_pending = False
        try:
            added = tracker.record(await tracker.poll_once())
            pr_monitor.append_events(tracker, added)
            if added:
                _wake_subscribers(tracker)  # deliver new PR events immediately
                tracker.consecutive_no_update = 0
            elif not forced:
                tracker.consecutive_no_update += 1
        except pr_errors.PRNotFound as exc:
            _emit(
                tracker,
                pr_monitor.synthetic_event(
                    "pr_gone",
                    "high",
                    f"{tracker.key} could not be fetched ({exc} — deleted, or the token lost "
                    "access). Polling stopped and you've been unsubscribed.",
                    tracker.key,
                    f"gone:{tracker.key}",
                ),
            )
            pr_monitor.save_state(tracker)
            return
        except pr_errors.PRRateLimited as exc:
            wait = max(1.0, exc.reset_at - time.time())
            print(
                f"subspace: {tracker.key} rate limited; waiting {int(wait)}s",
                file=sys.stderr,
            )
            delay = wait + random.uniform(1.0, 15.0)  # defer; not a "no update"
        except pr_errors.PRAuthError as exc:
            if not tracker.auth_notified:
                if tracker.provider == "forgejo":
                    # Name the FAILING instance's alias and its exact token env var, so an
                    # operator knows which of possibly-several Forgejo secrets to fix. The
                    # default instance stays "Forgejo" / FORGEJO_TOKEN (v1-identical).
                    label = (
                        f"Forgejo ({tracker.instance})"
                        if tracker.instance
                        else "Forgejo"
                    )
                    token_env = _forgejo_token_env(tracker.instance)
                elif tracker.provider == "github":
                    label, token_env = "GitHub", "GITHUB_TOKEN"
                else:
                    label, token_env = tracker.provider, "the provider token"
                _emit(
                    tracker,
                    pr_monitor.synthetic_event(
                        "pr_auth_error",
                        "high",
                        f"{label} access to {tracker.key} failed ({exc}). Polling is paused "
                        f"until the server's {token_env} is fixed (restart the server with a "
                        "valid token).",
                        tracker.key,
                        f"auth_error:{tracker.key}",
                    ),
                )
                tracker.auth_notified = True
            tracker.consecutive_no_update = max(
                tracker.consecutive_no_update, AUTH_BACKOFF_LEVEL
            )
            print(
                f"subspace: auth error {tracker.key}: {exc}",
                file=sys.stderr,
            )
        except Exception as exc:  # noqa: BLE001 - transient/server/network: back off and retry
            print(
                f"subspace: poll error {tracker.key}: {exc}",
                file=sys.stderr,
            )
            tracker.consecutive_no_update += 1

        if delay is None:
            # A refresh that arrived while this poll was in flight may postdate the
            # fetch, so poll again at once rather than trust the result just gathered.
            delay = 0.0 if tracker.refresh_pending else _poll_delay(tracker)
            throttle_until = (
                tracker.client.should_throttle() if tracker.client is not None else None
            )
            if throttle_until is not None:
                delay = max(
                    delay, throttle_until - time.time() + random.uniform(1.0, 15.0)
                )
        tracker.next_poll_at = time.time() + delay
        pr_monitor.save_state(tracker)


async def _send(websocket, msg_type: str, request: dict, **fields: object) -> None:
    payload: dict[str, object] = {"type": msg_type, **fields}
    if "req_id" in request:
        payload["req_id"] = request["req_id"]
    try:
        await websocket.send(json.dumps(payload))
    except ConnectionClosed:
        pass


def _caused_by_eof(exc: BaseException | None) -> bool:
    """True if `exc` or anything in its cause/context chain is an EOFError."""
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:
        if isinstance(exc, EOFError):
            return True
        seen.add(id(exc))
        exc = exc.__cause__ or exc.__context__
    return False


class _ProbeHandshakeFilter(logging.Filter):
    """Silence the benign 'opening handshake failed' tracebacks that k8s tcpSocket
    liveness/readiness probes produce: a probe opens a bare TCP connection to the
    WS-only port and closes it without sending the HTTP upgrade, so websockets fails
    the handshake (InvalidMessage caused by EOFError) and logs it at ERROR every probe
    cycle. A genuine handshake failure (malformed upgrade, bad headers) carries no
    EOFError in its chain, and auth rejections happen after a successful handshake, so
    filtering only the EOF-caused case drops the probe noise without hiding real errors.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if (
            record.getMessage() == "opening handshake failed"
            and record.exc_info
            and _caused_by_eof(record.exc_info[1])
        ):
            return False  # drop
        return True


def _load_state() -> None:
    """Migrate the data directory if needed, then load accounts, sessions, and
    message topics."""
    global ACCOUNTS, SESSIONS, TOPICS, WAKES, _NEXT_ORDINAL
    data_dir = settings.data_dir()
    default_id = accounts.default_account_id()
    migrate_identity.migrate(data_dir, default_id)
    ACCOUNTS = accounts.AccountStore(
        accounts.accounts_path(data_dir), TOKEN, default_id
    )
    SESSIONS = sessions.SessionRegistry(data_dir)
    TOPICS = {topic.key: topic for topic in message_topic.load_all_topics(data_dir)}
    WAKES = scheduler.WakeStore()
    WAKES.load()
    _NEXT_ORDINAL = _init_next_ordinal()


async def main() -> None:
    global GH, FJ, FJ_INSTANCES, TOKEN, WAKE_TIMER
    TOKEN = settings.token()  # auto-creates <SUBSPACE_DATA_DIR>/token if needed
    _load_state()
    GH = github_client.GitHubClient()
    # Forgejo is optional: only served when an instance URL is configured. A server
    # without it rejects forgejo_* subscriptions (and skips any forgejo trackers on
    # disk) rather than failing to start. FORGEJO_API_URL/FORGEJO_TOKEN is the DEFAULT
    # instance (byte-identical to v1); FORGEJO_<ALIAS>_API_URL/TOKEN pairs are additional
    # NAMED instances built into FJ_INSTANCES.
    FJ = forgejo_client.ForgejoClient()
    if not FJ.configured:
        FJ = None
    FJ_INSTANCES = _build_forgejo_instances(
        dict(os.environ), FJ.base_url if FJ is not None else ""
    )
    if FJ_INSTANCES:
        print(
            "subspace: Forgejo named instances configured: "
            + ", ".join(_forgejo_aliases()),
            file=sys.stderr,
        )
    for tracker in pr_monitor.load_trackers(_pr_clients()):
        TRACKERS[tracker.storage_key] = tracker
        tracker.task = asyncio.create_task(_tracker_loop(tracker))
    _enforce_scopes()
    for record in SESSIONS.records():
        _poke_webhook(record.key)
    WAKE_TIMER = asyncio.Event()
    asyncio.create_task(_wake_timer_loop())
    asyncio.create_task(_reply_loop())
    asyncio.create_task(_reaper_loop())
    asyncio.create_task(_credential_check_loop())

    # Graceful shutdown. k8s terminates pods with SIGTERM, whose default Python
    # disposition kills the process outright — the `async with serve(...)` block never
    # unwinds, so connected relays see an abnormal close (1006) rather than a clean
    # 1001 and (on pre-fix relays) crash instead of reconnecting. Install a handler that
    # resolves `stop` so the block exits normally and serve()'s teardown closes every
    # connection with 1001. SIGINT already unwinds via KeyboardInterrupt, but route it
    # the same way so a `tini`-forwarded signal (the server runs as tini's non-PID-1
    # child in the image) shuts down cleanly regardless of which signal arrives.
    loop = asyncio.get_running_loop()
    stop = loop.create_future()

    def _request_stop() -> None:
        if not stop.done():
            stop.set_result(None)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except NotImplementedError:
            pass  # e.g. Windows: no signal handlers — fall back to default disposition

    # Quiet the per-probe-cycle handshake-failed traceback k8s tcpSocket probes cause.
    logging.getLogger("websockets.server").addFilter(_ProbeHandshakeFilter())

    host, port = settings.host(), settings.port()
    try:
        async with serve(_handle, host, port):
            print(f"subspace listening on ws://{host}:{port}", file=sys.stderr)
            await stop  # run until a shutdown signal resolves this
        print("subspace: shutting down (connections closed)", file=sys.stderr)
    except OSError as exc:
        print(
            f"subspace: cannot bind {host}:{port} (already running?): {exc}",
            file=sys.stderr,
        )
        raise SystemExit(1) from exc


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

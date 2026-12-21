# vim: filetype=python
"""Webhook wake-up: when the core may wake an offline session, and what it
sends. See "Webhook wake-up" in docs/specs/2026-10-10-remote-agent-mcp.md and
docs/specs/2026-10-28-launcher-wake.md.

The clock and the session state are arguments, so the rules are testable
without a server. stdlib only.
"""

import json
from urllib.parse import quote

# Delays before the second, third, and fourth attempt.
RETRY_DELAYS = (5.0, 30.0, 120.0)
# The body lists at most this many items.
MAX_ITEMS = 10
# A scheduled wake that no POST accepted is tried again after the webhook's
# cooldown, then after twice the delay each time, up to this.
SCHEDULED_RETRY_MAX_SECONDS = 6 * 3600.0
# The first retry delay when the cooldown is shorter.
SCHEDULED_RETRY_MIN_SECONDS = 1.0


def due_at(
    *,
    live: bool,
    has_new: bool,
    last_seen: float,
    sent_at: float,
    grace: float,
    cooldown: float,
    started_at: float = 0.0,
) -> float | None:
    """The earliest time at which the core may send a wake, or None if it must
    not send one.

    ``has_new`` is True for a message or PR event that passes the wake rules
    and that no earlier wake covered. ``last_seen`` is when the session
    last had a connection; ``sent_at`` is when the last wake was sent, or 0.
    The grace time counts from ``started_at`` (when the core started) at the
    earliest: after a restart, clients need time to connect again.
    """
    if live or not has_new:
        return None
    due = max(last_seen, started_at) + grace
    if sent_at > 0 and sent_at >= last_seen:
        # The session did not connect after the last wake.
        due = max(due, sent_at + cooldown)
    return due


def scheduled_due_at(
    *,
    live: bool,
    has_due: bool,
    last_seen: float,
    grace: float,
    retry_at: float = 0.0,
    started_at: float = 0.0,
) -> float | None:
    """The earliest time at which the core may send a wake for a scheduled
    wake's occurrence, or None if it must not send one.

    ``has_due`` is True if the session has an occurrence that no POST accepted.
    Unlike a message wake, the cooldown does not apply: the minimum period of a
    cron limits how often a session's wakes fire. ``retry_at`` is when the
    next try after a POST that was not accepted may go, or 0.
    """
    if live or not has_due:
        return None
    return max(max(last_seen, started_at) + grace, retry_at)


def scheduled_retry_delay(attempts: int, cooldown: float) -> float:
    """The delay before the next try of a scheduled wake after ``attempts``
    tries that no POST accepted (1 or more)."""
    base = max(cooldown, SCHEDULED_RETRY_MIN_SECONDS)
    return min(base * 2.0 ** max(0, attempts - 1), SCHEDULED_RETRY_MAX_SECONDS)


def scheduled_item(wake_id: str, due_at: float) -> dict:
    """The body item for a scheduled wake's occurrence. Message items have no
    ``kind``. The prompt is not in the body."""
    return {"kind": "wake", "id": wake_id, "due_at": due_at}


def scheduled_reopen(wake_id: str, session_id: str) -> dict:
    """The reopen request of a wake body with a scheduled wake: a session
    that is done is reopened for its own wake."""
    return {"reason": f"scheduled wake {wake_id}", "by": session_id}


def retryable(status: int | None) -> bool:
    """True if a wake that got ``status`` (None: no response) is tried again."""
    return status is None or status == 429 or status >= 500


# The log keeps at most this many characters of a response field.
MAX_NOTE = 200


def body(
    account: str, session: str, handle: str, harness: str, items: list[dict]
) -> dict:
    """The JSON body of a wake. ``session`` is the session id, ``handle`` the
    session's current handle, ``harness`` the agent program of the session.
    ``items`` describe scheduled wakes, messages oldest first, then PR events."""
    return {
        "event": "wake",
        "account": account,
        "session": session,
        "handle": handle,
        "harness": harness,
        "pending": len(items),
        "items": items[:MAX_ITEMS],
    }


# The text in a webhook URL that the core replaces with the session's harness.
HARNESS_PLACEHOLDER = "{harness}"


def webhook_url(url: str, harness: str) -> str:
    """The URL to POST a wake to: ``url`` with each ``{harness}`` replaced by
    the quoted harness. The rest of the URL stays as written."""
    return url.replace(HARNESS_PLACEHOLDER, quote(harness, safe=""))


def done_detail(status: int | None, content: bytes) -> str | None:
    """For a refusal because the session is done (a ``409`` with ``verdict``
    ``"done"``), the text to show the senders; else None. The receiver is not
    trusted, so the text is one line of at most MAX_NOTE characters."""
    if status != 409:
        return None
    try:
        data = json.loads(content)
    except (ValueError, RecursionError):
        return None
    if not isinstance(data, dict) or data.get("verdict") != "done":
        return None
    detail = data.get("detail")
    if not isinstance(detail, str) or not detail.strip():
        detail = "session done"
    return " ".join(detail.split())[:MAX_NOTE]


def response_note(content: bytes) -> str:
    """The ``verdict``, ``detail`` or ``message`` of a JSON response body, for
    the log, or "" if the body has none. The receiver is not trusted: the note
    is quoted, so it cannot add lines to the log."""
    try:
        data = json.loads(content)
    except (ValueError, RecursionError):
        return ""
    if not isinstance(data, dict):
        return ""
    for name in ("verdict", "detail", "message"):
        value = data.get(name)
        if isinstance(value, str) and value:
            return f"{name} {value[:MAX_NOTE]!r}"
    return ""

# vim: filetype=python
"""Unit tests for the webhook wake-up rules."""

import pytest

import wake

GRACE = 60.0
COOLDOWN = 300.0


def _due(
    *,
    live: bool = False,
    has_new: bool = True,
    last_seen: float = 1000.0,
    sent_at: float = 0.0,
) -> float | None:
    return wake.due_at(
        live=live,
        has_new=has_new,
        last_seen=last_seen,
        sent_at=sent_at,
        grace=GRACE,
        cooldown=COOLDOWN,
    )


def test_no_wake_while_connected_or_with_nothing_new() -> None:
    assert _due(live=True) is None
    assert _due(has_new=False) is None


def test_first_wake_waits_for_the_grace_time() -> None:
    assert _due() == 1000.0 + GRACE


def test_grace_counts_from_the_core_start_at_the_earliest() -> None:
    due = wake.due_at(
        live=False,
        has_new=True,
        last_seen=1000.0,
        sent_at=0.0,
        grace=GRACE,
        cooldown=COOLDOWN,
        started_at=5000.0,
    )
    assert due == 5000.0 + GRACE


def test_cooldown_applies_until_the_session_connects() -> None:
    # Woken at 1100 and not connected since: wait for the cooldown.
    assert _due(sent_at=1100.0) == 1100.0 + COOLDOWN
    # Connected after the wake (last_seen moved past it): only the grace time.
    assert _due(sent_at=1100.0, last_seen=1200.0) == 1200.0 + GRACE


def test_grace_wins_when_it_ends_later_than_the_cooldown() -> None:
    assert _due(sent_at=900.0, last_seen=900.0) == max(900.0 + GRACE, 900.0 + COOLDOWN)
    assert (
        wake.due_at(
            live=False,
            has_new=True,
            last_seen=1000.0,
            sent_at=1000.0,
            grace=600.0,
            cooldown=10.0,
        )
        == 1600.0
    )


@pytest.mark.parametrize(
    ("status", "expected"),
    [(None, True), (429, True), (500, True), (503, True), (400, False), (404, False)],
)
def test_retryable(status: int | None, expected: bool) -> None:
    assert wake.retryable(status) is expected


def test_body_lists_at_most_max_items() -> None:
    items = [{"id": f"m{i}"} for i in range(wake.MAX_ITEMS + 3)]
    payload = wake.body("bots", "run-42", "runner", "agy", items)
    assert payload["event"] == "wake"
    assert payload["account"] == "bots" and payload["session"] == "run-42"
    assert payload["handle"] == "runner"
    assert payload["harness"] == "agy"
    assert payload["pending"] == wake.MAX_ITEMS + 3
    assert payload["items"] == items[: wake.MAX_ITEMS]


@pytest.mark.parametrize(
    ("url", "harness", "expected"),
    [
        (
            "https://h.example/v1/wake/{harness}",
            "agy",
            "https://h.example/v1/wake/agy",
        ),
        (
            "https://h.example/v1/wake/claude-code",
            "agy",
            "https://h.example/v1/wake/claude-code",
        ),
        # Only {harness} is a placeholder: other text stays as written.
        (
            "https://h.example/{harness}?h={harness}&s={session}%20x",
            "a.b_c-1",
            "https://h.example/a.b_c-1?h=a.b_c-1&s={session}%20x",
        ),
        # The registry accepts only safe names, but the URL quotes any other.
        ("https://h.example/{harness}", "a/b?c", "https://h.example/a%2Fb%3Fc"),
    ],
)
def test_webhook_url(url: str, harness: str, expected: str) -> None:
    assert wake.webhook_url(url, harness) == expected


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (b'{"verdict": "queued", "message": "x"}', "verdict 'queued'"),
        (b'{"message": "session is done"}', "message 'session is done'"),
        (
            b'{"error": "lease_free", "detail": "no host holds the session"}',
            "detail 'no host holds the session'",
        ),
        (b'{"verdict": 1}', ""),
        (b"[]", ""),
        (b"", ""),
        (b"not json", ""),
        (b"\xff\xfe", ""),
        (b"[" * 100_000, ""),
        (b'{"message": "a\\nb"}', "message 'a\\nb'"),
    ],
)
def test_response_note(content: bytes, expected: str) -> None:
    assert wake.response_note(content) == expected


def test_response_note_is_cut() -> None:
    note = wake.response_note(b'{"verdict": "' + b"v" * 1000 + b'"}')
    assert note == f"verdict {'v' * wake.MAX_NOTE!r}"


DONE = b'{"verdict": "done", "detail": "session done: handed off to x"}'


@pytest.mark.parametrize(
    ("status", "content", "expected"),
    [
        (409, DONE, "session done: handed off to x"),
        # A done with no note: hyperspace omits the note, the detail stays.
        (409, b'{"verdict": "done", "detail": "session done"}', "session done"),
        (409, b'{"verdict": "done"}', "session done"),
        # Only a 409 with verdict "done" is a done refusal.
        (200, DONE, None),
        (409, b'{"detail": "session done: x"}', None),
        (409, b'{"verdict": "busy"}', None),
        (409, b"not json", None),
        (None, b"", None),
    ],
)
def test_done_detail(status: int | None, content: bytes, expected: str | None) -> None:
    assert wake.done_detail(status, content) == expected


def test_done_detail_is_one_short_line() -> None:
    content = b'{"verdict": "done", "detail": "a\\nb ' + b"c" * 1000 + b'"}'
    detail = wake.done_detail(409, content)
    assert detail is not None
    assert "\n" not in detail and len(detail) == wake.MAX_NOTE

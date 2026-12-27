"""Private Hyperspace deliveries for one agy relay.

The server repeats hints. Only Hyperspace can exchange one for an event.
Keep these events out of the notification buffers, agentapi argv and ACKs.
"""

from __future__ import annotations

import hashlib
import re
import time
from collections.abc import Callable
from typing import NamedTuple

import anyio
import request_replies

# A replacement claim can invalidate a receipt after two minutes. The
# local CLI keeps the receipt and reconciles it before a new claim.
CLAIM_SECONDS = 120


class Reply(NamedTuple):
    ticket: str
    claim: str
    text: str


def invocation(request: dict) -> tuple[int, int] | None:
    number = request.get("invocation_num")
    steps = request.get("initial_steps")
    if type(number) is int and number >= 0 and type(steps) is int and steps >= 0:
        return number, steps
    return None


class Delivery:
    def __init__(self, owns: Callable[[str], bool]) -> None:
        self.owns = owns
        self.hints: dict[str, str] = {}
        self.written: dict[tuple[int, int] | str, tuple[str, str]] = {}
        self.receipts: dict[tuple[str, str], tuple[str, float]] = {}
        self.ready = anyio.Event()
        self._fetching: set[str] = set()
        self.woken: str | None = None

    def reset(self) -> None:
        # Accepted receipts stay bound to their original conversation.
        self.hints.clear()
        self.written.clear()
        self._fetching.clear()
        self.woken = None

    def hint(self, session: str, nid: str, meta: dict) -> bool:
        ticket = meta.get("ticket")
        mode = meta.get("mode")
        if (
            not request_replies.command()
            or meta.get("harness") != "agy"
            or mode not in ("immediate", "queued")
            or not isinstance(ticket, str)
            or not re.fullmatch("[0-9a-f]{32}", ticket)
            or nid != "reply:" + ticket
            or ticket in self._fetching
            or any(t == ticket for t, _ in self.written.values())
            or (session, ticket) in self.receipts
            or not self.owns(session)
        ):
            return False
        self.hints[mode] = ticket
        return mode == "immediate" and self.woken != ticket

    async def wake_ticket(self, session: str) -> str | None:
        """A stale or copied hint, a quiet reply and an old CLI must never
        start a turn. Recheck the lock and ticket after the network call."""
        ticket = self.hints.get("immediate")
        if not ticket or self.woken == ticket or not self.owns(session):
            return None
        result = await request_replies.exchange("agy", session, {"check": ticket})
        if (
            result.get("eligible") is True
            and self.hints.get("immediate") == ticket
            and self.owns(session)
        ):
            return ticket
        return None

    async def take(self, session: str, *, start: bool = False) -> Reply | None:
        """Claim at the point of injection. A queued hint never wakes agy."""
        mode = "immediate" if "immediate" in self.hints else "queued"
        if mode == "queued" and not start:
            return None
        if mode not in self.hints or not self.owns(session):
            return None
        ticket = self.hints.pop(mode)
        if self.woken == ticket:
            self.woken = None
        self._fetching.add(ticket)
        try:
            result = await request_replies.exchange("agy", session, {"ticket": ticket})
            if ticket not in self._fetching:
                return None  # /resume raced the claim
        finally:
            self._fetching.discard(ticket)
        event = result.get("event")
        claim = result.get("claim")
        if (
            not self.owns(session)
            or not isinstance(event, dict)
            or not isinstance(claim, str)
            or not claim
            or event.get("delivery") != "pending"
            or event.get("mode", "immediate") != mode
            or event.get("operation") not in ("acknowledge", "respond", "complete")
            or not isinstance(event.get("details"), dict)
            or not event.get("event_id")
            or not event.get("request_id")
            or type(event.get("base_revision")) is not int
            or event.get("revision") != event["base_revision"] + 1
        ):
            return None
        return Reply(ticket, claim, request_replies.render(event))

    def pulled(self, reply: Reply) -> None:
        # Compare the entire tool result. A truncated or failed call cannot
        # settle the claim. No tool result goes back over the hook socket.
        self.written[hashlib.sha256(reply.text.encode()).hexdigest()] = (
            reply.ticket,
            reply.claim,
        )

    def accepted(self, session: str, request: dict) -> None:
        key = (
            invocation(request)
            if request["type"] == "invoked"
            else request.get("digest")
        )
        if (
            not isinstance(key, (tuple, str))
            or key not in self.written
            or not self.owns(session)
        ):
            return
        ticket, claim = self.written.pop(key)
        self.receipts[session, ticket] = claim, time.monotonic() + CLAIM_SECONDS
        self.ready.set()

    async def receipt_loop(self) -> None:
        """Retry only receipts. The CLI also saves each before network I/O
        and flushes saved receipts before it takes a new claim."""
        delay = 2
        while True:
            await self.ready.wait()
            self.ready = anyio.Event()
            for (session, ticket), (claim, deadline) in list(self.receipts.items()):
                result = await request_replies.exchange(
                    "agy", session, {"claim": claim}
                )
                if (
                    result.get("delivery") == "delivered"
                    or time.monotonic() >= deadline
                ):
                    del self.receipts[session, ticket]
            if self.receipts:
                with anyio.move_on_after(delay):
                    await self.ready.wait()
                self.ready.set()
                delay = min(delay * 2, 60)
            else:
                delay = 2

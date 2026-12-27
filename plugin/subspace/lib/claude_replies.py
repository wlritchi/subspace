"""Claude Code request replies. Keep them out of the ordinary ACK paths."""

from __future__ import annotations

import hashlib
import re
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass

import anyio
import request_replies

HARNESS = "claude-code"
# The server leases a claim for two minutes. Do not keep retrying a failed
# submission here. A new hint must win a new claim on the current host.
CLAIM_SECONDS = 120


@dataclass
class Offer:
    # Retain no response content after handing it to Claude.
    session: str
    mode: str
    ticket: str
    claim: str


class Inbox:
    def __init__(self, current: Callable[[str], bool]):
        self.current = current
        self.hints: dict[str, str] = {}
        self.busy: dict[str, float] = {}
        self.offers: dict[tuple[str, str], Offer] = {}
        # A claim maps to its original session and receipt retry deadline.
        self.receipts: dict[str, tuple[str, float]] = {}
        self.ready = anyio.Event()

    def clear(self) -> None:
        self.hints.clear()
        self.offers.clear()
        self.busy.clear()
        # Accepted receipts belong to the original session even after /resume.

    def hint(self, session: str, nid: str, meta: dict) -> bool:
        mode = meta.get("mode")
        ticket = meta.get("ticket")
        if (
            not request_replies.command()
            or not self.current(session)
            or meta.get("harness") != HARNESS
            or mode not in ("queued", "immediate")
            or not isinstance(ticket, str)
            or not re.fullmatch("[0-9a-f]{32}", ticket)
            or nid != "reply:" + ticket
        ):
            return False
        now = time.monotonic()
        self.busy = {k: v for k, v in self.busy.items() if v > now}
        if ticket in self.busy:
            return False
        self.hints[mode] = ticket
        return mode == "immediate"

    async def _offer(self, session: str, mode: str, route: str, key: str) -> str | None:
        if mode not in self.hints or not self.current(session):
            return None
        ticket = self.hints.pop(mode)
        self.busy[ticket] = time.monotonic() + CLAIM_SECONDS
        result = await request_replies.exchange(HARNESS, session, {"ticket": ticket})
        event, claim = result.get("event"), result.get("claim")
        if not (
            ticket in self.busy
            and self.current(session)
            and isinstance(claim, str)
            and claim
            and isinstance(event, dict)
            and event.get("delivery") == "pending"
            and event.get("mode", "immediate") == mode
            and event.get("operation") in ("acknowledge", "respond", "complete")
            and isinstance(event.get("event_id"), str)
            and event["event_id"]
            and isinstance(event.get("request_id"), str)
            and event["request_id"]
            and isinstance(event.get("details"), dict)
            and type(event.get("base_revision")) is int
            and event.get("revision") == event["base_revision"] + 1
        ):
            self.busy.pop(ticket, None)
            return None
        text = request_replies.render(event)
        if route == "pull":
            key = hashlib.sha256(text.encode()).hexdigest()
        # A long turn can outlive its lease. Its late receipt is valid
        # until a replacement claim, even if another hint has arrived.
        self.offers = {k: v for k, v in self.offers.items() if v.mode != mode}
        self.offers[route, key] = Offer(session, mode, ticket, claim)
        return text

    async def batch(self, session: str) -> dict | None:
        # An old module or a late ACK from a restarted relay cannot match.
        key = secrets.token_hex(16)
        text = await self._offer(session, "immediate", "mod", key)
        if not text:
            return None
        return {"id": key, "count": 1, "text": text}

    def renew(self, key: str) -> bool:
        """An older Claude may wait until turn end. Suppress local reoffers
        while it still submits. Only Hyperspace controls the server lease."""
        offer = self.offers.get(("mod", key))
        if not offer or not self.current(offer.session):
            return False
        self.busy[offer.ticket] = time.monotonic() + CLAIM_SECONDS
        return True

    async def pull(self, session: str) -> str | None:
        return await self._offer(session, "immediate", "pull", "")

    async def prompt(
        self, session: str, prompt: str, *, wake: bool = False
    ) -> str | None:
        # The command hook's "done" only means it wrote stdout. Arm this
        # receipt after the write, then require a later matching Stop.
        if not wake:
            text = await self._offer(session, "queued", "writing", prompt)
            if text:
                return text
        return await self._offer(session, "immediate", "writing", prompt)

    def written(self, session: str, prompt: str) -> None:
        offer = self.offers.pop(("writing", prompt), None)
        if offer and offer.session == session and self.current(session):
            self.offers["prompt", prompt] = offer

    def accept(self, session: str, route: str, key: str) -> bool:
        offer = self.offers.get((route, key))
        if not offer or offer.session != session or not self.current(session):
            return False
        del self.offers[route, key]
        if self.hints.get(offer.mode) == offer.ticket:
            del self.hints[offer.mode]
        self.busy[offer.ticket] = time.monotonic() + CLAIM_SECONDS
        self.receipts[offer.claim] = session, time.monotonic() + CLAIM_SECONDS
        self.ready.set()
        return True

    async def send_receipts(self) -> None:
        """The CLI saves each receipt before it tries the network. On a
        restart it retries saved receipts before taking another claim."""
        delay = 2
        while True:
            await self.ready.wait()
            self.ready = anyio.Event()
            for claim, (session, deadline) in list(self.receipts.items()):
                result = await request_replies.exchange(
                    HARNESS, session, {"claim": claim}
                )
                # A replacement claim can make this receipt permanently
                # stale. The CLI reconciles stored receipts before reclaiming.
                if (
                    result.get("delivery") == "delivered"
                    or time.monotonic() >= deadline
                ):
                    del self.receipts[claim]
            if self.receipts:
                with anyio.move_on_after(delay):
                    await self.ready.wait()
                self.ready.set()
                delay = min(60, delay * 2)
            else:
                delay = 2

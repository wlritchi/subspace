# Session moves: carry a session's state to its new id

Status: implemented, 2026-12-15.

This spec uses the terms of the [identity spec](2026-10-10-identity.md). The
problem is described in the
[mod transport spec](2026-12-15-mod-transport.md#a-gap-in-both-directions-moves-change-the-session-id).

## Problem

`/background` and the agents view move a conversation to a new process with a
new session id. Subscriptions, pending messages, handles and wakes are keyed by
the session id. Without a link, messages for the old id do not reach the
moved conversation, with every transport.

## Decisions

- The server keeps the link. The relay of the new process finds the move and
  sends a request; the server moves the state.
- These move: topic memberships (channels and DMs) with their unacked
  messages and per-topic thresholds, the handle with its description,
  capabilities and default threshold, PR subscriptions, callbacks, and the
  wake state.
- A DM or a mention for `session:<old>` goes to the new session. The link is
  part of the old session's record, so it lasts until that record expires.
- In the agents-view case the old process stays, as the host of the view. Its
  relay stops using the old id.

## What Claude Code records

Tested on stock 2.1.301, 2.1.337 and 2.1.346:

- The old transcript gets a row
  `{"type":"continued-in","timestamp":…,"sessionId":"<old>","continuedInSessionId":"<new>"}`,
  about 0.1 s after the new job is made.
- 2.1.346 also writes `movedFromSessionId: "<old>"` in the new job's
  `state.json`, in the directory that `CLAUDE_JOB_DIR` names.
- The new process is a spare that the daemon claims. Its MCP servers start at
  the claim, with the new id in `CLAUDE_CODE_SESSION_ID`. A spare that is not
  claimed runs no MCP server.

## Protocol

A minor version adds:

- `move_session {req_id, session_id, from_session_id}`: client to server.
  Reply: `session_moved {req_id, topics, pr_subscriptions, callbacks, handle}`,
  with what this request moved.
- `SessionMovedMeta {kind: "session_moved", session, level, threshold}`: a
  notify to each connection of the old session. The server then detaches the
  connection. It sends the notify again when a connection registers the old
  id later.

## Server

`move_session` acts in the caller's account:

1. Errors: the old id is the caller's own id; the old session moved to another
   session already; the merged session would be above a per-session limit
   (channels, PR subscriptions, callbacks).
2. A repeated move to the same session gets `session_moved` with zero counts.
3. For each topic and PR tracker, the old member becomes the new one. If the
   new session is a member already, it keeps its own state.
4. Callbacks move to the new session's directory.
5. The new session takes the handle if it has none. Otherwise the old session
   loses its handle. The wake fields take the larger value.
6. The old record gets `moved_to`. Records that moved to the old session move
   to the new one, so each chain is one link long.
7. The old session's connections get the notify and are detached. The new
   session is woken.

The recipient of `session:<id>` in a DM and the key of a mention follow
`moved_to`.

## Relay

- After it registers a session id, the relay looks for a move to it every 2 s
  for 120 s: first `movedFromSessionId` in the job state, then a
  `continued-in` row for its id in the last 256 KiB of each transcript changed
  in the last 5 minutes, those of its working directory first.
- When it finds one, it sends `move_session` once. A server that does not know
  the verb replies `unknown message type`; the relay logs that the server is
  too old and changes nothing. The deployed server then behaves as before.
- On a `session_moved` notify, the relay discards the items that it holds,
  and from then on sends `register` with no session id instead of the old id.
- `get_session_id` shows the old id after a move.

## Tests

- `tests/test_e2e_session_move.py`, `tests/test_unit_session_move.py`: the
  server.
- `tests/relay/test_unit_relay_session_move.py`: detection, the request, and
  the host that stops using the old id.
- Host tests in throwaway `CLAUDE_CONFIG_DIR`s, with a recording mock of the
  Messages API, a fake API key and a local server. A DM to the old id before
  the move and one after it both reached the moved conversation's `catch_up`,
  for `/background` and for the agents view, on 2.1.301, 2.1.337 and 2.1.346.
  In the agents-view case the host's relay logged that it stopped using the
  old id. Against a 1.10.0 server, the relay logged that the server is too
  old.
  With the mod transport's hooks module, which delivers the DMs as prompts,
  `/background` on 2.1.346 and the agents view on 2.1.301 gave the same result.

## Limits

- A conversation that is resumed later under its old id (`--resume <old>`)
  gets the `session_moved` notify, and its relay stops using the old id.
- A move that happens more than 120 s after the new relay registers its id is
  not found. A claimed spare starts its relay at the move, so this does not
  occur in the tested builds.
- Messages keep their sender: a message that the old session sent shows the
  old id.

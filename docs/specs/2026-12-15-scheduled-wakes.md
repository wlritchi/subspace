# Scheduled wakes

Status: implemented. Date: 2026-12-15.

This spec uses the terms of the [identity spec](2026-10-10-identity.md) and the
wake rules of the [launcher wake spec](2026-10-28-launcher-wake.md). It does the
"cron-style wake-ups that the subspace server holds" item of that spec's "Later"
section.

## Problem

A session can ask its harness to wake it later, for example with Claude Code's
`CronCreate` and `ScheduleWakeup`. Those schedules live in the session process.
They stop when the process exits, Claude Code's recurring jobs expire after 30
days, and its one-shot form (a cron with pinned fields) cannot name a year. A
session that wants to "check in March whether upstream fixed X" has no way to
ask for it.

Subspace has a test feature that is close: `schedule_test_notification` persists
a one-shot callback on the server (`lib/scheduler.py`). It is not usable for
real wakes:

- **A due callback does not wake an offline session.** Only a connection's
  `_dispatch_loop` watches the due times, and `_wake_items` reads only message
  topics.
- **Session expiry deletes callbacks.** `_reap_expired_sessions` removes a
  session's callbacks 30 days after its last connection, so a callback farther
  out than that never fires.
- It takes a delay only, it has no text, and it does not repeat.

## Decisions

- Three tools, `wake_create`, `wake_list` and `wake_delete`, replace
  `schedule_test_notification` and `list_scheduled_notifications`. Their shape
  follows Claude Code's `CronCreate`, `CronList` and `CronDelete`, so that an
  agent knows how to use them.
- `wake_create` takes exactly one of `at` (a time, one-shot), `delay_seconds`
  (one-shot) or `cron` (recurring). There is no `recurring` flag: `at` replaces
  the pinned-cron one-shot and can be any distance in the future.
- A wake targets the session that makes it. A wake for another session is a
  later feature ("scheduled DM"), on the messaging model.
- A due wake wakes an offline session through the webhook, with or without a
  handle. If the session is `done`, the wake reopens it.
- Recurring wakes do not expire. An account sets a minimum period (default one
  hour), because each fire can resume an offline session for a full turn.
- A session with a pending wake does not expire.

## Tools

Relay and gateway both have these tools. They need the `schedule` permission.

```
wake_create(prompt, at=None, delay_seconds=None, cron=None, tz=None, until=None)
wake_list()
wake_delete(id)
```

### `wake_create`

| Argument        | Meaning                                                                             |
| --------------- | ----------------------------------------------------------------------------------- |
| `prompt`        | The text that the wake delivers. Required, at most 4000 characters.                 |
| `at`            | One-shot: an ISO 8601 date and time. With no offset, it is read in `tz`.            |
| `delay_seconds` | One-shot: seconds from now.                                                         |
| `cron`          | Recurring: a 5-field cron expression (`M H DoM Mon DoW`), read in `tz`.             |
| `tz`            | An IANA zone name, such as `America/Toronto`. See "Time zones".                     |
| `until`         | Recurring only: an ISO 8601 time. The wake fires for the last time at or before it. |

Exactly one of `at`, `delay_seconds` and `cron` is required. A time in the past
is an error, not a wake that fires at once. So is a time more than 100 years
ahead, and an `at` or `until` that is not a finite number.

The reply gives the wake id, the next fire time in `tz` and in UTC, and
`wakeable`: true if the session has a webhook (see "Presence" in the launcher
wake spec). With `wakeable` false, the tool says that the wake reaches the
session only when it next connects.

Errors: more or fewer than one schedule argument; a cron that does not parse or
never matches; a cron whose shortest gap between two fires is less than the
account's `min_wake_period_seconds`; an unknown zone; the `wakes` limit; a
`prompt` that is empty or too long.

### `wake_list`

The session's wakes, soonest first. For each: id, schedule (`at …`, or the cron
and `tz`), next fire time, `until`, number of fires so far, creation time, and
the first line of the prompt.

### `wake_delete`

Removes a wake and its pending occurrence, if there is one.

### Tool descriptions

The descriptions tell the agent when to use these tools and when to use the
harness's own:

- For a wait inside a run of the session (minutes to hours, with the session
  running), use the harness's tools. They cost nothing when the session stops.
- Use a subspace wake when the wait must survive the session's exit, a restart
  of the host, or a done mark, or when it is days or more.
- Do not make a wake to poll for an event that subspace already delivers (a
  message, a PR event).

## Time zones

The relay sends the host's IANA zone as the default for `tz`. On Linux and
macOS it reads the zone from `TZ` (without a leading `:` or a path up to
`zoneinfo/`), else from the `/etc/localtime` link. If it cannot find a name, it
sends no zone. The gateway sends no zone. With no zone,
the server uses UTC and the reply says so.

The server stores the zone name, not an offset, and computes each fire in that
zone. A cron of `7 9 * * 1-5` thus fires at 09:07 local time on both sides of a
daylight saving change. A local time that occurs twice fires once, at the first
occurrence. A local time that does not occur (a spring-forward gap) fires at the
first time after the gap.

## Delivery

### To a connected session

A due wake is a `notify` frame with:

```python
class WakeMeta(TypedDict):
    severity: Literal["high"]
    kind: Literal["wake"]
    wake_id: str
    due_at: float
    late_by: int  # seconds
    missed: int  # recurring: fires merged into this one, see below
    next_at: NotRequired[float]  # recurring: the next fire; absent after the last
```

The level is not gated by the session's threshold. The session asked for the
wake, so it always surfaces.

The notify id is `wake:<wake id>:<due_at in ms>`. A fire that merges into an
occurrence changes its `due_at`, so the merged occurrence has a new id and is
delivered again; an ack of the earlier id does not clear it.

The content says that the session itself set the wake, so the agent reads the
prompt as its own instruction and not as an outside event:

```
Scheduled wake <id> that you set on 2026-12-15 (cron "7 9 * * 1-5",
America/Toronto). Due 2026-12-16T09:07-05:00, 12 s late. Next: 2026-12-17T09:07-05:00.

<prompt>
```

### To an offline session

A wake that comes due for a session with no connection starts a webhook wake,
with the launcher wake rules, but with these differences:

- **Handle.** A session wakes for its own wake whether or not it holds a handle.
  The wake is addressed to the session id, as a DM by id is.
- **Cooldown.** A due wake does not wait for the cooldown. The minimum period
  limits how often a session's wakes fire.
- **Item.** The wake body lists the wake as an item:
  `{"kind": "wake", "id": "<wake id>", "due_at": <epoch>}`. Message items have
  no `kind`; a receiver treats an item with no `kind` as a message. The prompt
  is not in the body. One POST carries the session's due wakes first, then its
  messages that a wake did not cover yet.
- **Reopen.** The body always has
  `"reopen": {"reason": "scheduled wake <id>", "by": "<session id>"}`. For a
  `done` session, hyperspace then reopens the session and resumes it. The wake
  credential already needs the `reopen` scope for DM reopens. A body with a
  wake item carries the wake's reopen, also when a DM in it asks to reopen.
- **Retries.** A wake that no POST accepted stays pending. The core tries it
  again after `cooldown_seconds` (at least one second), then with a doubled
  delay each time, up to six hours, until a POST is accepted or the session
  connects. The quick retries of a message wake (5, 30 and 120 s) come first.
- **New fire.** A fire that merges into an occurrence that a POST already
  woke makes the occurrence not woken again, so the session is woken for the
  new fire.

The resumed session connects, and the relay delivers the wake in its first turn
as above.

### Acknowledgement and missed fires

Delivery is at least once. A fire makes one _occurrence_ of the wake. The
occurrence stays until the session acks it.

- **One-shot.** The ack removes the wake.
- **Recurring.** At each fire, the core computes and stores the next fire time
  before it delivers the occurrence. If an occurrence is not acked when the
  next fire comes, the core does not make a second one. It adds one to the
  occurrence's `missed` count, and updates `due_at`. A session that was away
  for a week thus gets one daily wake with `missed: 6`, not seven.
- **Server down.** At start, the core fires each wake that came due while it was
  down, once, with `missed` set to the number of fires it skipped.

### Timer

One timer in the core holds the soonest fire time of all sessions, from a heap
that it builds from the store at start. When a wake comes due, the core nudges
the session as `_wake` does: the dispatch loops of its connections, else its
webhook. This timer replaces `_next_callback_timeout`. Fires have a precision of
about one second. There is no jitter: one server makes all the requests.

## Lifetime

- **Expiry.** A session with a wake whose next fire is in the future does not
  expire. After the last fire of its last wake, the session TTL counts from the
  later of that fire and `last_seen`. A recurring wake thus keeps its session
  until `wake_delete` or `until`.
- **Session moves.** `move_session` moves the wakes, as it moves callbacks now.
- **Done.** A done mark does not remove wakes. A done session that wants no
  more wakes deletes them first. The hyperspace plugin's `done` instructions
  say so.

## Store

The per-session JSON files of `lib/scheduler.py` stay. A wake file has:

```json
{
  "id": "<uuid4 hex>",
  "session_id": "<session key>",
  "created_at": 1765800000.0,
  "prompt": "…",
  "schedule": {"at": 1767000000.0} | {"cron": "7 9 * * 1-5"},
  "tz": "America/Toronto",
  "until": null,
  "next_at": 1765894020.0,
  "fires": 3,
  "pending": null | {"due_at": …, "missed": 0, "woken": false}
}
```

`pending` is the occurrence that is not acked yet. `woken` is true after a POST
was accepted for it. The core writes the file before it delivers or wakes, with
the same write-and-rename as now.

The server is stdlib only for this module. It uses `zoneinfo` and a small cron
parser of its own (5 fields, `*`, lists, ranges, steps; day-of-month and
day-of-week are combined with OR when both are restricted, as in Vixie cron).

## Limits

The account limit `callbacks` becomes `wakes`: wakes for each session. An
accounts file that still says `callbacks` is read as `wakes` for one release,
with a warning.

A new account setting, `min_wake_period_seconds` (a key of `[[account]]`,
default 3600, for the default account too), is the shortest gap that a cron may
have between two fires. The core finds a cron's shortest gap from its fires in
the 366 days from its first fire. It starts at the first fire, not at now: the
first fire of `* * 29 2 *` can be more than a year away.

`whoami` gives the limit as `wakes`, and as `callbacks` for one release.

## Protocol

New frames, with the `schedule` permission:

```python
class WakeCreate(TypedDict):
    """Reply: ``wake_created``."""

    type: Literal["wake_create"]
    req_id: ReqId
    session_id: str
    prompt: str
    at: NotRequired[float]  # epoch; the relay parses ISO 8601 and the zone
    delay_seconds: NotRequired[int]
    cron: NotRequired[str]
    tz: NotRequired[str]
    until: NotRequired[float]


class WakeList(TypedDict):
    """Reply: ``wake_list_result``."""

    type: Literal["wake_list"]
    req_id: ReqId
    session_id: str


class WakeDelete(TypedDict):
    """Reply: ``wake_deleted``."""

    type: Literal["wake_delete"]
    req_id: ReqId
    session_id: str
    id: str
```

The `schedule` frame does not get the new fields. An old server ignores fields
that it does not know, so a `schedule` frame with a `cron` would become a 300 s
test callback. An old server drops a frame type that it does not know, and the
relay reports the feature as not supported.

The `schedule` and `list` frames stay for one release, for old relays. The
server stores what they make as one-shot wakes with an empty prompt, and
delivers them with `WakeMeta`. Then they go, with `CallbackMeta`. A callback
file of the old store becomes such a wake when the server starts.

`session_moved` gets `wakes`, the number of wakes moved; `callbacks` stays, with
the same number, for one release.

Protocol: a minor version, for the new frames and `WakeMeta`.

## Hyperspace side

- Accept an item with `"kind": "wake"` in the wake body. Count it in `pending`
  as a message is counted.
- Reopen a done session for a wake's `reopen`, as for a DM's.

## Later

- **Streams.** In the pluggable events spec (a draft, not merged yet) the store becomes the `schedule::<session id>` stream, and the wake rules here
  move into the common wake code.
- **Scheduled DMs.** A wake for another session, or for a channel, made as a
  message with a send time.
- **Edit.** `wake_update`. For now, delete and create.

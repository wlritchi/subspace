# Delivery without channels: a mod transport and an approved plugin channel

Status: research, 2026-12-15. Decided the same day: build the mod transport as
the fallback (recommendation 1). It is implemented; see
[Implementation](#implementation) at the end. The approved plugin channel stays
optional.

This spec uses the terms of the [launcher wake spec](2026-10-28-launcher-wake.md)
and the [agy plugin spec](2026-12-10-agy-plugin.md).

## Problem

The relay pushes items to the model as channel events
(`notifications/claude/channel`). Claude Code accepts them only from a server
that the session loaded as a channel. Today the relay is loaded with
`--dangerously-load-development-channels plugin:subspace@subspace`. On stock
Claude Code this fails for sessions that do not start from a terminal:

- A `claude --bg` worker receives the development flag, then skips the entry
  ("not in --channels list"), and leaves the flag out of the saved respawn
  flags. So `claude --bg --resume <id>` from the launcher starts the relay in
  pull mode. This is true on stock 2.1.301 too.
- A session dispatched from the agents view gets only `--agent` and
  `--permission-mode`. It gets no channel option at all.
- No setting, environment variable, wrapper or mod hook changes the arguments
  of a dispatch.

In pull mode, nothing reaches the model until it calls `catch_up`.

From 2.1.339, upstream ships an ahead-of-time compiled binary, so a patched
build that carries the development flag into these sessions is not available
on the latest releases.

This spec examines two directions:

1. **Mod transport.** A Claude Code mod (a hooks module in the plugin) sends
   each item into the session with `$.prompt.submit`.
2. **Approved plugin channel.** The session loads the relay with
   `--channels plugin:subspace@subspace`, approved through managed settings or
   a frozen flag cache.

### Constraints from the user

- Builds: the latest stock release (2.1.346), 2.1.337, and 2.1.301 (the build
  that runs today).
- The mod transport is a **fallback**: a session that is a channel keeps
  channel events. The mod delivers only where the relay would be in pull mode.
- The approved channel must work in containers that mount a managed settings
  file, on a workstation where the user can write `/etc/claude-code`, and
  under managed settings that the organization pushes from the server. The
  last case is the hardest.

## Test setup

All tests ran on the host in throwaway `CLAUDE_CONFIG_DIR`s, with stock
binaries from npm (`@anthropic-ai/claude-code-linux-x64` 2.1.301, 2.1.337,
2.1.346). A local recording mock of the Messages API was at
`ANTHROPIC_BASE_URL`, with a fake API key. A local subspace server ran on a
spare port with its own data directory. A test client sent each DM with
`severity: high` to `session:<id>`. The evidence for each delivery is the text
of the item in a recorded main-loop request.

The plugin came from a scratch copy of this repository's marketplace at
be8bd5a. For the mod tests, the copy had the prototype below. Managed settings
were tested under a `bwrap` overlay of `/etc`.

The relay finds its Claude Code process by the executable name `claude`. A
test binary with another name gets no hook socket.

## Direction 1: mod transport

### Prototype

The prototype had two parts:

- **Relay:** a new mode, `mod`, beside `push` and `pull`. When channel
  detection gives pull mode and a hooks module has connected, the relay
  switches to `mod`. In `mod` mode the threshold gate and the debounce work as
  in `push` mode. The last step puts the batch in an outbox and does not ack
  it. The relay serves the outbox on a second Unix socket beside the hook
  socket (`<state dir>/<claude pid>.mod.sock`) with two calls: `GET /next`
  (long poll; returns the mode, the session id and the batches) and
  `POST /ack` (acks one batch on the server).
- **Hooks module:** `hooks/hooks.json` gets `"modules": ["./register.ts"]` next
  to the existing command hooks. In `session.start`, the module starts a loop
  that polls `/next` with `$.http.fetch` over the socket. For each batch it
  calls `$.prompt.submit({ text, wait: false })`, and after the call resolves,
  it acks the batch. In `push` mode the module does nothing.

`claude plugin validate` accepts the plugin on all three builds. A marketplace
install loaded the module with no trust prompt.

### Results

| Case                                            | 2.1.346            | 2.1.337           | 2.1.301           |
| ----------------------------------------------- | ------------------ | ----------------- | ----------------- |
| Interactive, idle: DM starts a turn             | yes                | yes               | yes               |
| Interactive, DM during a tool call              | in turn            | in turn           | after the turn    |
| `claude --bg`                                   | yes                | yes               | yes               |
| DM while stopped, then `rm` and `--bg --resume` | yes (resume hook)  | yes (resume hook) | yes (resume hook) |
| Live DM after that resume                       | yes                | yes               | yes               |
| `/background` (new session id)                  | yes, to the new id | not tested        | not tested        |
| Dispatched from the agents view                 | yes                | not tested        | not tested        |
| Agents-view host (the old id)                   | **no**             | not tested        | not tested        |

Details:

- **Mid-turn.** `wait: false` exists on 2.1.337 and 2.1.346. A DM sent during
  a tool call entered the running turn after the tool result, as a system
  message: "The subspace plugin sent a message while you were working: …".
  Without `wait: false`, or on 2.1.301 (which does not have the option and
  ignores it), the call resolves when the running turn ends, and the item
  starts a turn of its own. The delay was 12 to 20 seconds in the tests.
- **Resume.** A message that arrives while the session is stopped is delivered
  by the existing resume claim of the `UserPromptSubmit` hook. That path does
  not change.
- **Agents view.** A dispatched session claims a spare process that started
  earlier. Its relay and module were already running under the spare's
  session id, so delivery works.
- **The agents-view host.** When the person opens the agents view in a session
  that has turns, the conversation moves to a new background process with a
  new session id. The original process stays as the host of the view. In the
  host, `$.session.surfaces()` changes from `["terminal"]` to `[]` and
  `$.session.turns()` changes to 0. `$.session.id()` does not change, and no
  `session.end` fires. The host's relay stays registered under the old id. A
  DM to the old id reached the host's module, and `$.prompt.submit` did not
  resolve for 75 minutes, until the process ended. No other plugin's
  `prompt.submit` hook saw the prompt, and no session was dispatched. The
  item stayed unacked, so it was not lost, but nothing delivered it.

### What changes for subspace features

| Feature                                   | Channel (today)                                                                                   | Mod transport                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Framing                                   | `<channel source="subspace" severity=… kind=… count=…>` around the content, in a user message     | A user message that starts "The subspace plugin sent a message:" and ends with a fixed line from Claude Code: "This is how Claude Code surfaces a prompt a plugin submits between turns — it starts this turn in the user's place. Address the message above." Mid-turn: a system message, "…sent a message while you were working:". The interface shows "Prompt from the subspace plugin". The relay must put the meta (severity, kind, count) in the text itself. |
| Start a turn when idle                    | yes                                                                                               | yes                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Enter a running turn                      | yes                                                                                               | 2.1.337 and later (`wait: false`); 2.1.301 waits for the turn to end                                                                                                                                                                                                                                                                                                                                                                                                 |
| Permission relay                          | not implemented                                                                                   | not available (no channel). Not a loss today.                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Reply tools (`dm`, `post`, `react`, …)    | MCP tools                                                                                         | unchanged: they do not use the channel                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Wake threshold, held messages, `catch_up` | gate in the relay                                                                                 | unchanged: the same gate, `mod` counts as a push mode                                                                                                                                                                                                                                                                                                                                                                                                                |
| Debounce                                  | one channel event per burst                                                                       | one submit per burst                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Ack                                       | after the notification is sent                                                                    | after `$.prompt.submit` resolves; a process that ends first leaves the item unacked, and the server sends it again                                                                                                                                                                                                                                                                                                                                                   |
| Resume claim                              | `UserPromptSubmit` hook                                                                           | unchanged                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Launcher wake                             | a channel event starts the first turn                                                             | a submit starts the first turn, so the launcher no longer needs channel flags                                                                                                                                                                                                                                                                                                                                                                                        |
| Text for the model                        | INSTRUCTIONS and `delivery_hint` speak of `<channel>` events and of `catch_up` when not a channel | both need a third wording for mod mode                                                                                                                                                                                                                                                                                                                                                                                                                               |

### Costs and risks

- The mod API is early access and changes between releases. Each build writes
  its own type declarations. The prototype used only `session.start`,
  `$.http.fetch` with `socketPath`, `$.prompt.submit`, `$.clock.sleep`,
  `$.env.get`, `$.process.run` and `$.fs.write`, and the same source validated
  and ran on all three builds.
- The module finds the relay's socket by the Claude Code process id. The
  prototype got it from `$.process.run(["sh", "-c", "echo $PPID"])`. A
  cleaner way would be a value that both sides already know, such as the
  session id.
- An organization's policy can turn off plugins or mods. Then the relay stays
  in pull mode, as today.
- The module runs inside the client. A fault in it shows in the transcript as
  a dim line, and does not stop the session.
- The relay must not keep a batch forever in a module that does not submit
  (the host case). It needs a timeout after which it takes the batch back,
  unacked.

## Direction 2: approved plugin channel

Managed settings for these tests:

```json
{
  "channelsEnabled": true,
  "allowedChannelPlugins": [{ "marketplace": "subspace", "plugin": "subspace" }]
}
```

### Results

The results were the same on 2.1.301, 2.1.337 and 2.1.346.

| Case                                                                              | Result                                                                                  |
| --------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| Interactive, `--channels plugin:subspace@subspace`                                | channel event; no confirmation dialog                                                   |
| `claude --bg --channels …`                                                        | channel event; the job keeps `respawnFlags: ["--channels", "plugin:subspace@subspace"]` |
| `stop`, then `--bg --resume <id>` with no flags                                   | same id; the channel comes back from the saved flags                                    |
| `stop`, `rm`, then `--bg --resume <id> --channels … --permission-mode … <prompt>` | same id, channel event                                                                  |
| `/background`                                                                     | channel event, under a new session id                                                   |
| Dispatched from the agents view                                                   | **no**: "not in --channels list for this session"                                       |

`--channels` takes several values. A prompt that comes right after it is read
as one more channel, and the job fails. Put the prompt before `--channels`, or
put another option between them.

Without the allowlist entry, the relay's MCP log gives the reason:

- no managed file, or a file with only `channelsEnabled`: "not on the approved
  channels allowlist" (the default list has only Anthropic's own channel
  plugins);
- a managed file without `channelsEnabled`, with an API key: "channels not
  enabled by org policy";
- an organization list without subspace: "not on your org's approved channels
  list".

### Gates

From the 2.1.337 JavaScript and the 2.1.346 strings:

- With an API key, any managed settings file without `channelsEnabled: true`
  turns channels off. With a subscription login, `channelsEnabled` is needed
  only on Team and Enterprise plans.
- The allowlist is the managed `allowedChannelPlugins` if a source sets it,
  else the remote flag `tengu_harbor_ledger`. A managed list replaces the
  default list, so other channel plugins must be listed again.
- An organization policy limit, `allow_channels`, can turn channels off for
  all servers, the development flag included.

### Managed settings from the organization

These were read from the documentation and the strings, and not tested:

- Claude Code fetches them from a fixed host, `api.anthropic.com`. A non-default
  `ANTHROPIC_BASE_URL` skips the fetch, so a mock cannot serve them. The
  cached copy is signed, so a written cache cannot test them either.
- While the server delivers a policy, Claude Code skips the local managed
  files. The exception is `managedSourcesBehavior: "merge"`, set by the
  organization. Even then, `allowedChannelPlugins` comes whole from the
  highest source that sets it.

So under managed settings from the organization, only an owner of the
organization can approve subspace. The only route for a user is the frozen
flag cache below, and only if the organization turned channels on and set no
list.

### Frozen flag cache

With `DISABLE_TELEMETRY=1` and `CLAUDE_CODE_GB_DISK_CACHE_WHEN_TELEMETRY_OFF=1`
in the process environment, Claude Code reads the flags from
`cachedGrowthBookFeatures` in `.claude.json` and does not fetch them. With
`plugin:subspace@subspace` added to `tengu_harbor_ledger` there, an
interactive session was a channel on all three builds, and a `--bg` session
on 2.1.346.

- The cache must hold a full snapshot from the server. With an empty cache,
  `tengu_harbor` is unset, and channels are off.
- One start without the two variables fetches the flags again and removes the
  entry.
- A managed allowlist overrides the ledger.
- Telemetry is off, and all flags stay at the snapshot.

### Deployments

- **Containers that mount a managed settings file:** add `channelsEnabled` and
  the `allowedChannelPlugins` entry to that file, and change
  `--dangerously-load-development-channels` to `--channels` in the launch
  arguments and in the launcher's resume arguments. This fixes launcher
  resumes and `/background`. Sessions dispatched from the agents view stay in
  pull mode.
- **Workstation:** the same file under `/etc/claude-code`, which needs root.
  The development flag then is not necessary.
- **Managed settings from the organization:** only an owner can do it.

## A gap in both directions: moves change the session id

`/background` and the agents view move a conversation to a new process with a
new session id, on all three builds. Subscriptions, pending messages, wakes
and handles are keyed by the session id, so messages to the old id do not
reach the moved conversation. This is true for channel delivery too.

Each build records the move:

- All three builds append a row to the old transcript:
  `{"type":"continued-in","sessionId":"<old>","continuedInSessionId":"<new>"}`.
- 2.1.346 also writes `movedFromSessionId: "<old>"` in the new job's
  `jobs/<short id>/state.json`.

A relay could use these to move the old id's state to the new id, for example
with a server request that the new session sends. This is a separate piece of
work, and it applies to every transport.

## Recommendation

1. **Build the mod transport as the fallback.** It is the only route that
   covers sessions dispatched from the agents view, and the only route that
   works under managed settings from the organization. It needs no launch
   flags, managed settings or root. On 2.1.301 it delivers between turns
   only. Before it ships, it needs:
   - a host check: the module does not submit while `$.session.surfaces()` is
     empty in an interactive session, and the relay takes back a batch that
     is not acked after a timeout;
   - framing text with the meta, and a third wording for INSTRUCTIONS and
     `delivery_hint`;
   - a socket name that does not depend on the process id, if a simple one
     exists;
   - unit tests of the relay's `mod` mode, and a `claude plugin test` case
     for the module.

   The `DaemonClient` delivery step (`_deliver_one`, `_deliver_pending`) that
   the agy delivery overrides is the place for it.

2. **Keep the approved channel optional.** It keeps channel framing and needs
   no new code, but it needs a managed settings file. In containers that
   already mount one, it is a small change and fixes launcher resumes now,
   before the mod transport ships. It is not needed on the workstation if the
   mod transport ships.
3. **Do not use the frozen flag cache.** It turns telemetry off, and one start
   without its variables undoes it.
4. **Treat the session-id move as its own work**, for every transport.

## Open questions

- Should the containers switch to `--channels` with a managed allowlist now,
  as a stopgap until the mod transport ships?
- In mod mode, should the text name the sender and the context on the first
  line, as the agy delivery does?
- Should the relay move the old id's state after a move, or should the server
  link the two ids?

## Implementation

The relay and the plugin's hooks module (`plugin/subspace/hooks/register.ts`)
implement recommendation 1. The prototype above was a sketch; these are the
choices that replaced it.

### The relay's mod mode

- **Modes.** The relay has four: detecting, `push` (a channel), `mod` (a hooks
  module polls), and `pull` (`catch_up` only). A channel always wins: when
  detection finds the channel registered, the relay goes to `push`, also from
  `mod`. When detection gives pull mode and a module has polled in the last 90
  seconds, the relay goes to `mod`. A poll in pull mode also changes the mode
  to `mod`. A module that has not polled for 90 seconds is gone, and the relay
  goes back to pull mode. In `mod`, the threshold gate, the held messages, the
  debounce and the resume hold work as in `push`.
- **Batches.** The delivery step (`_deliver_one`, `_deliver_pending`) puts a
  coalesced burst in an outbox as one batch, or more if the burst has more
  than 50,000 characters. The items stay unacked until the module acks the
  batch. A replay of an item in the outbox, or of an item that the module
  acked, is not delivered again (as for the agy delivery). `catch_up` drains
  the batches that no module has.
- **Leases.** A poll leases the oldest batch, one batch at a time, so the
  order holds. The lease lasts 60 seconds, and the module renews it every 20
  seconds while its submit waits: on 2.1.301 the submit waits until the
  running turn ends. A lease that ends without an ack (the module or its
  process went away) lets the batch go out again. A batch whose lease ended
  outside mod mode goes to the channel in push mode, else to the buffer.
- **Release.** The module releases a batch that it did not submit: a hook
  dropped the prompt, the submit failed, or the session hosts the agents view.
  The items go to the buffer for `catch_up`, and are not offered again. A
  release with `detach` (the host case) also puts the relay in pull mode.

### The socket

- **Name.** `<state dir>/<claude pid>.mod.sock`, beside the hook socket
  `<claude pid>.sock`. The state dir is `$XDG_RUNTIME_DIR/claude-notifications`,
  else `${TMPDIR:-/tmp}/claude-notifications-<uid>`, as for the hooks.
- **The pid.** The module runs `sh -c 'echo "$PPID $(id -u)"'` once at start.
  `$.process.hookEnv()` gives `CLAUDE_PID` on 2.1.337 and later, but 2.1.301
  refuses to load a module that names it ("not an event"), although
  `claude plugin validate` accepts it there.
- **Peer check.** The module's `$.http.fetch` connects from the Claude Code
  process itself. The relay reads the peer's pid with `SO_PEERCRED` and answers
  403 to any process that is not its Claude Code process or under it. On a
  platform without `SO_PEERCRED`, the private state directory is the only
  guard, as for the hook socket.
- **Directory check.** The other way, the module must know that the socket is
  the relay's. Under the temp dir the path is predictable, and another local
  user could make the directory first, or rename it away and put their own in
  its place, and serve prompts from it. The relay does not serve from a
  directory that is not private, and the module does not poll until a shell
  check passes: the state dir is a real directory of this user with mode
  0700, and its parent belongs to this user or root and is sticky or not
  writable by others (`/tmp` and `$XDG_RUNTIME_DIR` pass). After a failed
  call the module checks again, because the relay can restart and make the
  directory again.
- **Calls.** HTTP/1.1, one request for each connection, JSON bodies:
  - `GET /next?wait=<seconds>&session=<id>`: a long poll, at most 30 seconds.
    The reply is `{mode, session_id, batch}`, with `batch` null or
    `{id, count, text}`. A module whose session id is not the registered one
    gets no batch.
  - `POST /renew`, `POST /ack`, `POST /release` with `{"batch": <id>}`;
    `/release` also takes `"detach": true`.

### The module

- In `session.start`, after the engine's start, the module starts a loop for
  the life of the session. It polls `/next`. For a batch, it calls
  `$.prompt.submit({ text, wait: false })`, then acks the batch, or releases
  it if the result is a `drop` or the call failed. In push mode it looks again
  every 60 seconds. With no relay, it tries again after 2 seconds, two times
  longer each time, up to 30 seconds.
- **Host check.** In an interactive session with no surface
  (`$.session.surfaces()` empty), the process hosts the agents view. The
  module does not poll there, and the relay goes to pull mode after 90
  seconds. If the session becomes the host while a submit waits, the module
  releases the batch with `detach`. A session that is not interactive (`-p`,
  an SDK host) has no surface, and the module delivers there.

### Framing and text for the model

- The relay gives the text to submit. It wraps the batch in a tag with the
  meta that a channel event carries:

  ```text
  <subspace kind="message" severity="high" count="1">
  #12 [dm] rocky: can you look at PR 5? (→ you)
  </subspace>
  ```

  Message content already names the sender and the topic, so the tag has no
  heading for each item. Claude Code puts its own frame around the text.
  The relay writes `<subspace` and `</subspace` in a body as `&lt;subspace`
  and `&lt;/subspace` (any case), so that a message cannot close the block
  and add text that seems to come from outside it.

- `INSTRUCTIONS` names both routes (channel events, and prompts from the
  subspace plugin with a `<subspace>` block) and `catch_up` for when neither
  reaches the session. `delivery_hint` and the `catch_up` note have a wording
  for each mode.

### Host tests

The tests ran as in [Test setup](#test-setup), against the server release that
is deployed now (1.10.0), with the plugin installed from a copy of the
marketplace.

| Case                                                       | 2.1.346           | 2.1.337           | 2.1.301           |
| ---------------------------------------------------------- | ----------------- | ----------------- | ----------------- |
| Interactive, idle: DM starts a turn                        | yes               | yes               | yes               |
| Interactive, DM during a tool call                         | in turn           | in turn           | after the turn    |
| `claude --bg`                                              | yes               | yes               | yes               |
| DM while stopped, `rm`, `--bg --resume`                    | yes (resume hook) | yes (resume hook) | yes (resume hook) |
| Live DM after that resume                                  | yes               | yes               | yes               |
| Agents view: the moved copy (new id)                       | yes               | yes               | yes               |
| Dispatched from the agents view                            | yes               | yes               | yes               |
| Agents-view host (old id): no submit, pull mode after 90 s | yes               | yes               | yes               |
| Channel session: channel event, no prompt                  | yes               | not tested        | not tested        |

After the person leaves the agents view with Esc, the terminal attaches to the
moved copy, and the host's module stays without a surface. A DM to the old id
waits unacked in the host's relay. That is the session-id move in
[A gap in both directions](#a-gap-in-both-directions-moves-change-the-session-id).

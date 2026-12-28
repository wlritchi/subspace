# Codex CLI plugin

Status: implemented. Date: 2026-12-15.

This spec uses the terms of the [identity spec](2026-10-10-identity.md), the
[launcher wake spec](2026-10-28-launcher-wake.md) and the
[agy plugin spec](2026-12-10-agy-plugin.md). The facts about Codex come from
the Codex documentation, the `openai/codex` source, and a spike with Codex CLI
0.177.4 (see "Spike results" at the end).

## Problem

A Codex CLI session must take part in subspace as a Claude Code session and an
agy session do. Messages, PR updates and callbacks must reach the agent with no
`catch_up` call.

Codex has no equivalent of the `claude/channel` MCP capability: it only logs
the notifications of an MCP server. But Codex runs its conversations in a
local app-server daemon, and any client of the daemon can start or steer a
turn. This spec uses that daemon for the push.

## Goals

- Deliver messages, PR events and callbacks to a Codex session while it is
  idle and while a turn runs, with no tool call by the agent.
- Use the same subspace server and protocol as the other relays. A Codex
  session is a subspace session like any other.
- Keep the rules of the relay: ack a message only when Codex has it, replay
  what is not acked, gate agent messages by the session's threshold.
- Wake a stopped Codex session through the launcher wake.

## Non-goals

- The launcher side: how Hyperspace starts and resumes Codex. That belongs to
  Hyperspace. This spec says only what subspace needs from it.
- Codex Cloud, the desktop app and `codex exec`.
- The `wake_on_agent_messages` and `agent_message_board` features of Codex.
  They are under development and off by default.

## What Codex gives

The spike verified these facts (Codex CLI 0.177.4):

- **The daemon.** By default an interactive `codex` TUI is a client of a shared
  app-server daemon, one for each user and `CODEX_HOME`. Conversations
  ("threads") run in the daemon, not in the TUI. The daemon listens on
  `$CODEX_HOME/app-server-control/app-server-control.sock`, with JSON-RPC over
  a WebSocket on the Unix socket. The socket has no token: the source makes
  the socket `0600` in a `0700` directory. A client sends `initialize`
  (`capabilities.experimentalApi: true` for the queue methods), then
  `initialized`.
- **`turn/start`.** On an idle loaded thread, it starts a turn, and the TUI
  that has the thread open shows the text as a user prompt and runs the turn.
  On a thread with a running turn, it steers that turn: the model gets the
  text after the next tool step, in the same turn. The source confirms this
  (`start_or_steer_turn`). The `UserPromptSubmit` hook runs with the text as
  `prompt`.
- **`thread/queue/add`.** On an idle loaded thread it starts a turn at once.
  The source says that it waits for the end of a running turn, and that on a
  thread that is not loaded it runs at the next resume.
  `codex queue --thread <id> --message <text> --resume` calls it, and with
  `--resume` loads the thread in the daemon and runs the turn with no TUI.
- **`thread/inject_items`.** It adds raw Responses items to the thread, and
  starts no turn. A developer-role message is not shown in the TUI, and the
  model gets it with the developer role at the next model call.
- **MCP.** The daemon starts one stdio process for each thread for each MCP
  server that negotiates an MCP protocol before 2026-07-28 (the relay's SDK
  does). Its parent process is the daemon. The process stops when the thread
  unloads: after `/new`, and about 60 s after the last client leaves. The
  environment is a whitelist (`HOME`, `PATH`, `USER`, `LANG`, `TERM` and a few
  more), plus `env` and the names in `env_vars`; it has no `CODEX_HOME` and no
  `PLUGIN_ROOT`. A relative `cwd` is relative to the plugin root. Each
  `tools/call` has `_meta.threadId` and `_meta.sessionId`.
- **Lazy start.** At the first start, the daemon starts the server with the
  thread and caches its tool list. After that, it starts the server only when
  something calls it. In the spike, the `SessionStart` hook's call started it.
- **Hooks.** `SessionStart` runs when the first prompt creates a thread
  (`source: startup`) and when the daemon loads a thread again
  (`source: resume`). `session_id` is the thread id. Hooks are children of the
  daemon, with `PLUGIN_ROOT` and `PLUGIN_DATA`. Their `TMUX_PANE` is the pane
  of the daemon, not of the TUI.
- **`mcp_tool` hooks.** A hook can be a call to a tool of an MCP server, with
  the hook input in the arguments:
  `{"type": "mcp_tool", "server": "subspace", "tool": "…", "input": {"session": "${session_id}"}}`.
  The call has `_meta.threadId`, and it needs no tool approval. A text result
  with `hookSpecificOutput.additionalContext` reaches the model.
- **Plugins.** Codex reads `.codex-plugin/plugin.json` before
  `.claude-plugin/plugin.json`. When the manifest names `mcpServers` and
  `hooks` files, Codex uses only those, not `.mcp.json` and
  `hooks/hooks.json`. A legacy `.mcp.json` gets no `${CLAUDE_PLUGIN_ROOT}`
  expansion, so the Claude Code file does not work in Codex. Codex has no
  plugin options.
- **Hook trust.** Codex runs a plugin's hooks only after the user reviews them
  in `/hooks`. The trust stores a hash of the hook and a hash of the whole
  plugin. A change to any file of the plugin, also a file that no hook uses,
  makes every hook of the plugin `modified`, and the hooks stop until the user
  reviews them again.

## Design

```
subspace server ──WebSocket──▶ relay (MCP server, one per thread, in the daemon)
                                 │  ▲
     turn/start (daemon socket) ─┘  │ mcp_tool hooks: SessionStart, claims
                                    │
                                 Codex app-server daemon ◀── TUI
```

The plugin's MCP server is the relay. The daemon starts one for each thread,
and it lives as long as the daemon has the thread loaded. It holds the
WebSocket to the subspace server, registers the session, and gives the
subspace tools. To deliver, it calls `turn/start` on its own thread through the
daemon socket.

### Layout

The Codex plugin is the existing plugin directory, `plugin/subspace`, as a
multi-provider plugin, as for agy.

```
plugin/subspace/
├── .claude-plugin/plugin.json      # Claude Code (unchanged)
├── .antigravity-plugin/plugin.json # agy (unchanged)
├── .codex-plugin/plugin.json       # Codex manifest
├── codex-mcp.json                  # Codex: the relay, with SUBSPACE_HARNESS=codex
├── bin/subspace-codex-setup        # Codex: adds the user-level hooks
├── mcp/subspace-relay.py           # one relay; the harness picks the delivery
└── lib/                            # shared; new: codex_daemon.py
```

`.codex-plugin/plugin.json` names `"mcpServers": "./codex-mcp.json"` and
`"hooks": {"hooks": {}}`. The plugin has no hooks (see "Hook trust"), but the
empty object is necessary: with no `hooks` key, Codex reads the Claude Code
`hooks/hooks.json`. `codex-mcp.json` runs the relay with
`"command": "uv"`, `"args": ["run", "-qs", "mcp/subspace-relay.py"]` and
`"cwd": "."`, sets `SUBSPACE_HARNESS=codex` in `env`, and forwards
`CODEX_HOME`, `XDG_CONFIG_HOME`, `SUBSPACE_WS_URL`, `SUBSPACE_TOKEN`,
`SUBSPACE_RELAY_LOG` and `SUBSPACE_HYPERSPACE_CLI` with `env_vars`. The relay
gets the environment of the daemon, not of the TUI: the daemon keeps the
environment that it started with. Thus the configuration files of the [relay
config files spec](2026-12-11-relay-config-files.md) are the way to set up a
remote server. The environment works only if it was set when the daemon
started.

Install:

```bash
codex plugin marketplace add wlritchi/subspace
codex plugin add subspace@subspace
python3 ~/.codex/plugins/cache/subspace/subspace/*/bin/subspace-codex-setup
```

Codex reads `.claude-plugin/marketplace.json`, so the repository needs no
second marketplace file. A marketplace install takes the plugin at the commit
that it fetched; `codex plugin marketplace upgrade` takes a new one.

The relay script gets a third delivery implementation, `CodexClient`, beside
the channel delivery and `AgyClient`. The tools, the WebSocket loop, the
threshold gate and the debounce stay common.

### Identity

The subspace session id of a Codex session is its **root thread id**. This is
the id that hooks get as `session_id`, that `codex resume <id>` and
`codex queue --thread <id>` take, and that the relay calls `turn/start` on.

- **Registration.** A `SessionStart` `mcp_tool` hook calls the relay's
  `codex_session_start` tool with `{"session": "${session_id}", "source":
  "${source}"}`. The call starts the relay if it is not running, and its
  `_meta.threadId` names the relay's thread. The relay registers that thread
  id if it is the `session` of the hook input.
- **Subagents.** A subagent thread has its own thread id and its own relay.
  Its hooks get the root's `session_id`, and no `SessionStart` runs for it.
  A model tool call of a subagent has `_meta.threadId` (the subagent thread)
  and `_meta.sessionId` (the root thread); a hook call has only
  `_meta.threadId`. If `_meta.threadId` is not the root id (the hook's
  `session`, or `_meta.sessionId`), the relay is the relay of a subagent
  thread: it does not register, pushes nothing, and its tools act for the
  root session, as subagent calls do in the agy relay.
- **Tool calls.** The relay uses `_meta.threadId` and `_meta.sessionId` of
  each call. If the relay has no registered thread yet (the hooks are not
  trusted), the first tool call of a root thread registers it.
- **Register frame.** The relay sends `harness: "codex"` in `register`.

### Delivery

The relay uses the level and threshold stamped by the server for each
agent message. PR events and scheduled wakes keep their usual push path.

#### Messages below the wake threshold

Only a relay under the daemon, registered for its own root thread, tries to
steer. After a burst it asks `thread/turns/list` for the newest turn with
`limit: 1` and `itemsView: "notLoaded"`. No conversation items are needed.
If the status is `inProgress`, the relay sends `turn/steer` with that turn's
id as `expectedTurnId`. The daemon checks the id at submission. An idle
thread, an unsupported method or a turn that ended during the lookup leaves
the messages available to hooks and `catch_up`. No timer retries the steer.

A hook can take messages during the lookup. The relay reserves only the
messages still held when it sends a chunk. Each chunk names the same turn.
Only a matching `turnId` in a successful reply confirms a chunk. On a lost
reply the relay cannot tell whether the daemon accepted the input, so a
later delivery can repeat it. A lost Subspace ack after confirmed delivery
retries the ack on reconnect. A session move discards the old relay's copies.

The held list stays separate from `turn/start` even when wakeable items
arrive in the same burst. Splitting a large batch or retrying a failed send
must never start a turn for a quiet chunk. Claude Code channel events,
`$.prompt.submit` and agy's `send-message` can all start work if the turn
ends during a send. Their relays use existing hooks for quiet messages.
A Claude channel can also include them in a single wakeable event.

#### Wakeable items

- **Push.** The relay calls `turn/start` with the text as one `text` input on
  its thread, through the daemon socket. This works when the session is idle
  and when a turn runs. A debounced burst is one call.
- **Ack.** The relay acks the items when `turn/start` returns a turn. From
  then on, the daemon has the text in its thread history.
- **Failure.** If the call fails, the relay keeps the items and tries again
  with backoff, as the agy relay does. After three failures in a row it holds
  the items for a claim (see "Fallback") until the next success.

The relay uses `turn/start`, not `thread/queue/add`: a queued item waits for
the end of a running turn, and a steer reaches the model at the next step.

**Text.** The TUI shows the text as a user prompt, and the model gets it in the
user role. So the text starts with a line that says where it comes from:
`subspace delivery: 2 items from the subspace server (agent messages, PR
events, callbacks), not from the user.` Each item then has a heading that
names the source and says that it is not from the user, `subspace message from
reviewer in #ops (msg:…, not from the user):`, and its content, with each line
quoted with `> `. The relay puts the sender, the channel and the kind on one
line, and the quotes keep a line of the content from looking like a heading.
A claim gives the same text as additional context.

**Numbered DMs.** A single ordinary DM now uses one heading, for example

```
subspace delivery: #147 DM from reviewer (not from the user):
> The checks passed. (→ you)
```

In a batch the same heading follows the batch lead, without the delivery
prefix. The relay recognizes the server's `#147 [dm] reviewer: ` prefix only
when the DM metadata agrees. It keeps the body and addressing marker quoted.
The global handle works with `react` and `message_status`. The relay still
uses the full id for retries and ACKs. Legacy messages, reactions and
unrecognized formats keep their original headings.

**Compaction.** Codex 0.177.4's remote v2 compactor selects user messages
from the input separately from the encrypted summary. See
`build_v2_compacted_history` and `select_retained_items` in
`codex-rs/core/src/compact_remote_v2.rs`. Ordinary prompts share a budget of
64,000 estimated tokens, newest first. The estimate charges one token per
four UTF-8 bytes, rounded up per text part. Shorter prompts can let older
messages fit. Compare the entire sequence through each compaction when
measuring savings.

Neither `turn/start` nor `turn/steer` offers a retention switch for user
text. Standalone `toolOutput` on `turn/start` skips the prompt hook and has
no equivalent on `turn/steer`. Experimental untrusted `additionalContext`
can accompany a short prompt, but replaces the thread's active input
context set, can truncate a long value and keeps the active set across
compactions. A plain hook's additional context carries developer authority.
Keep the body in the prompt until a transport can preserve delivery,
attribution and access to the original message.

The text could go in a developer-role `thread/inject_items` item, with a short
`turn/start` such as `subspace: 2 new items` to start the turn. The model then
gets the items with more authority than a user message, and the user does not
see them in the TUI. This spec does not use it for agent messages. It can be
an option for PR events and callbacks, which come from the server, not from
another agent.

**Hyperspace.** The `UserPromptSubmit` hook of the Hyperspace Codex plugin
sees each pushed text as a prompt. A prompt whose first line starts with
`subspace delivery: ` is a push, so that a push does not reopen a `done`
session as a prompt of the user does. This is the same requirement as for the
agy tmux nudge.

### The daemon and the embedded server

A TUI that starts with `--no-daemon`, with `-c` overrides that are not
trivial, or with `--dangerously-bypass-hook-trust` runs its own embedded
app-server, with no daemon socket. Its threads and their relays run in that
process.

A relay in an embedded server must not push through the daemon. `turn/start`
on a thread that the daemon has not loaded fails with `thread not found` and
loads nothing, so it cannot make two writers; but `thread/queue/add` and
`thread/resume` would load the thread in the daemon. So the relay pushes only
if the daemon is an ancestor of the relay process (the parent is `uv`, the
daemon is the grandparent). The daemon's pid is the `pid` field of the JSON in
`$CODEX_HOME/app-server-daemon/daemon.pid`. Else the relay uses the
fallback.

A pid file can outlive its daemon, and the pid can then belong to a different
process. So the relay compares the start time in the file with the start time
of the process that has the pid now:

- On Linux, the relay reads the parent pids and the start time from `/proc`.
  It compares `processIdentity.startTicks` with field 22 of
  `/proc/<pid>/stat`.
- With no `/proc` (macOS), the relay gets the parent pids from
  `ps -A -o pid= -o ppid=`. It compares `processStartTime` with
  `ps -p <pid> -o lstart=`. Codex writes `processStartTime` with this `ps`
  column on all Unix platforms. Its resolution is one second, and its format
  follows the locale. The relay gets `LANG`, `LC_ALL` and `TZ` from the
  daemon, so the texts are equal. If another locale variable changes the
  format, the check fails and the relay uses the fallback. The macOS
  `processIdentity` (`uniqueId`, `startSeconds`) needs `proc_pidinfo`, which
  the standard library does not have.

### Fallback: claims

With no push (an embedded server, or three failed sends in a row), the relay
holds the items for a claim, as the agy relay does. `UserPromptSubmit` and
`PostToolUse` `mcp_tool` hooks call the relay's `codex_claim` tool. The relay
returns the held items as `additionalContext` (at most about 30,000
characters, below the limit of 10,000 tokens for an `mcp_tool` hook) and acks
them at the next hook call or model tool call of the same thread, which shows
that the model call ran. `catch_up` works in all modes.

While pushes work, a claim takes only quiet messages. Wakeable items in
the debounce buffer stay there so the push can ack them immediately.

### Hold, ack and replay

The server does not change.

- **Relay start.** The relay starts with the thread or at the
  `SessionStart` call. It connects and registers when it knows the thread id,
  and the server sends it the unacked items. For wakeable items, a resume
  that starts with a prompt (the launcher's) gets them as a steer of that
  first turn; a resume with no prompt gets them as a new turn.
- **Headless wake.** A thread that `codex queue --resume` loaded stays loaded
  in the daemon, with its relay, until a TUI attaches and leaves it: no client
  leaves, so the unload timer does not start. Later wakeable items reach it
  as headless turns.
- **Thread unload.** When the daemon unloads the thread, it stops the relay,
  and the connection closes. Items stay unacked in the server. After the
  grace time, the wake rules apply.
- **Delivery is at least once,** as in the other relays: a crash between
  `turn/start` and the ack gives the items again on the next connection.

### Hook trust

The relay starts lazily and learns its thread id from the `SessionStart` hook.
With no trusted hook, a new thread gets no relay until the agent calls a
subspace tool, so no push reaches it.

Codex makes every plugin hook untrusted at each change of the plugin. A
marketplace install tracks `main`, so each plugin change would stop the hooks
until the user reviews them again. Two ways out:

1. **User-level hooks.** A setup command, `subspace-codex-setup`, writes the
   `mcp_tool` hooks to `$CODEX_HOME/hooks.json`, and the plugin has no hooks.
   The trust of a user-level hook has no plugin content hash, so the user
   reviews the hooks once. The hook definitions never change, because they
   only name the relay's tools.
2. **Plugin hooks** with a review after each plugin upgrade. The relay says in
   each tool result when it has no registered thread, so the agent can ask the
   user to review the hooks.

This spec takes the first way. The checks confirmed it: a user-level
`mcp_tool` hook reaches the plugin's server by its name, and the hooks stayed
trusted after a plugin upgrade that changed the version and the files. Codex
keys the trust of a user-level hook by its position in the file
(`<path>:session_start:0:1`), so the setup command appends its groups and
never inserts them before the user's own hooks.

The relay does not set `"required": true`. It makes the daemon start the
relay with each thread load, but nothing tells that relay its thread id, and
a required server that fails to start fails the thread.

### Tool approvals

Codex asks the user before each MCP tool call, unless the configuration
allows the tool. Hook calls need no approval. The README gives the setting
that allows the subspace tools
(`[plugins."subspace@subspace".mcp_servers.subspace]`).

### Wake

The launcher wake works for Codex sessions with `harness: "codex"` in the
`register` frame, as for agy.

**Resume.** Hyperspace owns the launcher. Codex gives it two ways:

- `codex queue --thread <id> --message <prompt> --resume` loads the thread in
  the daemon and runs the turn with no TUI. The relay starts with the
  `SessionStart` hook, registers, and steers the held items into that turn.
  The person can attach later with `codex resume <id>`.
- `codex resume <id>` in a tmux window, as for Claude Code and agy.

A `codex resume <id>` with no prompt loads the thread in the daemon, but runs
no `SessionStart` and starts no relay. The relay starts with the first turn:
a prompt of the person, or a `codex queue` turn of the launcher wake. Until
then the session is offline for the server, and the wake rules apply.

The launcher must not resume a thread that another app-server has loaded.

## Security

- **The daemon socket.** Each process of the user can start turns through it.
  The relay adds no new access: it is a process of the same user. The relay
  initializes the connection and uses `thread/turns/list`, `turn/steer`
  and `turn/start` on its own thread id.
- **User framing.** A pushed text reaches the model as a user message. A
  message from another agent thus has the authority of the user unless the
  model reads the first line. The first line of each block names the sender
  and says that it is not from the user. The threshold and the `max_severity`
  of the sender's account apply as before.
- **The relay environment.** The daemon does not give the relay its full
  environment. The relay reads the credential from the token file; it never
  writes it to the thread or to a log.
- **Hooks in the user configuration.** The setup command adds only `mcp_tool`
  hooks, which run no shell command.

## Check results

Codex CLI 0.177.4, a probe plugin from a local marketplace in the layout of
this repository, user-level hooks in `$CODEX_HOME/hooks.json`, one TUI in a
private tmux server, 2026-12-15.

| Check                                                             | Result                                                                                                                                                                                                           |
| ----------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `_meta.threadId` and the hook `session_id` for a subagent call    | The subagent thread had its own server process. Its tool call had `_meta.threadId` = subagent thread and `_meta.sessionId` = root thread. Its `PostToolUse` hook had the root's `session_id`. No `SessionStart`. |
| A user-level `mcp_tool` hook calls a plugin's MCP server by name  | Yes, with `"server": "probe"`, for `SessionStart`, `UserPromptSubmit` and `PostToolUse`.                                                                                                                         |
| A user-level hook stays trusted after a plugin upgrade            | Yes. A new version with changed files: the hooks ran with no review. The trust entries have `trusted_hash` only, keyed by position.                                                                              |
| `"required": true` starts the relay with each thread              | Yes, also at a resume with no prompt. But no thread id reaches it (not in `initialize`, not in the environment), and a failed required server fails the thread. Not used.                                        |
| `turn/start` on a thread in an embedded server                    | The daemon answered `thread not found` and loaded nothing. In the embedded server, the relay's ancestor was the `codex --no-daemon` process, not the daemon.                                                     |
| `codex plugin marketplace add` with the existing marketplace file | `codex plugin marketplace add wlritchi/subspace` read `.claude-plugin/marketplace.json` and listed `subspace@subspace`.                                                                                          |
| `SessionStart` for `codex resume <id>` with no prompt             | None. The thread loaded in the daemon with no relay. A `codex queue --thread <id>` turn then ran `SessionStart` (`source: resume`) and started the relay, and the TUI showed the turn.                           |

## Tests

- Unit: the parent check, from fixture `/proc` files or a fake `ps`, and a
  daemon pid file.
- Unit: the `codex_session_start` rules: a root thread registers, a subagent
  thread does not.
- Unit: `turn/start` success acks; failures retry and then hold for a claim.
- Unit: claim, ack at the next hook call; a claim with no next call keeps the
  items.
- Manual, Codex in tmux: idle delivery, delivery during a turn, `/new`, a quit
  and a `codex queue --resume` wake, an embedded server (`--no-daemon`).

## Manual test results

Codex CLI 0.177.4, the plugin from a local marketplace copy of this branch,
the hooks from the setup command, one TUI in a private tmux server, the
deployed server, 2026-12-15.

| Test                                      | Result                                                                                                                                                        |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Idle delivery                             | A DM showed in the TUI as a `subspace delivery:` prompt, and the model answered. The server counted it delivered.                                             |
| Delivery during a turn                    | A DM sent during a `sleep 40` tool step reached the model in the same turn.                                                                                   |
| `/new`                                    | The new thread started a new relay, which registered it; a DM to it arrived.                                                                                  |
| Quit, then `codex queue --resume` wake    | A DM sent while the thread was unloaded stayed pending. The wake started a relay, which steered the DM into the wake's turn 2 s later and acked it.           |
| Embedded server (`codex --no-daemon`)     | The relay found no daemon ancestor and pushed nothing; the DM stayed pending. The next prompt's claim gave it to the model, and the prompt after it acked it. |
| `default_tools_approval_mode = "approve"` | `get_session_id` ran with no approval prompt.                                                                                                                 |

The first run found two problems, which the implementation fixes: Codex read
the Claude Code `hooks/hooks.json` (hence the empty `hooks` object), and a
claim took the items of a resume from the push (hence no claims while pushes
work).

## Spike results

Codex CLI 0.177.4, one TUI in a private tmux server, connected to the shared
daemon, 2026-12-15. The probe plugin came from a local marketplace. It had a
`.codex-plugin/plugin.json` that named `codex-mcp.json` and `codex-hooks.json`,
and decoy `.mcp.json` and `hooks/hooks.json` files. Its stdio MCP server logged
its process, environment and requests. It could call the daemon socket on its
own thread after a delay. Command hooks logged their input and environment,
and a `SessionStart` `mcp_tool` hook called the server.

| Question                                          | Result                                                                                                                                                                                                                                |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Which files does Codex load from the plugin?      | Only the files that `.codex-plugin/plugin.json` names. The decoy MCP server never started, and `hooks/list` showed no decoy hook.                                                                                                     |
| What is the MCP server's process and environment? | A child of the daemon, one for each thread; `/new` started a new one, and the old one stopped. The environment was the whitelist plus `env`. `cwd` was the installed plugin root.                                                     |
| What does a tool call carry?                      | `_meta.threadId`, `_meta.sessionId` (both the thread id), `plugin_id`, and `x-codex-turn-metadata` with `turn_id`, `turn_trigger` and the model.                                                                                      |
| Does an `mcp_tool` hook work?                     | Yes. `SessionStart` called the tool with `${session_id}` and `${source}` expanded and `_meta.threadId` set, with no approval prompt. The model got the `additionalContext` of the result.                                             |
| `turn/start` from the relay on an idle thread     | The TUI showed the text as a user prompt and ran the turn. `UserPromptSubmit` got the text as `prompt`.                                                                                                                               |
| `turn/start` during a turn                        | The text reached the model after the running `sleep 45` tool step, in the same turn. The TUI showed it inline.                                                                                                                        |
| `thread/queue/add` on an idle thread              | It started a turn at once; the TUI showed a user prompt.                                                                                                                                                                              |
| Developer-role `thread/inject_items`              | Not shown in the TUI. At the next turn, the model had the text and named its role as developer.                                                                                                                                       |
| Wake with no TUI                                  | After `/quit`, the thread unloaded and its server stopped. `codex queue --thread <id> --message … --resume` loaded the thread, started a new server, ran `SessionStart` (`source: resume`) and its `mcp_tool` call, and ran the turn. |
| Lazy start                                        | The first server started when the TUI opened. Later servers started at the `SessionStart` hook's call.                                                                                                                                |
| Hook environment                                  | `PLUGIN_ROOT`, `PLUGIN_DATA`, `CLAUDE_PLUGIN_ROOT`, `CLAUDE_PLUGIN_DATA`; `TMUX_PANE` was the daemon's pane, not the TUI's.                                                                                                           |
| Hook trust after a plugin change                  | A change to the MCP server script only, and a reinstall, made all six hooks `modified`.                                                                                                                                               |

The spike used 9 short model turns.

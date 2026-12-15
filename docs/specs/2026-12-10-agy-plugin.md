# Antigravity CLI (agy) plugin

Status: draft. Date: 2026-12-10.

This spec uses the terms of the [identity spec](2026-10-10-identity.md) and the
[launcher wake spec](2026-10-28-launcher-wake.md). The facts about agy come
from a spike with agy 1.5.28 (see "Spike results" at the end).

## Problem

An Antigravity CLI (`agy`) session must take part in subspace as a Claude Code
session does. Messages, PR updates and callbacks must reach the agent with no
`catch_up` call, as in Claude Code's channel mode.

agy has no equivalent of the `claude/channel` MCP capability. Hyperspace's
launcher will run each agy session as a foreground TUI in tmux, because agy has
no background mode. Thus every agy session is an interactive TUI, and each TUI
is one agy process.

The first design was an agy plugin with a push "sidecar". The spike showed
that the CLI does not run sidecars (agy issue #2016): sidecars are a feature of
the Antigravity desktop app. This spec puts the push in the plugin's MCP server
instead.

## Goals

- Deliver messages, PR events and callbacks to an agy session while it is
  idle and while a turn runs, with no tool call by the agent.
- Use the same subspace server and protocol as the Claude Code relay. An agy
  session is a subspace session like any other.
- Keep the rules of the relay: ack a message only when the agent has it,
  replay what is not acked, gate agent messages by the session's threshold.
- Wake a stopped agy session through the launcher wake.

## Non-goals

- The launcher side: how hyperspace starts and resumes agy in tmux. That
  belongs to hyperspace.
- The Antigravity desktop app and the `agy remote-control` daemon.
- `agy acp` and `agy -p` sessions.
- Compaction hooks. agy has none (agy issue #1317).

## What agy gives

The spike verified these facts (agy 1.5.28):

- **`agentapi send-message <conversation_id> <text>`** puts a message into a
  conversation. If the conversation is idle, the message starts a turn. If a
  turn runs, agy holds the message until the next step boundary and the turn
  continues; it does not interrupt. The model gets a system message:
  `[Message] timestamp=… sender=system priority=MESSAGE_PRIORITY_HIGH content=<text>`.
  The TUI shows the reply, but not the message. `--as-user` works only from a
  sidecar.
- **The route.** `agentapi` needs `ANTIGRAVITY_LS_ADDRESS` and
  `ANTIGRAVITY_CSRF_TOKEN`: the address of the agy process's local server and
  its token. Only the shells of the agent's `run_command` get them. Hooks and
  MCP servers do not, and agy writes no discovery file (agy issue #1741). The
  token is the same for all conversations of one agy process. A new process has
  a new address and token.
- **Two writers.** A send through the server of process A to a conversation
  that process B has open makes A load the conversation and run a turn with no
  TUI. B shows nothing. So a send must go only through the process that holds
  the conversation.
- **Presence.** Each agy process holds an `flock` on
  `~/.gemini/antigravity-cli/presence/<conversation_id>.lock` for the
  conversation that it has open in the TUI. `/new` and `/resume` move the lock
  at once. Subagents take no lock. On btrfs, the device in `/proc/locks` is not
  the device that `stat` gives, so a lock is found by its inode only.
- **Hooks.** `SessionStart`, `PreInvocation`, `PostInvocation` and `Stop` hooks
  get `conversationId` and `rootConversationId` on stdin, and
  `ANTIGRAVITY_CONVERSATION_ID`, `PLUGIN_ROOT`, `PLUGIN_DATA` and `TMUX_PANE`
  in the environment. Their parent process is the agy process, and their
  working directory is the plugin root. `PreInvocation` runs before each model
  call, also between the steps of a turn and in a turn that a send started,
  and its `injectSteps` reach the model at that call. `SessionStart` runs at
  the first prompt of a new conversation (also after `/new`) and for each
  subagent; it does not run for `/resume` or `--conversation <id>`.
- **MCP.** agy starts one stdio process for each MCP server when the agy
  process starts, with `PLUGIN_ROOT`, `PLUGIN_DATA` and the environment of agy
  (`TMUX_PANE` too). Each `tools/call` has
  `_meta["antigravity.google/conversation_id"]` and
  `_meta["antigravity.google/root_conversation_id"]`. How the model gets the
  tools, and when, is in [The tools](#the-tools).
- **Install.** `agy plugin install <dir>` copies the plugin to
  `~/.gemini/config/plugins/<dir name>/`. Its data directory is
  `~/.gemini/antigravity-cli/plugin_data/<dir name>/`.
- **Sandbox.** A `run_command` in agy's terminal sandbox can connect to a Unix
  socket in the plugin's data directory
  (`~/.gemini/antigravity-cli/plugin_data/<plugin>/`). It cannot connect to a
  loopback TCP port.

## Design

```
subspace server ──WebSocket──▶ relay (MCP server, one per agy process)
                                 │  ▲
         agentapi send-message ──┘  │ Unix socket: route, claim, state
         (route from the agent)     │
                                 hooks (PreInvocation, PreToolUse)
                                 subspace-agy-connect (agent run_command)
```

The plugin's MCP server is the relay. It lives as long as the agy process, as
the Claude Code relay lives as long as the Claude Code process. It holds the
WebSocket to the subspace server, registers the session, and gives the
subspace tools. It delivers in two ways:

- **Send.** When the relay has a route, it calls `agentapi send-message`. This
  works when the session is idle and when a turn runs.
- **Claim.** When it has no route, it holds the items. The `PreInvocation` hook
  claims them before the next model call and returns them as `injectSteps`.

The agent gets the route for the relay: once for each agy process, a short
command, `subspace-agy-connect`, gives the relay the address and token from
its environment.

### Layout

The agy plugin is the existing plugin directory, `plugin/subspace`, as a
multi-provider plugin. The two harnesses share `lib/` and the relay script.

```
plugin/subspace/
├── .claude-plugin/plugin.json      # Claude Code (unchanged)
├── .mcp.json                       # Claude Code (unchanged)
├── hooks/hooks.json                # Claude Code (unchanged)
├── .antigravity-plugin/plugin.json # agy manifest
├── mcp_config.json                 # agy: the relay, with SUBSPACE_HARNESS=agy
├── hooks.json                      # agy: PreInvocation, Stop, PreToolUse
├── hooks/agy-*.py                  # agy hook scripts
├── bin/subspace-agy-connect        # gives the route to the relay
├── mcp/subspace-relay.py           # one relay; the harness picks the delivery
└── lib/                            # shared; new: agy_state.py
```

agy reads `.antigravity-plugin/plugin.json`, `mcp_config.json` and the root
`hooks.json`. It ignores `.mcp.json` and `hooks/hooks.json`. Claude Code
ignores the agy files. `agy plugin validate` warns about the Claude Code
files; that is expected for a multi-provider plugin.

The user installs the plugin from a checkout:
`agy plugin install <checkout>/plugin/subspace`. agy copies the directory, so
an update is a new install. Install from a repository URL is a later step; the
spike did not check if agy can install a subdirectory.

`mcp_config.json` runs the relay with `uv run -qs` and sets
`SUBSPACE_HARNESS=agy`. It declares no `variables`: a server with `variables`
keeps the whole plugin off until the user fills them in, also if they are only
optional. The credential steps of the
[relay credentials spec](2026-11-11-relay-credentials.md) apply, so a relay and
a server on one machine need no setup. For a remote server, the user writes
`~/.config/subspace/config.toml` and `~/.config/subspace/token` (see
[2026-12-11-relay-config-files.md](2026-12-11-relay-config-files.md)), or sets
`SUBSPACE_WS_URL` and `SUBSPACE_TOKEN` in the environment that agy starts in;
the relay gets the environment of agy.

The relay script gets a delivery interface with two implementations: the
channel delivery of today, and the agy delivery of this spec. The tools, the
WebSocket loop, the threshold gate and the debounce stay common.

### Identity

The subspace session id of an agy session is its **root conversation id**.
This is the id that hooks get, that names the presence lock, and that
`agy --conversation <id>` resumes. The session needs no handle.

- **The agy process.** The relay walks its parent chain to the first process
  whose executable is agy. A hook's parent is the agy process. The relay
  listens on `<plugin data>/relay-<agy pid>.sock` (mode `0600`, in a
  directory with mode `0700`), and the hooks find the socket by their parent
  pid. agy makes the data directory with the umask (usually mode `0755`), so
  the relay, the hooks and the connect script set mode `0700` on it if it is a
  directory of this user (not a symlink) that no other user can write. A
  directory that others can write can already hold their sockets, so it stays
  refused.
- **The registered conversation.** It is the conversation whose presence lock
  the agy process holds. The relay reads `/proc/locks`, and finds the lock
  file in the presence directory by its inode (for macOS, see "macOS"). Each
  `PreInvocation` hook contact starts a lock check at once, so that the relay need not wait for its
  next poll. The plugin has no `SessionStart` hook: `PreInvocation` runs right
  after it, with the same ids. The relay registers an id only from the lock.
  This keeps out the conversations of subagents and
  `/swarm` workers, which have no lock.
- **A change of conversation.** `/new` or `/resume` in the TUI moves the lock,
  and no hook runs until the next prompt.
  The relay checks the lock every 5 s and at each hook contact. On a change it
  registers the new id, with the same rules as the Claude Code relay after
  `/resume`: it discards the local buffers of the earlier session, whose items
  stay unacked in the core, and it drops each `notify` with the earlier
  `session_id`.
- **Tool calls.** The relay uses `root_conversation_id` from `_meta`. A
  subagent's call thus acts as its root session. If the root id is not the
  registered id (a call that races a change), the relay checks the lock first.
- **Register frame.** The relay sends `harness: "agy"` in `register` (see
  "Wake").

### The route

`subspace-agy-connect` is a small stdlib script. The agent runs it with
`run_command`, inside the terminal sandbox. It reads `ANTIGRAVITY_LS_ADDRESS`
and `ANTIGRAVITY_CSRF_TOKEN`, and sends them to each `relay-*.sock` in the
plugin data directory, because the script cannot rely on process ids inside
the sandbox. The data directory has the name of the plugin root, which is the
parent of the script's directory. It prints one line: `connected`, or why no
relay took the route.
It never prints the token. A relay that refuses a route forgets it.

A relay takes the route only if both checks pass:

1. The port of the address is a listening socket of the relay's own agy
   process (`/proc/net/tcp`, `/proc/net/tcp6` and `/proc/<agy pid>/fd`; on
   macOS, `lsof`). This check prevents the two-writer case.
2. `agentapi get-conversation-metadata <registered id>` with the route
   succeeds: exit status 0 and JSON with no `error`. (A bad token gives exit
   status 0 and an `error`.) This check proves the token.

The relay keeps the route in memory only. It never logs it or writes it to a
file. The route is valid for the life of the agy process, which is also the
life of the relay, so one connect is enough for each process.

**How the agent learns to connect.** The `PreInvocation` hook asks the relay
for its state. If the relay has no route, and has not asked in this process,
the hook injects one system message:

> Run `<plugin root>/bin/subspace-agy-connect` once with run_command. It lets
> subspace messages reach this session while it is idle. Then continue with
> your task.

The relay asks again at most every 30 minutes while it has no route. A
`PreToolUse` hook (matcher `run_command`) returns `{"decision": "allow"}` for
that exact command line, so the command needs no approval in modes that would
ask. For each other command it writes nothing: agy reads an empty object `{}`
as a deny.

### Delivery

The relay keeps the threshold gate, the held list for `catch_up`, and the
debounce of the Claude Code relay. Only the last step changes: where the
Claude Code relay sends a channel notification, the agy relay sends or holds.

- **With a route:** the relay calls `agentapi send-message <session> <text>`
  through the agy executable of its own process (`/proc/<agy pid>/exe`; on
  macOS, the path that libproc gives).
  Before each send it checks that its agy process still holds the presence
  lock of the session. If the lock check fails, it holds the items for a
  claim. A debounced burst is one send.
- **With no route:** the relay holds the items. The next `PreInvocation` hook
  claims them.

The relay does not need to know if a turn runs: a send during a turn waits for
the next step boundary. A send into a conversation that has no steps yet (just
after `/new`) adds the message, but starts no turn: the model gets it with the
first prompt. A send uses no `--as-user`: that is for sidecars only,
and a system message tells the model that the text is not from the user.

**Text.** agy shows the sender of a sent message as `system`. So the text
starts with a line that names the source:
`subspace message from reviewer in #ops (msg:…):`, then the content. A batch
has one such block for each item. A claim uses the same text in one
`systemMessage` step.

**Claim.** The `PreInvocation` hook connects to the relay and sends
`claim` with the hook's `conversationId`. If the id is the conversation whose
presence lock the agy process holds, the relay answers with the items that it
holds for delivery: PR events, callbacks, and the messages that pass the
threshold. Messages under the threshold stay held for `catch_up`. The hook
writes the items as one plain `systemMessage` in `injectSteps`, then sends
`done`, and the relay acks them. If the hook ends before `done`, the items
stay unacked and the next claim gets them again. This is the protocol of the
Claude Code `UserPromptSubmit` claim, at each model call instead of at the
first prompt. A hook for another conversation (a subagent) gets nothing.
The claim also has the hook's `invocationNum`, so that the relay knows a turn
start (see [The tools](#the-tools)).

The hook output has no other fields. agy drops the whole output when a field
has a type that it does not expect (a string in `metadata.user_markdown` made
agy 1.5.28 panic in the hook caller), and the relay then acks items that the
model never got. The TUI of agy 1.5.28 does not show `user_markdown` anyway.

**Timing of a claim.** A claim delays the model call, so a later claim does
not wait: the relay answers at once. The first claim of a session can come
before the relay has connected, for example at a launcher resume with `-i`,
where the first model call starts about one second after agy. So the first
claim of each session waits up to 5 s for the connection and for the server's
delivery pass (`whoami`). While the agy process is younger than 30 s, the hook
also waits up to 10 s for the relay's socket to appear. After that, a hook that
finds no socket returns at once.

**The user does not see a sent message.** The TUI shows the agent's reply to
a sent message, but not the message itself, and `--title` shows nothing. For
a send, the agent's reply is the only sign.

### Hold, ack and replay

The core does not change. It keeps each item unacked until the relay acks it,
and sends the unacked items again on each new connection.

- **Ack.** The relay acks an item after `send-message` exits with success and
  its JSON has no `error`, after a claim's `done`, or when `catch_up` returns
  it. As in the Claude Code relay, a crash between the delivery and the ack
  gives the item again on the next connection: delivery is at least once.
- **Send fails.** If `send-message` fails, the relay keeps the items and tries
  again with backoff. After three failures in a row it drops the route and
  holds the items for a claim. The next `PreInvocation` then asks for a new
  connect.
- **Relay start.** A new relay has no route, so it holds all items until a
  claim or a connect. Nothing goes out before the agent has a turn. This takes
  the place of the resume hold, the resume mark and the `UserPromptSubmit`
  claim of the Claude Code relay: `PreInvocation` runs before the first model
  call of every turn, also the first turn after a resume.
- **Injected text stays.** `injectSteps` stay in the conversation history. A
  claim injects only new items, so the history gets each item once.
- **agy process exit.** The relay stops and its connection closes. The items
  stay unacked in the core. After the grace time, the wake rules apply.

### Wake

The launcher wake works for agy sessions with three changes.

**Harness.** The relay sends `harness: "agy"` in `register`. The core keeps
the harness of each session (default `claude-code`), puts it in the wake body
as `harness`, and replaces `{harness}` in the account webhook's `url`. A
register with no valid `harness` keeps the session's harness, so that a
gateway client of an agy session does not change it. The Claude Code relay
sends `harness: "claude-code"`.

```toml
[[account.webhook]]
url = "https://hyperspace.example/v1/wake/{harness}"
key_file = "/etc/subspace-keys/hyperspace"
```

An old server ignores the new `register` field, so the plugin works with the
deployed server. Until the server supports `{harness}`, an agy session's wake
goes to the URL as written. Protocol: `harness` in `register` and in the wake
body are minor additions.

**Resume.** Hyperspace owns the launcher. Subspace depends on this:

- The launcher resumes with `agy --conversation <id>` in a tmux window, with
  the status prompt and the suffix of the launcher wake spec as the first
  prompt (`-i`). The conversation id must not change on a resume.
- The launcher does not start agy for a conversation whose presence lock
  another process holds. A second process would be a second writer.

**Delivery at resume.** The first prompt starts a turn. Its first
`PreInvocation` claims the held items, as above. A resume with no prompt (a
person runs `agy --conversation <id>`) gets the items at the first turn that
the person starts, or through the tmux fallback below.

The rules for grace, cooldown, covered messages and done sessions do not
change.

### The Hyperspace agy plugin

The Hyperspace agy plugin runs in the same agy processes, and it also has a
`PreInvocation` hook. At the first turn of a resumed agy process on a host
that does not hold the Hyperspace lease of the session, its hook stops the
turn: it returns an `errorMessage` step with `terminationBehavior: terminate`,
and the model gets no call.

These facts were measured with agy 1.5.22 on 2026-12-11, with two probe
plugins in a private agy home:

- agy runs the `PreInvocation` hooks of the plugins in the order of the plugin
  names, not in the order of the installs. `pa` ran before `pb` in 7 of 7
  processes. `hyperspace` ran before `subspace` in 3 of 3 processes, also
  when `subspace` was installed first.
- When a `PreInvocation` hook stops the turn, agy does not run the
  `PreInvocation` hooks of the plugins that come after it. `Stop` runs for all
  plugins, with `terminationReason` `TERMINAL_CUSTOM_HOOK`. `PostInvocation`
  does not run: it runs only after a model call.
- The `injectSteps` of the hooks that ran before the stop stay in the
  transcript, before the error step. At the next turn of the conversation, the
  model got them.

Thus, when the Hyperspace hook stops a turn, the subspace claim does not run,
and the relay acks nothing. The items wait for the next claim.

If the order changes (a later agy changes it, or a plugin whose name comes
after `subspace` stops turns), the claim can run before the stop. The relay
then acks items at `done` that the model did not get in that turn. In the
same agy process, the model gets them at the next turn, from the transcript.
But after a stop for the lease, the session continues on the host that holds
the lease, and its conversation does not have the items. Then the relay must
ack a claim at the next `PostInvocation`, not at `done`. After a `Stop` with
`TERMINAL_CUSTOM_HOOK` and no `PostInvocation`, the relay keeps the items
unacked, and does not inject them again, because they are in the transcript.

### The tools

Three gates kept an agy agent that `hyperspace launch` started from the
subspace tools, while it got the messages (checked with agy 1.5.30 and
Gemini 4 Neon, 2026-12-15):

- **The first turn has no MCP tools.** agy fixes the tool list of a turn when
  the turn starts, before the `PreInvocation` hooks. For `agy -i <prompt>`, it
  starts the plugin MCP servers about 1.7 s after the process starts (after
  the sign-in), and creates the conversation about 80 ms later. The relay
  answered `tools/list` some 0.3 s after its start, so the whole first turn had
  no subspace tools and no `call_mcp_tool`. A hook that waited for the
  `tools/list` before the first model call did not change that. The relay
  cannot start in 80 ms, so the fix is in agy; until then the plugin works
  around it. When a later call gets the tools is not regular. A turn that a
  send starts in the idle conversation (`agentapi send-message`, or a
  subagent's message) had them each time. A turn that a `schedule` timer
  started sometimes did not: in two sessions that `hyperspace launch` started,
  the agent got the tools only when a DM came.
- **Lazy tools.** agy gives the model an MCP tool directly only if the server
  sets `_meta["antigravity/alwaysLoad"]: true` on it in `tools/list` (it then
  shows as `mcp_subspace_subspace_<tool>`). Each other tool is only a name in
  the `<mcp_servers>` section of the system prompt, with a schema file in
  `~/.gemini/antigravity-cli/mcp/subspace_subspace/`, and the model calls it
  through `call_mcp_tool`. Gemini 4 Neon often missed them: it looked for
  `register_agent` in its tool list and said that the server had no tools.
- **Approval.** agy asks before each MCP tool call that no
  `permissions.allow` rule covers. A session in tmux that nobody watches waits
  at the prompt with no limit (a subagent's prompt times out after 60 s).

The plugin does this:

- For agy, the relay sets `antigravity/alwaysLoad` on the tools that an agent
  needs to talk: `get_session_id`, `register_agent`, `unregister_agent`,
  `list_agents`, `set_availability`, `dm`, `post`, `react`, `catch_up` and
  `message_status`. The others (PR subscriptions, channels, schedules) stay
  lazy, to keep the prompt small. The server instructions say how to call a
  lazy tool.
- The relay notes the time of the first `tools/list`. At the first claim with
  `invocationNum` 0 for the session, if `tools/list` came less than 10 s
  before, or has not come, the reply has `ask_new_turn`. The hook then injects
  a system message: the subspace tools can be missing in this turn; if one is
  needed, do the rest of the work and end the turn, and the plugin starts a new
  turn. The relay asks this once in each process. A user who sends the first
  prompt within 10 s of the start gets the message although the tools are
  there; it is phrased for that case.
- A `Stop` hook sends `stop` with the `conversationId` to the relay. If a
  claim asked for a new turn, and no tool call of the main conversation has
  come since (that call shows that it has the tools), the relay waits 2 s.
  If no claim came in that time (no other turn started), it sends
  `subspace: the subspace tools … are in your tool list from this turn on.
  Continue with your task.` with `agentapi send-message`. That starts a turn,
  which has the tools. The send needs the route, so the connect must come
  first; the connect request comes in the same claim. The relay sends this
  once.
- The plugin does not approve its own tools. The user adds
  `mcp(subspace_subspace/*)` to `permissions.allow` in
  `~/.gemini/antigravity-cli/settings.json` (the README says so), as for
  `mcp__plugin_subspace_subspace` in Claude Code and the approval mode in
  Codex.

### macOS

macOS has no `/proc`. `agy_state` uses `/proc` if it exists, and else these
sources. The design is the same; only the source of each fact changes.

| Fact                      | Linux                                    | macOS                                                               |
| ------------------------- | ---------------------------------------- | ------------------------------------------------------------------- |
| The agy process           | `/proc/<pid>/status`, `exe`, `comm`      | `ps -A -o pid= -o ppid= -o comm=`: the name of the command is `agy` |
| Its age (for the hook)    | `/proc/<pid>/stat`, `/proc/uptime`       | `ps -o etime= -p <pid>`                                             |
| Its executable (agentapi) | `/proc/<pid>/exe`                        | `proc_pidpath` from libproc (ctypes)                                |
| Its listening ports       | `/proc/<pid>/fd`, `/proc/<pid>/net/tcp*` | `lsof -a -p <pid> -iTCP -sTCP:LISTEN -F n`                          |
| Its presence lock         | `/proc/locks`, by inode                  | open files from `lsof -p <pid> -F i`, and `fcntl(F_GETLK)`          |

**The presence lock.** macOS cannot tell which process holds an flock:
`F_GETLK` sees an flock, but gives -1 as its owner. So a presence file counts
for the agy process if both are true:

1. The agy process has the file open (`lsof`, matched by inode).
2. `F_GETLK` finds a lock on the file whose owner is -1 or the agy process.
   `F_GETLK` only asks, so it cannot stop agy from taking the lock.

A second agy process can open a conversation that another process has open.
agy 1.5.30 on Linux then shows "Conversation already open", does not take the
lock, and keeps no presence file open, also after the first process exits. So
the second relay finds no lock, as on Linux. The check is weaker than on Linux
only if a later agy keeps a presence file open with no lock while another
process holds the lock. Then both relays could send into the conversation.

**Fail closed.** If `ps`, `lsof` or libproc fails, the relay finds no agy
process, no lock or no port. It then takes no route and sends nothing: items
wait for a claim. The `PreInvocation` hook waits long (10 s) for the relay
socket only while it knows that agy started less than 30 s ago. If the age is
not known, it connects only to a socket that exists, with the short wait.

**Cost.** Each lock check runs `lsof` (every 5 s, at each claim and before
each send), and each model call runs one `ps` in the hook. These run in a
subprocess with a 5 s timeout.

**Not tested on a Mac.** The macOS code was written and unit-tested on Linux,
with fake `ps` and `lsof` output and a fake `fcntl`. The `lsof` parsing was
also checked against a real `lsof` on Linux. Not verified: the name of the agy
command in `ps` on macOS, the presence lock and its flock on macOS, the
`F_GETLK` result for an flock on macOS, `proc_pidpath`, and the Unix socket
from agy's terminal sandbox on macOS.

## Fallbacks

The design depends on agy behavior that has no documentation. If a part does
not work, these take its place.

- **The agent does not run the connect.** A model can refuse, or a policy can
  block the command. Claims still deliver at each turn, and `catch_up` works.
  An idle session gets nothing until its next turn. The tmux fallback closes
  that gap.
- **tmux nudge.** If the relay's environment has `TMUX_PANE` and
  `SUBSPACE_AGY_TMUX_NUDGE=1` (the launcher sets it), the relay types one line
  into its pane with `tmux send-keys` when it holds items and the session is
  idle: `subspace: 2 new messages`. The line starts a turn, and the claim
  delivers. The relay knows that the session is idle from the hooks: a `Stop`
  with no `PreInvocation` after it. The line can mix with text that a person
  types, so it is only for launcher-run sessions. The nudge is not
  implemented. A typed line is a `USER_INPUT` step, and the Hyperspace agy
  plugin takes a `USER_INPUT` step at the start of a turn as a prompt of the
  user, which reopens a `done` session. Thus the line must have a fixed form
  that Hyperspace can match (the prefix `subspace: `), and Hyperspace must
  know that form before the nudge ships, as its Claude Code adapter knows the
  channel events.
- **`send-message` changes.** If a later agy interrupts a turn on a send, the
  relay sends only when the session is idle (as above), and holds items for
  claims while a turn runs.
- **No route at all.** The "Concord" pattern (agy issue #2300):
  `subspace-agy-connect --wait` runs as a background `run_command`. It exits
  when the relay holds items, the exit wakes agy, the claim delivers, and the
  agent starts the wait again. The agent must restart the wait each time.
- **No `_meta` conversation id.** The relay uses the presence lock alone.
- **Pull only.** agy connects to the gateway's Streamable HTTP MCP endpoint
  with an `ssp_` credential, with no local relay. The agent calls `catch_up`.
  This works today, also for agy on a host without a relay.

If agy gives the route to hooks (agy issue #1741), the `PreInvocation` hook
gives it to the relay, and the connect step goes away. If the CLI gets
sidecars (agy issue #2016), a sidecar can be reconsidered.

## Security

- **The route.** The token gives access to the agy process's local server: it
  can start turns and read conversations. agy 1.5.27 and later block sign-in,
  plan and data deletion actions for shells. The relay keeps the token in
  memory, and the connect script sends it only to relay sockets of this user,
  in a directory with mode `0700`.
- **System framing.** agy tells the model that a sent message is important
  system information. A message from another agent thus has more weight than
  in a Claude Code channel event. The first line of each block names the
  sender and says that it is an agent message. The threshold and the
  `max_severity` of the sender's account apply as before.
- **Route host.** The relay takes a route only with a loopback host
  (`localhost`, `127.0.0.1`, `[::1]`), because agentapi sends the token to
  that host.
- **Message text in argv.** `send-message` takes the text as an argument, so
  while a send runs, another local user can read the text in the process list
  (unless `/proc` has `hidepid`). The token is in the environment, which only
  this user can read.
- **The hook socket.** The `PreInvocation` hook connects only if the plugin
  data directory is private to this user: text from the socket goes into the
  model call.
- **Auto-approve.** The `PreToolUse` hook approves only the exact connect
  command line, not a prefix. It gives no decision for other commands.
- **`{harness}` in the webhook URL.** The client names the harness, so the
  core accepts `{harness}` only in the path or query, and a harness starts
  with a letter or a digit (no `.` or `..` path segment).

## Checks before implementation

The spike did not cover these. They were checked with agy 1.5.28 on
2026-12-10, with a probe plugin (hooks, a stdio MCP server, the connect script)
in a private tmux server, in auto mode with Gemini 4 Neon (11 model turns).

| Check                                                      | Result                                                                                                                                                                                                                                                                             |
| ---------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. `SessionStart` for resume, `/resume`, `/new`, subagents | Runs at the first prompt of a new conversation and of `/new`, and for each subagent (its own `conversationId`, the parent's `rootConversationId`). Not for `--conversation` or `/resume`. `/new` and `/resume` move the presence lock at once, with no hook. `/swarm` not checked. |
| 2. `--conversation <id> -i <prompt>`                       | The id stays. The prompt's `PreInvocation` runs (`invocationNum` 0).                                                                                                                                                                                                               |
| 3. Connect from the plugin root, in the sandbox            | Works from the installed copy. Gemini 4 Neon ran it at once when an injected system message asked.                                                                                                                                                                                 |
| 4. `PreToolUse` approval                                   | The output is `{"decision": "allow"}` (there is no `auto_approve`). An output of `{}` denies the tool call; no output leaves the normal flow. In auto mode the connect needs no approval.                                                                                          |
| 5. `TMUX_PANE`                                             | In the environment of the MCP server and of the hooks.                                                                                                                                                                                                                             |
| 6. A send during a prompt                                  | During `ask_question`: the question stays, and the model gets the message after the answer, in the same turn. A tool approval prompt did not come up in auto mode, so it was not checked.                                                                                          |
| 7. `send-message --title`                                  | The TUI shows nothing.                                                                                                                                                                                                                                                             |
| 8. Optional `variables`                                    | No: `agy plugin validate` and `install` say that a server with `variables` keeps the plugin off until the user fills them in. The plugin declares none.                                                                                                                            |

## Tests

- Unit: find the agy process and the presence lock owner from fixture `/proc`
  files; port ownership from fixture `/proc/net/tcp` and `fd` lists. For
  macOS, the same from fake `ps` and `lsof` output, and a fake `fcntl` with
  the macOS `struct flock` layout.
- Unit: the route checks refuse a port of another process and a bad token.
- Unit: claim, `done` and ack; a claim with no `done` keeps the items; a claim
  for another conversation gets nothing.
- Unit: send failures drop the route after three in a row.
- Manual, agy in tmux: idle delivery, delivery during a turn, a claim with no
  route, `/new` and `/resume`, a stop and a launcher resume.

agy keeps no stderr of its MCP servers. For a manual test, set
`SUBSPACE_RELAY_LOG=<file>` in the environment of agy: the relay then also
writes its log lines to that file.

The manual tests ran on 2026-12-10 with agy 1.5.28 and Gemini 4 Neon, against
a server on this machine on a private port, with a tester session that sent
DMs:

| Test                                    | Result                                                                                                                                          |
| --------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| First turn                              | The claim asked for the connect; the model ran it, and the relay took the route. The session registered with `harness: "agy"`.                  |
| Idle delivery                           | A DM started a turn, and the model answered it.                                                                                                 |
| Delivery during a turn                  | A DM sent while an MCP tool approval prompt was open: the prompt stayed, and the model got the DM after the approval, in the same turn.         |
| `/new`                                  | The relay registered the new conversation within one poll. A send into it started no turn (no steps yet); the model got it at the first prompt. |
| `/resume`                               | The relay registered the resumed conversation; an idle DM started a turn.                                                                       |
| Stop, then `--conversation <id> -i ...` | The DM that came while agy was stopped reached the first model call through the claim, with the connect request.                                |

## Spike results

agy 1.5.28, two TUIs in a private tmux server, 2026-12-10. The spike plugin
had a sidecar, the four hooks, and a stdio MCP server that logged its process
and requests. Its `sidecars/push/sidecar.json`:

```json
{
  "command": "python3",
  "args": ["push.py"],
  "restart_policy": "always",
  "sandbox": {
    "read_write_paths": ["<spike dir>"],
    "allowed_http_hosts": ["<server host>"]
  }
}
```

`agy plugin install <spike>/plugin`; `"<plugin>/push": {"enabled": true}` under
`sidecars` in `~/.gemini/config/config.json`;
`tmux -L agyspike new-session -d … agy`. The agent ran
`env | grep ANTIGRAVITY` once to give the route; then, from a plain shell:
`ANTIGRAVITY_LS_ADDRESS=… ANTIGRAVITY_CSRF_TOKEN=… agy agentapi send-message [--as-user] <conv> <text>`.

| Question                                   | Result                                                                                                                                                                                                               |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Does a send wake an idle TUI conversation? | Yes, with no `--as-user`; a system message, the TUI shows only the reply. `--as-user`: "can only be used by a sidecar". During a turn: held to the next step boundary, no interrupt.                                 |
| What owns a sidecar?                       | Nothing in the CLI: the sidecar never started (no process, log or data directory). agy issue #2016: the daemon does not run sidecars. A send through process A to a conversation open in B runs it in A with no TUI. |
| Does `PreInvocation` reach a running turn? | Yes: the injected `systemMessage` reached the model between two tool steps.                                                                                                                                          |
| How to find live conversations and ids?    | Presence lock `flock` by the agy pid; hooks have `conversationId`; MCP is one process per agy process, started at TUI start; `tools/call` `_meta` has the conversation and root conversation ids.                    |
| Sandbox and address changes?               | Token required, per agy process, valid for all its conversations; no discovery file. A sandboxed shell can use a Unix socket in the plugin data directory, not loopback TCP. The sidecar sandbox does not apply.     |

The spike used 11 short model turns.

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
  conversation that it has open.
- **Hooks.** `SessionStart`, `PreInvocation`, `PostInvocation` and `Stop` hooks
  get `conversationId` on stdin and `ANTIGRAVITY_CONVERSATION_ID` in the
  environment. Their parent process is the agy process. `PreInvocation` runs
  before each model call, also between the steps of a turn, and its
  `injectSteps` reach the model at that call.
- **MCP.** agy starts one stdio process for each MCP server when the agy
  process starts. Each `tools/call` has
  `_meta["antigravity.google/conversation_id"]` and
  `_meta["antigravity.google/root_conversation_id"]`.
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
                                 hooks (PreInvocation, SessionStart, Stop)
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
├── hooks.json                      # agy: SessionStart, PreInvocation, Stop, PreToolUse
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
`agy plugin install <checkout>/plugin/subspace`. Install from a repository URL
is a later step; the spike did not check if agy can install a subdirectory.

`mcp_config.json` runs the relay with `uv run -qs` and sets
`SUBSPACE_HARNESS=agy`. It declares optional `variables` for the server URL
and token, and maps them to `SUBSPACE_OPTION_WS_URL` and
`SUBSPACE_OPTION_TOKEN`. The credential steps of the
[relay credentials spec](2026-11-11-relay-credentials.md) do not change, so a
relay and a server on one machine need no setup.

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
  pid.
- **The registered conversation.** It is the conversation whose presence lock
  the agy process holds. The relay reads `/proc/locks`, and finds the lock
  file by its inode. The `SessionStart` hook sends its `conversationId` to the
  relay at once, so that the relay need not wait for its next check. The relay
  registers the id only if the lock check agrees. This keeps out the
  conversations of subagents and `/swarm` workers.
- **A change of conversation.** `/new` or `/resume` in the TUI moves the lock.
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
the sandbox. It prints one line: `connected`, or why no relay took the route.
It never prints the token. A relay that refuses a route forgets it.

A relay takes the route only if both checks pass:

1. The port of the address is a listening socket of the relay's own agy
   process (`/proc/net/tcp`, `/proc/net/tcp6` and `/proc/<agy pid>/fd`). This
   check prevents the two-writer case.
2. `agentapi get-conversation-metadata <registered id>` with the route
   succeeds. This check proves the token.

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
`PreToolUse` hook returns `auto_approve` for that exact command line, so the
command needs no approval in modes that would ask.

### Delivery

The relay keeps the threshold gate, the held list for `catch_up`, and the
debounce of the Claude Code relay. Only the last step changes: where the
Claude Code relay sends a channel notification, the agy relay sends or holds.

- **With a route:** the relay calls `agentapi send-message <session> <text>`
  through the agy executable of its own process (`/proc/<agy pid>/exe`).
  Before each send it checks that its agy process still holds the presence
  lock of the session. If the lock check fails, it holds the items for a
  claim. A debounced burst is one send.
- **With no route:** the relay holds the items. The next `PreInvocation` hook
  claims them.

The relay does not need to know if a turn runs: a send during a turn waits for
the next step boundary. A send uses no `--as-user`: that is for sidecars only,
and a system message tells the model that the text is not from the user.

**Text.** agy shows the sender of a sent message as `system`. So the text
starts with a line that names the source:
`subspace message from reviewer in #ops (msg:…):`, then the content. A batch
has one such block for each item. A claim uses the same text in one
`systemMessage` step.

**Claim.** The `PreInvocation` hook connects to the relay and sends
`claim` with the hook's `conversationId`. If the id is the registered session,
the relay answers with the held items that pass the threshold. The hook writes
them as one `systemMessage` in `injectSteps`, then sends `done`, and the relay
acks them. If the hook ends before `done`, the items stay unacked and the next
claim gets them again. This is the protocol of the Claude Code
`UserPromptSubmit` claim, at each model call instead of at the first prompt.
The hook waits for the relay at most about 2 s, because it delays each model
call. A hook for another conversation (a subagent) gets nothing.

**The user does not see the message.** The TUI shows the agent's reply to a
sent message, but not the message itself. The spike did not check if
`--title` shows something. For now, the agent's reply is the only sign.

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
as `harness`, and replaces `{harness}` in the account webhook's `url`:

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
  types, so it is only for launcher-run sessions.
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

If agy gives the route to hooks (agy issue #1741), the `SessionStart` hook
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
- **Auto-approve.** The `PreToolUse` hook approves only the exact connect
  command line, not a prefix.

## Checks before implementation

The spike did not cover these. Check each with agy 1.5.28 or later:

1. `SessionStart` for `agy --conversation <id>`, `/resume` and `/new`, and for
   subagent and `/swarm` conversations.
2. `--conversation <id>` keeps the id, and `-i` gives a first prompt whose
   `PreInvocation` runs.
3. The connect script runs from the plugin root in the terminal sandbox, and
   the models in use run it when the hook asks. (In the spike, a Gemini model
   first refused to run `env | grep` for the token.)
4. A `PreToolUse` `auto_approve` lets the connect run in the default mode.
5. The relay's environment has `TMUX_PANE` when agy runs in tmux.
6. A send while agy shows a tool approval prompt or an `ask_question`.
7. `send-message --title`: does the TUI show it?
8. `mcp_config.json` `variables` can be optional, so that a local install
   needs no setup.

## Tests

- Unit: find the agy process and the presence lock owner from fixture `/proc`
  files; port ownership from fixture `/proc/net/tcp` and `fd` lists.
- Unit: the route checks refuse a port of another process and a bad token.
- Unit: claim, `done` and ack; a claim with no `done` keeps the items; a claim
  for another conversation gets nothing.
- Unit: send failures drop the route after three in a row.
- Manual, agy in tmux: idle delivery, delivery during a turn, a claim with no
  route, `/new` and `/resume`, a stop and a launcher resume.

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

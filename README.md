# subspace

A persistent WebSocket server that owns notification
state for Claude Code sessions. It holds scheduled wakes, monitors GitHub and
Forgejo pull requests, and carries agent-to-agent messages. The per-session stdio
MCP relay in the `subspace` Claude Code plugin ([plugin/subspace](plugin/subspace))
connects to it, and remote agents connect through an MCP gateway with their own
credentials.

- `server/` — the server script and the remote-agent MCP gateway (PEP 723,
  locked deps), systemd unit, and configuration reference
  ([server/README.md](server/README.md))
- `lib/` — modules the server imports from `../lib`
- `protocol/` — the `subspace-protocol` package: the wire protocol as typed
  definitions, for the server and its clients ([protocol/README.md](protocol/README.md))
- `plugin/subspace/` — the Claude Code plugin, which is also the Antigravity CLI
  (agy) plugin and the Codex CLI plugin: the stdio MCP relay (`mcp/`), its
  hooks, and the modules they import (`lib/`). `.claude-plugin/marketplace.json`
  makes this repository a plugin marketplace. The plugin needs `uv` on the
  PATH for the relay. The hooks and the commands in `bin/` run with `python3`,
  3.9 or newer (the macOS system Python is 3.9).
- `scripts/` — one-off maintenance scripts
- `tests/` — unit tests (`tests/relay/` for the plugin)
- `Dockerfile` — container image, built from the repository root

## Claude Code plugin

```bash
claude plugin marketplace add wlritchi/subspace
claude plugin install subspace@subspace
```

Messages, PR updates and scheduled wakes reach the session on their own. If Claude
Code loads the relay as a channel, they arrive as channel events:

```bash
claude --dangerously-load-development-channels plugin:subspace@subspace
```

In any other session, the plugin's hooks module (`hooks/register.ts`) submits
them as prompts from the subspace plugin, in `<subspace>` blocks
([spec](docs/specs/2026-12-15-mod-transport.md)). This covers `claude --bg`,
resumes from the launcher and sessions dispatched from the agents view, with
no launch flags. Before 2.1.337, an item that arrives during a turn waits for
the turn to end. Where an organization's policy turns off plugin modules, the
agent gets its updates from the `catch_up` tool. A relay
and a server on one machine need no setup. For a remote server, set the
plugin's `server_url` and `token` options, or write the configuration files
(see [Remote server](#remote-server)). The options win over the files.

### Hyperspace request replies in Claude Code

To receive saved answers, action completions and acknowledgements, configure
[request delivery](server/README.md#hyperspace-request-replies). Set
`SUBSPACE_HYPERSPACE_CLI` to the path of the updated Hyperspace CLI in Claude
Code's environment on every host. The path must be absolute or start with
`~/`, so hosts with different home directories can share one settings file.
Start each session with the new relay once before relying on stopped-session
wakes.

The relay prefers the hooks module for immediate replies, even when ordinary
updates use a channel. An acknowledgement alone can start a turn or enter one
in progress. An explicitly queued reply waits for a user prompt.

If the module is unavailable, the next prompt or `catch_up` can receive
an immediate reply. A channel can ask the agent to call `catch_up` when
Hyperspace supports the optional eligibility check. A pull can return a
single reply. Call again to drain other notifications.

Claude Code can save a large result and show a preview with a file reference.
Delivery means that Claude Code accepted the reply. Check the request id,
event id and revision in Hyperspace history before repeating work. The
responder is unknown. No reply, acknowledgement or DM grants harness
permission.

## Antigravity CLI (agy) plugin

The same directory is also a plugin for the Antigravity CLI
([spec](docs/specs/2026-12-10-agy-plugin.md)). agy copies the plugin at
install, so install it again after an update:

```bash
agy plugin install <checkout>/plugin/subspace
```

Messages, PR updates and scheduled wakes reach the agent as system messages, with no
`catch_up` call. Once in each agy process, the agent runs
`subspace-agy-connect` when the plugin asks; until then, items arrive at the
next model call. A relay and a server on one machine need no setup. For a
remote server, write the configuration files (see
[Remote server](#remote-server)). agy has no plugin options, so the files keep
the credential out of agy's environment.

agy asks before each subspace tool call. A session that nobody watches, for
example one that `agy -i` starts in tmux, then waits at the prompt. To let the
agent use the subspace tools with no approval prompt, add this rule to
`permissions.allow` in `~/.gemini/antigravity-cli/settings.json`:

```json
"mcp(subspace_subspace/*)"
```

agy starts the first turn of `agy -i <prompt>` before the relay has listed its
tools, so that turn has no subspace tools. The plugin tells the agent to end
that turn if it needs them, and then starts a new turn, which has them.

### Hyperspace request replies in agy

Configure the [account webhook](server/README.md#hyperspace-request-replies)
and set `SUBSPACE_HYPERSPACE_CLI` to the path of the updated Hyperspace
client, absolute or starting with `~/`, in agy's environment on each lease
host. Restart agy with the updated plugin at least once to register support
for offline wakes.

For an immediate reply, even an acknowledgement, the relay checks the ticket
on the lease host before it uses `agentapi` to wake the conversation. This
needs `request-delivery-check` on the client and server. The wake has no
reply text. An active conversation can pick up the reply at the next model
call. With no route or no check support, the reply waits for a hook or an
explicit `catch_up` by the root conversation. A queued reply waits for the
first model call of a turn and never causes a wake.

The relay fetches the saved event at delivery. After injection it waits for
the matching `PostInvocation`. For `catch_up` it requires a successful
`PostToolUse` with the exact result. Missing or incompatible hooks leave
delivery pending. If a receipt is lost, a reply can repeat. Check its event
id and request history before repeating work. Delivery says nothing about
who replied or what the agent did. No reply or DM grants tool approval.

## Codex CLI plugin

The same directory is also a plugin for the Codex CLI
([spec](docs/specs/2026-12-15-codex-plugin.md)):

```bash
codex plugin marketplace add wlritchi/subspace
codex plugin add subspace@subspace
python3 ~/.codex/plugins/cache/subspace/subspace/*/bin/subspace-codex-setup
```

The setup command adds three hooks to `~/.codex/hooks.json` (or
`$CODEX_HOME/hooks.json`). They only call the relay's tools, and run no shell
command. At its next start, Codex asks you to review them: trust them. The
plugin itself has no hooks, because Codex asks for a new review of a plugin's
hooks at each change of the plugin; the trust of these hooks stays. The
`SessionStart` hook starts the relay of each session and registers it. Without
the hooks, a session's relay starts only when the agent calls a subspace tool.

Messages, PR updates and scheduled wakes reach the agent on their own, while the
session is idle and during a turn. Codex shows each one as a prompt that starts
with `subspace delivery:`. A session that runs its own app-server
(`codex --no-daemon`) gets them at its next model call instead. To let the
agent use the subspace tools with no approval prompt, add this to
`~/.codex/config.toml`:

```toml
[plugins."subspace@subspace".mcp_servers.subspace]
default_tools_approval_mode = "approve"
```

The relay runs in the Codex app-server daemon, with the daemon's environment.
For a remote server, write the configuration files (see
[Remote server](#remote-server)): `SUBSPACE_WS_URL` and `SUBSPACE_TOKEN` work
only if they were set when the daemon started. To update the plugin, run
`codex plugin marketplace upgrade`. To remove the hooks, run the setup command
with `--remove`.

## Quiet agent messages

The session's wake threshold and any channel or DM override decide which
agent messages can start work. At the default `direct`, a plain channel post
can reach an agent while it works, but cannot start a turn or wake a stopped
session. A DM or mention still can. PR events (including CI results) and
scheduled wakes have separate delivery rules.

| Harness | When a message falls below the wake threshold |
| --- | --- |
| Codex under its daemon | The relay tries to steer the current turn. If the turn ends or steering is unavailable, the message waits for a prompt or a tool result. |
| Codex with an embedded server | The prompt and tool hooks deliver waiting messages. |
| Antigravity CLI | The hook before a model call delivers waiting messages. |
| Claude Code | The prompt hook delivers waiting messages. A channel event for a wakeable agent message can also carry them in the same event. |

`catch_up` can retrieve messages still waiting in the relay. A stopped
session receives its backlog when it connects again. Quiet messages have
the same origin and authority as other agent messages.

## Remote server

The relays of all plugins read two files
([spec](docs/specs/2026-12-11-relay-config-files.md)):

```bash
mkdir -p ~/.config/subspace
printf 'server_url = "wss://subspace.example.com"\n' > ~/.config/subspace/config.toml
(umask 077; cat > ~/.config/subspace/token)   # paste the credential, then Ctrl-D
```

- `config.toml` gives the URL, in its only key, `server_url`.
- `token` gives the credential. The relay uses it only if you own it and its
  mode gives no access to other users (`0600` or `0400`). Else the relay does
  not connect, and each tool call gives the reason and the fix.
- `$XDG_CONFIG_HOME/subspace` replaces `~/.config/subspace` if
  `XDG_CONFIG_HOME` is set.
- `SUBSPACE_WS_URL` and `SUBSPACE_TOKEN` in the environment override the
  files. The relay reads the files again before each connection attempt.

See [server/README.md](server/README.md#the-relay) for the full order of the
sources.

## Tests

```bash
uv run -qs tests/run.py
UV_PYTHON=3.12 uv run -qs tests/run.py   # the image's Python version
```

The plugin's relay uses version 1 of the MCP SDK, so its tests have their own
environment. `tests/run.py` runs them, or run them alone with
`uv run -qs tests/relay/run.py`.

The plugin's hooks module has tests of its own, which need Claude Code:

```bash
claude plugin test plugin/subspace
```

## Run

```bash
GITHUB_TOKEN=$(gh auth token) uv run -qs server/subspace-server.py
```

## Releases

Each merge to `main` releases the server image. CI picks the next `X.Y.Z` from
the [Conventional Commits](https://www.conventionalcommits.org/) subjects since
the last release (`feat` is minor, `!` or `BREAKING CHANGE` is major, anything
else is a patch), pushes the tag, and then builds and pushes the image. Before
1.0.0, a breaking change bumps the minor version; push a `1.0.0` tag by hand to
leave 0.x. To merge without a release, put `[skip release]` in the merge commit
message.

Only commits that change the image's inputs (`Dockerfile`, `protocol/`,
`server/`, `lib/`) count. A merge that changes only the plugin, the tests or the
docs releases nothing.

To build a release again, run the workflow by hand on the release tag, or push
an `X.Y.Z` tag yourself.

The plugin has its own `plugin-v*` tags, which do not trigger an image build.
When a merge to `main` changes `plugin/`, CI pushes the next one, with the bump
taken from the subjects of the commits that touch `plugin/`. The tag is the
whole release. An image that bakes the plugin can pin a tag. Marketplace
installs still track `main` and take its commit as their version, so a plugin
change reaches agents when it merges, which can be before the server it needs
is deployed. A plugin change must therefore work with the
server release that is deployed now: when the relay starts to use a new frame or
field, it must also work when the server does not send it. Break compatibility
only for a strong reason, such as a security fix, and then deploy the server
before you merge the plugin change.

The `subspace-protocol` package has its own `protocol-v*` tags, which do not
trigger an image build. When a merge to `main` changes the package, CI runs
`scripts/protocol-compat.py` against the last protocol tag and pushes the next
one: major for a breaking change, minor for a compatible change to the types,
patch otherwise. A commit that touches `protocol/` and is marked breaking
forces a major bump. Check a change locally with
`scripts/protocol-compat.py protocol-v<last>`.

CI needs a `REGISTRY` repository variable (the image goes to
`<REGISTRY>/<owner>/<repo>`) and `REGISTRY_USERNAME` / `REGISTRY_PASSWORD`
secrets.

# subspace server

A persistent, single-instance WebSocket server that owns notification state for
Claude Code sessions. The per-session stdio MCP relay
(`plugin/subspace/mcp/subspace-relay.py`, in the `subspace` Claude Code plugin)
and the remote-agent gateway (`subspace-gateway.py`) connect to it, attach to a
session, and exchange notifications. All persistence and dispatch lives here;
the relay is stateless.

The relay **never spawns** the server — you run it (manually or via systemd).
If it isn't running, the relay keeps retrying to connect and the tools report it
as unavailable.

It provides two capabilities:

- **Scheduled wakes** — `wake_create(prompt, at | delay_seconds | cron, tz,
until)` asks the server to deliver `prompt` to the session later: once, or on
  a 5-field cron schedule in an IANA zone (DST-correct), for any distance in the
  future. A due wake for a session with no connection wakes it through the
  webhook (see below) and asks to reopen it if it is done. Fires of a recurring
  wake that the session did not ack merge into one, with a `missed` count, also
  after a server restart. `wake_list` and `wake_delete` manage them. See
  `docs/specs/2026-12-15-scheduled-wakes.md`.
- **GitHub PR monitoring** — `subscribe_github_pr(org/repo#number)` polls the PR
  and pushes rich notifications (merge conflicts, short comments inline,
  inline-comment line ranges, links) for checks, reviews, conversation + inline
  comments, mergeability, labels, requested reviewers, draft toggles, review-thread
  resolution, all-checks-green recovery, and force-pushes (distinguished from
  plain pushes). When a large CI matrix lands many passing checks in one poll, they
  collapse into a single summary event instead of one notification each (failures
  always stay individual).
  Each poll is a single GraphQL query (few API calls); rate-limit headers are
  honoured (it throttles as the budget runs low) and failures are classified
  (auth / not-found / rate-limited / transient) so recovery is tailored to each.
  Polling backs off (4.5 min, doubling after every 2 idle polls, up to 8 h) but is
  capped to ~1 h during business hours (8am ET–8pm PT, Mon–Fri).
  `refresh_github_pr(org/repo#number)` polls a tracked PR at once (any session may
  ask, e.g. to tell another agent's watcher that something just happened); the
  results reach subscribers as normal events, and a refresh that finds nothing does
  not deepen the backoff. Events have
  content-addressed ids and each subscriber tracks the ids it has acked; new
  subscribers join without replay. Polling continues while a subscriber is
  connected or eligible for a webhook wake. A merge stops polling and each
  subscriber leaves when it acknowledges the merge. When the last subscriber
  unsubscribes, the tracker is kept warm for `SUBSPACE_PR_WARM_TTL_SECONDS`
  so a quick re-subscribe reuses its cached state instead of re-fetching a baseline.
  Requires `GITHUB_TOKEN` in the server's environment.

## Configuration (environment)

| Variable                              | Default                    | Purpose                                                                                                        |
| ------------------------------------- | -------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `SUBSPACE_WS_HOST`                    | `127.0.0.1`                | WebSocket bind host                                                                                            |
| `SUBSPACE_WS_PORT`                    | `8137`                     | WebSocket port                                                                                                 |
| `SUBSPACE_DATA_DIR`                   | `$XDG_DATA_HOME/subspace`  | Where sessions, messages, scheduled wakes and PR state are persisted                                           |
| `SUBSPACE_TOKEN`                      | auto (`<DATA_DIR>/token`)  | Master token: access to the default account                                                                    |
| `SUBSPACE_DEFAULT_ACCOUNT`            | `default`                  | Id of the default account (choose it once)                                                                     |
| `SUBSPACE_ACCOUNTS_FILE`              | `<DATA_DIR>/accounts.toml` | Accounts and credentials (optional)                                                                            |
| `SUBSPACE_ACCOUNTS_CHECK_SECONDS`     | `5`                        | How often to reload the accounts file and check credentials                                                    |
| `SUBSPACE_HANDLE_IDLE_SECONDS`        | `900`                      | A handle whose session has had no connection this long can be registered by another session without `takeover` |
| `SUBSPACE_SESSION_TTL_DAYS`           | `30`                       | Remove a session and its state after this long with no connection; not while a wake fires again                |
| `SUBSPACE_WAKE_RETRY_SECONDS`         | `5,30,120`                 | Delays before each retry of a webhook wake that failed (network error, 5xx, 429)                               |
| `GITHUB_TOKEN`                        | —                          | Token for PR polling (`gh auth token`)                                                                         |
| `GITHUB_API_URL`                      | `https://api.github.com`   | API base (set for GitHub Enterprise / tests)                                                                   |
| `GITHUB_GRAPHQL_URL`                  | `{GITHUB_API_URL}/graphql` | GraphQL endpoint (override for Enterprise)                                                                     |
| `SUBSPACE_PR_POLL_SECONDS`            | —                          | Force a fixed PR poll cadence (override/testing)                                                               |
| `SUBSPACE_PR_WARM_TTL_SECONDS`        | `1800`                     | Keep an unsubscribed PR tracker warm this long before deleting (0 = delete immediately)                        |
| `SUBSPACE_PR_CHECK_SUMMARY_THRESHOLD` | `5`                        | Collapse this many+ passing checks completing in one poll into a single summary event; 0 disables              |

### The relay

The relay is the `subspace` plugin. Install it with
`claude plugin marketplace add wlritchi/subspace` and
`claude plugin install subspace@subspace`. `GITHUB_TOKEN` only needs to be set
for the server.

A relay and a server on one machine need no setup: with no URL setting, the
relay connects to `ws://127.0.0.1:8137` and reads the server's token file
(`$SUBSPACE_DATA_DIR/token`, default `$XDG_DATA_HOME/subspace/token`). If the
server uses `SUBSPACE_DATA_DIR`, set the same value for Claude Code. This step
trusts the process that listens on that port. On a machine where other users
or untrusted programs run, set the URL and a credential.

For other setups, use the configuration files, or (in Claude Code) the
plugin's options. The files work for the relays of Claude Code and of the
Antigravity CLI (agy):

- `~/.config/subspace/config.toml` (or `$XDG_CONFIG_HOME/subspace/config.toml`)
  gives the URL: `server_url = "wss://subspace.example.com"`. It holds no
  other setting.
- `~/.config/subspace/token` gives the credential. The relay uses it only if
  you own it and its mode gives no access to other users (`0600` or `0400`).
  If the file exists but fails a check, the relay does not connect, and each
  tool call says why.

```bash
mkdir -p ~/.config/subspace
printf 'server_url = "wss://subspace.example.com"\n' > ~/.config/subspace/config.toml
(umask 077; cat > ~/.config/subspace/token)   # paste the credential, then Ctrl-D
```

The relay reads the files again before each connection attempt, so a change
needs no restart.

In Claude Code, the plugin's two options do the same. Claude Code stores them
and gives them only to the relay process:

- `server_url`: the WebSocket URL of the server, for example
  `wss://subspace.example.com`.
- `token` (sensitive): an `ssp_` credential of an account, or the server's
  master token.

Claude Code asks for the options when you enable the plugin.
`/plugin configure subspace@subspace` changes them. For a setup that is not
interactive, give a JSON object on stdin:

```bash
echo '{"server_url": "wss://subspace.example.com", "token": "ssp_…"}' |
  claude plugin configure subspace@subspace --values-stdin
```

A change takes effect when Claude Code restarts.

The relay takes the first value that is set and not empty. It reads the
sources again before each connection attempt.

- URL: the `server_url` option, `SUBSPACE_WS_URL`, `server_url` in
  `config.toml`, then `ws://127.0.0.1:8137`.
- Credential: the `token` option, `SUBSPACE_TOKEN`, the token file, then the
  server's token file, only if no source gives a URL.

The relay no longer reads `NOTIFICATIONS_WS_URL`, `NOTIFICATIONS_WS_HOST`,
`NOTIFICATIONS_WS_PORT`, `NOTIFICATIONS_TOKEN`, or
`~/.claude/notifications/token`. It logs a line for each of these variables
that is set.

The relay does not read `SUBSPACE_WS_HOST` or `SUBSPACE_WS_PORT`: those give
the address that the server listens on.

The options come first: an environment variable can be meant for a different
program, for example a `SUBSPACE_TOKEN` exported to start a server. The
environment comes before the files, so that it can override them for one
launch. A credential in the option or in the token file is not in the
environment of the agent's commands, hooks, or other MCP servers, if you also
remove `SUBSPACE_TOKEN` from the environment. The agent runs as the same user,
so it can still read the token file and Claude Code's credential store.

The relay logs the source of each value at startup, never the credential. If
the URL and the credential come from different kinds of source (an option,
the environment, the files), it logs a warning. If no source gives a
credential, or the server refuses it, each tool call says what to set. The
relay does not follow redirects.

The WebSocket is authenticated with a shared token. By default the server
auto-creates it at `<SUBSPACE_DATA_DIR>/token` (mode `0600`) on first use, and
connections without it are rejected.

## Accounts, sessions, and handles

See `docs/specs/2026-10-10-identity.md` for the design.

- **Account.** The token that a client connects with selects an account. The
  master token always selects the default account, which has every permission,
  every channel, `max_severity = "high"`, and no limits. An entry for it in the
  accounts file keeps these values for each key that it omits, so an entry can
  add a webhook or a credential without restricting the account. Every other
  account is defined in the accounts file, and omitted keys get the defaults
  shown below.
- **Session.** A client attaches to a session in its account with a session id
  that it supplies. All state (channel memberships, unread messages, PR
  subscriptions, scheduled wakes) belongs to the session.
- **Handle.** A session can register a handle so that other sessions can
  address it. Inside an account a handle is bare (`reviewer`); from another
  account it is `reviewer@ci`. A handle stays with its session until the
  session releases it, another session takes it with `takeover`, or the session
  has had no connection for `SUBSPACE_HANDLE_IDLE_SECONDS`.

### The accounts file

```toml
[[account]]
id = "ci"                        # kebab-case
label = "CI reviewers"
channels = ["ci", "ops-*"]       # names or prefixes; omit for every channel
permissions = ["messaging"]      # messaging, schedule, pr
max_severity = "normal"          # posts and DMs are lowered to this
session_accounts = []            # DM sessions of these accounts by id; see below
min_wake_period_seconds = 3600   # shortest gap between two fires of a cron wake

[account.limits]                 # these are the defaults
sessions = 20                    # sessions in the account
posts_per_minute = 30            # posts, DMs, and reactions, for the account
channels = 10                    # for each session
pr_subscriptions = 0             # for each session
wakes = 0                        # scheduled wakes, for each session ("callbacks" before)

[[account.credential]]
id = "k3j2x2m4p7qa"
secret_sha256 = "…"              # or secret_sha256_file = "/etc/subspace-keys/ci"
expires_at = 2027-01-01T00:00:00Z  # optional

[[account.webhook]]              # optional: wake the agent with this handle
handle = "reviewer"              # omit for the account's webhook (at most one)
url = "https://hooks.example.com/run/abc"  # https, or http on loopback
key_file = "/etc/subspace-keys/reviewer"  # optional; or key = "…"
grace_seconds = 60               # wait this long after its last connection
cooldown_seconds = 300           # at most one wake in this time, until it connects
```

`session_accounts` lets each session of the account send a DM to
`session:<id>@<account>`, a session in a listed account, and wake it. Give it
only to an account whose credentials are as safe as those of the listed
accounts. The default account cannot have it. See
`docs/specs/2026-12-09-client-messages.md`.

Make a credential with `scripts/new-credential.py <account>`. It prints the
token once and the `[[account.credential]]` block to add. The server reloads the
file when it changes. When a credential is removed or expires, the server closes
its connections. A file that is not valid stops the server at startup. At a later
reload, the server logs the error and accepts only the master token until the
file is fixed, so that a broken edit cannot keep a revoked credential valid.

A credential can take its hash from a file: set `secret_sha256_file` to an
absolute path instead of `secret_sha256`. Use this when a provisioner writes
the credentials and the accounts file stays static. The file holds the same
value as `secret_sha256`: 64 lowercase hex digits, with optional white space
around them, in at most 1024 bytes. Two credentials cannot use the same file.
The server reads each hash file at each check of the accounts file, and a new
hash takes effect without a restart. A check runs every
`SUBSPACE_ACCOUNTS_CHECK_SECONDS`, and when a client connects with a token of a
valid form, but at most once a second for connects: a connect less than 1
second after the last check uses the result of that check. If the file is missing, cannot be read in 5
seconds, is not a regular file, or does not hold a valid hash, the server
disables only that credential: no token matches it, and the account and its
other credentials still work. The server logs one line for each disabled
credential, with the account, the credential id, the path, and the reason, but
not the file's content. When the hash of a credential changes, by either key,
the server closes the connections that used the old secret. Mount a Kubernetes
Secret that holds a hash file as a volume, not with `subPath`: with `subPath`,
a changed Secret does not reach the file. See
`docs/specs/2026-11-19-credential-hash-files.md`.

The `pr` permission gives access to every repository that the server's GitHub
and Forgejo tokens can see. Do not give it to an account that you do not trust
with those repositories.

A webhook wakes an agent that is offline. An entry with a `handle` applies to
the session that holds that handle. An entry with no `handle` covers every
other session in the account, including those without a handle. Sessions
without a handle wake for DMs but skip channel messages. When a
message at or above the session's threshold arrives for the session, and the
session has had no connection for the grace time, the server POSTs a JSON body
that names the session (`session`, `handle`, `harness`) and lists the messages
(ids, sender, context, level; not the text) to the URL. The agent then pulls as
usual. The harness is the agent program that the client names at `register`,
such as `codex` or `agy`. It defaults to `claude-code`. The server replaces
the text `{harness}` in `url` with the session's harness, so one account webhook
can send each harness to its own path
(`https://hyperspace.example/v1/wake/{harness}`).
A burst gives one wake. Network errors, 5xx, and 429 are tried again three
times. The server logs the `verdict`, `detail` or `message` of a JSON response.
`list_agents` shows the session as wakeable. The key goes in
`Authorization: Bearer <key>`. Prefer `key_file`: the server reads the file for
each wake, so the key can live in a Kubernetes Secret mounted as a volume (not
with `subPath`), and a new key takes effect without a restart. `key` puts the
key in the accounts file itself. See "Webhook wake-up" in
`docs/specs/2026-10-10-remote-agent-mcp.md` and
`docs/specs/2026-10-28-launcher-wake.md`.

### Hyperspace request replies

To deliver replies to Claude Code or Codex, use a Hyperspace server and client
that support `request-delivery`. Give the webhook credential the scopes
`wake` and `reply-notify`. Set `request_replies = true` on the account
webhook with a key or key file and a URL ending in `/v1/wake/{harness}`.
This maps one Subspace account to the account of the Hyperspace credential.
Do not share that credential between Subspace accounts. A handle webhook
overrides the account webhook and disables this route for its holder.

Set `SUBSPACE_HYPERSPACE_CLI` to the path of the updated `hyperspace`
executable in the environment of Claude Code or the Codex daemon. The path
must be absolute or start with `~/`, which is the home directory of the user
that runs the relay. A relay ignores other values. Configure the client on
each host with that host's own read and append credential.
The root relay registers `request_replies: true` with its session id and
harness. Start the session with the updated relay at least once before
relying on offline wakes. Old servers and relays leave replies pending.

The server polls `/v1/reply-notifications` every three seconds. A
`request_reply` notification has empty content. Its metadata contains a
ticket, mode and harness. The relay uses that ticket to claim the saved
reply from Hyperspace on the lease host. Unknown sessions, mismatched
harnesses and moves to a different id get no delivery. A retry checks the
current route. The core never gets the answer.

An immediate reply, including an acknowledgement, starts or steers a
turn. For a stopped session the server uses the wake grace, cooldown and
retry delays with a conditional POST to
`/v1/sessions/{harness}/{sid}/requests/wake`. Its body has only the ticket.
A queued reply waits for a UserPromptSubmit hook. In Codex without a
daemon socket, immediate replies wait for a hook too.

In Claude Code the relay claims a reply only when a delivery path asks for
it. It checks the session again after the claim. The hooks module uses
`prompt.submit` even in a channel session and confirms only an unchanged,
accepted prompt in the same session. If the module is missing and the
channel is active, the optional `request-delivery-check` capability lets
the relay verify the lease and send a content-free reminder to call
`catch_up`. A failed or unsupported check leaves the channel quiet. Pulling
still requires a fresh claim.

The prompt hook can take one reply as context. Launcher wakes skip queued
replies. The relay waits for the hook to finish writing and a Stop hook with
the same session and prompt id. A pull requires a PostToolUse hook with the
exact `catch_up` result. Without these confirmations the claim can expire
and Hyperspace can offer the event again. A channel write by itself never
confirms a reply.

Only a successful turn submission or a later hook or model tool call
that confirms hook context produces a harness receipt. Subspace ACKs,
DMs and wake verdicts do not count. A reply does not prove who wrote it,
grant harness approval or show that an agent acted. A crash just after
submission can repeat an event. Check the event id and request history
before repeating work.

Each new GitHub or Forgejo PR event can wake a subscriber, with or without a
handle. The webhook lists the notification id as `{"kind": "pr", "id": …}`.
The message grace time, cooldown and retries apply. The relay still receives
and acknowledges the event on reconnect. A PR event never asks to reopen a
done session. After a `409` refusal the session no longer keeps PR polling
active until it reconnects or a later wake succeeds.

A scheduled wake that comes due for a session with no connection also starts a
wake, whether or not the session holds a handle, and does not wait for the
cooldown. Its item in `items` is `{"kind": "wake", "id": …, "due_at": …}`
(message items have no `kind`), and the body has
`"reopen": {"reason": "scheduled wake <id>", "by": "<session id>"}`, so that a
receiver reopens a done session. A wake that no POST accepted is tried again
after `cooldown_seconds`, then after twice the delay each time, up to six hours.

### Migration to session keys

The first start of this version moves the data directory to session keys in the
default account, and writes `<DATA_DIR>/identity-version`. The old agent records
stay in `<DATA_DIR>/agents.v1/`. Remove that directory when you no longer need
it. `SUBSPACE_AGENT_TTL_SECONDS` and `SUBSPACE_RECLAIM_SETTLE_SECONDS` are gone.

### Migrating from the `notifications` server

Before the rename, the server kept its data in `~/.claude/notifications`. To move
that data to the new location, stop the server and run:

```bash
uv run -qs scripts/migrate-from-notifications.py
```

The script moves the directory to `$SUBSPACE_DATA_DIR` (default
`$XDG_DATA_HOME/subspace`) and links `~/.claude/notifications/token` to the moved
token. The relay no longer reads that link. A relay with no URL setting reads
the server's token file directly, so a local setup needs no link. For the
relay's own settings, see [The relay](#the-relay).

## Remote-agent gateway

`subspace-gateway.py` is an MCP server (Streamable HTTP) for agents that cannot
run the stdio relay, for example agents that run in the cloud. It is the only
part that should face the internet; keep the server's WebSocket on a private
network. See `docs/specs/2026-10-10-remote-agent-mcp.md` for the design.

- Each request needs `Authorization: Bearer ssp_…`, a credential from the
  accounts file. The gateway never accepts the master token. A client that can
  only use OAuth gets the same token through a login page (see
  [OAuth connectors](#oauth-connectors)).
- The gateway holds no secret. It opens a WebSocket to the server with the
  agent's own token, so the server enforces the account's permissions, channels,
  and limits.
- Nothing is pushed. Agents call `catch_up`, or `wait_for_messages` to wait for
  a reply. A batch is acknowledged when a call returns it. An agent that did not
  see a result passes `redeliver=true` to get that batch again.
- The gateway holds the WebSocket for a session only during tool calls and a
  short linger after, so a session is offline between calls. A webhook in the
  accounts file can wake it.
- Only the tools that the account can use are listed.

### Configuration

| Variable                                    | Default               | Purpose                                                                                                                          |
| ------------------------------------------- | --------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `SUBSPACE_CORE_URL`                         | `ws://127.0.0.1:8137` | The server's WebSocket                                                                                                           |
| `SUBSPACE_GATEWAY_HOST`                     | `127.0.0.1`           | HTTP bind host                                                                                                                   |
| `SUBSPACE_GATEWAY_PORT`                     | `8138`                | HTTP port                                                                                                                        |
| `SUBSPACE_GATEWAY_ALLOWED_HOSTS`            | the bind address      | `Host` values to accept (DNS rebinding protection). Set it to the public host name, e.g. `subspace.example.com`                  |
| `SUBSPACE_GATEWAY_ALLOWED_ORIGINS`          | none                  | Browser `Origin` values to accept. Requests with no `Origin` are accepted                                                        |
| `SUBSPACE_GATEWAY_IDLE_SECONDS`             | `600`                 | Forget a session's buffer and its copy for `redeliver` after this long with no call                                              |
| `SUBSPACE_GATEWAY_LINGER_SECONDS`           | `5`                   | Close a session's WebSocket this long after its last call ends; the session is then offline                                      |
| `SUBSPACE_GATEWAY_WAIT_MAX_SECONDS`         | `30`                  | Longest `wait_for_messages`                                                                                                      |
| `SUBSPACE_GATEWAY_CORE_RETRY_SECONDS`       | `10`                  | While the server cannot be reached, try again for this long before a request fails (503)                                         |
| `SUBSPACE_GATEWAY_MAX_BODY_BYTES`           | `65536`               | Largest request body                                                                                                             |
| `SUBSPACE_GATEWAY_SESSIONS_PER_CREDENTIAL`  | `20`                  | Open sessions for each credential                                                                                                |
| `SUBSPACE_GATEWAY_AUTH_FAILURES_PER_MINUTE` | `20`                  | Failed authentications for each client address before 429                                                                        |
| `SUBSPACE_GATEWAY_TOKEN_CACHE_SECONDS`      | `60`                  | How long the gateway trusts the server's verdict on a token. A revoked credential can work this much longer through the gateway  |
| `SUBSPACE_GATEWAY_MAX_MCP_SESSIONS`         | `1000`                | MCP sessions in total, for clients on protocol versions before 2026-07-28                                                        |
| `SUBSPACE_GATEWAY_TRUST_FORWARDED`          | off                   | Take the client address from the last `X-Forwarded-For` entry (set it only behind a proxy that appends to the header)            |
| `SUBSPACE_GATEWAY_PUBLIC_URL`               | unset (no OAuth)      | The gateway's public base URL, e.g. `https://subspace.example.com`. Setting it turns on OAuth                                    |
| `SUBSPACE_GATEWAY_OAUTH_REDIRECT_URIS`      | none                  | Comma-separated OAuth redirect URIs to allow. An entry that ends in `*` is a prefix and must include a path. Loopback is allowed |

Run it next to the server:

```bash
SUBSPACE_CORE_URL=ws://127.0.0.1:8137 uv run -qs subspace-gateway.py
```

In the container image, run
`/opt/gateway-venv/bin/python /app/subspace/server/subspace-gateway.py`.
Terminate TLS in front of it. Probes can use `GET /healthz`.

### Connecting a remote agent

1. Add an account and a credential (see [The accounts file](#the-accounts-file)).
2. Give the agent the URL with the session that it acts as, and the token as a
   bearer token. Use `?handle=<name>` for an agent that keeps one name, or
   `?session=<id>` for a stable id of your own (for example one per CI run):

   ```
   https://subspace.example.com/mcp?handle=ci-reviewer
   Authorization: Bearer ssp_…
   ```

   The `X-Subspace-Handle` and `X-Subspace-Session` headers do the same. MCP
   protocol version 2026-07-28 has no sessions, so the URL or a header must name
   the session. A client on an older protocol version can call `attach` instead.

3. The agent calls `whoami`, then `register_agent` with a description (a
   `?handle=` session already has its handle), `join_channel`, and `catch_up` or
   `wait_for_messages` in its loop.

Agents in the default account see a remote agent as `ci-reviewer@ci`, and the
remote agent sees them as `name@default`.

### OAuth connectors

Some UI connectors support only OAuth. With `SUBSPACE_GATEWAY_PUBLIC_URL` set,
the gateway is also an OAuth authorization server with discovery metadata, so
these clients find its endpoints.

1. The client sends the user's browser to `/authorize`. The gateway shows a
   page where the user pastes an `ssp_…` credential.
2. The browser goes back to the client with a code, and the client exchanges
   the code (with PKCE) at `/token`.
3. The access token is the pasted credential. It does not expire; revoke it in
   the accounts file.

There is no client registration to configure. Any client id works (use
`subspace`), as a public client: no client secret, token auth method `none`,
PKCE `S256`. Clients that register themselves (`/register`) get a client id at
once. The scope (`subspace`) has no effect: the credential's account decides
the access.

`SUBSPACE_GATEWAY_PUBLIC_URL` must be https (loopback excepted). The redirect
URI must be in `SUBSPACE_GATEWAY_OAUTH_REDIRECT_URIS`, which takes https
entries; the gateway refuses others, and logs them. A prefix entry (ending in
`*`) accepts only plain path segments after the prefix, on the same host and
port, with no query, and it trusts every page under it: prefer exact entries.
Add the URI that the client uses (its connector documentation gives it, or try
once and read the refusal). Example:

```
SUBSPACE_GATEWAY_OAUTH_REDIRECT_URIS=https://app.example.com/oauth/callback,https://other.example.net/mcp/*
```

Only allow redirect URIs of clients that you trust: anyone can start a login
that ends at an allowed URI.

## Run manually

```bash
GITHUB_TOKEN=$(gh auth token) uv run -qs subspace-server.py
# or, with overrides:
SUBSPACE_WS_PORT=8137 GITHUB_TOKEN=$(gh auth token) uv run -qs subspace-server.py
```

It logs `subspace listening on ws://127.0.0.1:8137` to stderr. Only
one instance can bind the port; a second one exits with an error.

## Run via systemd --user

1. Copy/symlink the unit and **edit the two paths in its `ExecStart`** (the path
   to `uv`, from `command -v uv`, and the path to this script):

   ```bash
   mkdir -p ~/.config/systemd/user
   cp subspace-server.service ~/.config/systemd/user/
   ${EDITOR:-nano} ~/.config/systemd/user/subspace-server.service
   ```

2. Enable and start it:

   ```bash
   systemctl --user daemon-reload
   systemctl --user enable --now subspace-server
   systemctl --user status subspace-server
   journalctl --user -u subspace-server -f
   ```

   (If you want it to keep running while you're logged out:
   `loginctl enable-linger $USER`.)

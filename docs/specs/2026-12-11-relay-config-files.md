# Relay configuration files

Status: draft. Date: 2026-12-11.

This spec adds two files that give the relay (the `subspace` plugin) its
server URL and its credential, and removes the deprecated sources. It changes
the resolution order of
[2026-11-11-relay-credentials.md](2026-11-11-relay-credentials.md). The other
parts of that spec (logs, redirects, refusals, exposure) do not change.

## Problem

In Claude Code, the plugin options give the URL and the credential only to the
relay. The Antigravity CLI (agy) has no equivalent (see
[2026-12-10-agy-plugin.md](2026-12-10-agy-plugin.md)). Its only plugin
configuration is MCP `variables`, and a declared variable keeps the whole
plugin off until the user fills it in. So an agy user with a remote server
sets `SUBSPACE_WS_URL` and `SUBSPACE_TOKEN` in the environment that agy starts
in. Every process that inherits that environment gets the credential.

## Goals

- One configuration that the relays of both harnesses read, with no secret in
  the environment.
- The relay uses a credential file only if other users cannot read it.
- The deprecated `NOTIFICATIONS_` sources go away.

## Non-goals

- **Other relay settings in the file.** The file holds only the URL. Other
  keys can come later.
- **Checks on the directory.** The relay checks the token file, not the
  directories above it.
- **A file for the server.** The server keeps its own settings.

## The files

The configuration directory is `$XDG_CONFIG_HOME/subspace`, else
`~/.config/subspace`. An empty `XDG_CONFIG_HOME` counts as not set.

**`config.toml`** gives the URL:

```toml
server_url = "wss://subspace.example.com"
```

- `server_url` has the same name as the plugin option. An empty string counts
  as not set.
- The relay reads the file only if no earlier source gives the URL.
- If the file does not exist (and is not a link), the step gives no value.
- If the file exists but the relay cannot use it, the relay does not connect.
  It does not use a later step, because the default URL can be a different
  server. The reasons: it is a dangling link, it is not a regular file, it
  cannot be read, it is not valid TOML, or `server_url` is not a string. The
  error names the file and the reason. A TOML error gives the line and the
  column, not the text.
- For each other key, the relay logs a warning without the key name (a key can
  hold a pasted secret). For a `token` key, the warning says that the relay
  does not read a credential from `config.toml`, and gives the path of the
  token file.
- The relay does not check the mode of `config.toml`. It holds no secret.

**`token`** gives the credential. The content is the credential, with
leading and trailing white space removed.

- If the file does not exist (and is not a link), the step gives no value.
- Else the relay uses the file only if all of these are true, after it follows
  links:
  - it is a regular file;
  - its owner is the user that runs the relay;
  - its mode gives no permission to the group or to others (`0600` and
    `0400` pass);
  - the relay can read it;
  - it is not empty.
- If one check fails, the relay has no credential. It does not use a later
  step: a later step can be the master token of a different server. The
  no-credential error names the file and the reason. For a mode problem, it
  gives the mode and the command `chmod 600 <path>`.
- The relay opens the file without blocking and checks the open file, so a
  FIFO cannot stop the relay and a replaced file cannot pass the checks.

## Resolution order

The first step that gives a value wins. The relay resolves again before each
connection attempt, so a change to a file applies at the next reconnect.

**URL:**

1. `SUBSPACE_OPTION_WS_URL` (the `server_url` option, Claude Code only)
2. `SUBSPACE_WS_URL`
3. `server_url` in `config.toml`
4. `ws://127.0.0.1:8137`

**Credential:**

1. `SUBSPACE_OPTION_TOKEN` (the `token` option, Claude Code only)
2. `SUBSPACE_TOKEN`
3. The token file
4. The server's token file, only if no step gives a URL. See
   [The server's token file](2026-11-11-relay-credentials.md#the-servers-token-file).
   A URL in `config.toml` is a URL setting and turns this step off.
5. None

The environment comes before the files, so a user can override a file for one
launch. The option comes first, as before.

## Removed sources

The relay no longer reads:

- `NOTIFICATIONS_WS_URL`, `NOTIFICATIONS_WS_HOST`, `NOTIFICATIONS_WS_PORT`
- `NOTIFICATIONS_TOKEN`
- `<NOTIFICATIONS_DATA_DIR>/token` (default `~/.claude/notifications/token`)

If one of the variables is set, the relay logs one line that gives the
replacement, for example `NOTIFICATIONS_TOKEN is no longer read: use
SUBSPACE_TOKEN or the token file (~/.config/subspace/token)`. If the relay has
no credential and the old token file exists, the no-credential error says
that the relay no longer reads it, and gives the new path.

The relay reads `NOTIFICATIONS_DATA_DIR` only to find the old token file for
that error.

## Logs

The source lines name the file, for example `URL from the config file
(/home/user/.config/subspace/config.toml), credential from the token file
(/home/user/.config/subspace/token)`.

The mixed-source warning applies when the URL and the credential come from
different kinds of source. The kinds are: an option, the environment, the
configuration files (`config.toml` and the token file are one kind), and the
server's token file. The default URL is not a source. So a URL in
`config.toml` with `SUBSPACE_TOKEN` gives the warning, and a URL in
`SUBSPACE_WS_URL` with the token file gives it too.

## Errors

The no-credential error depends on the harness. Claude Code:

```
subspace: no credential. Set the plugin's token option
(/plugin configure subspace@subspace), SUBSPACE_TOKEN, or the token file
(/home/user/.config/subspace/token, mode 0600).
```

agy:

```
subspace: no credential. Put it in the token file
(/home/user/.config/subspace/token, mode 0600), or set SUBSPACE_TOKEN.
```

Then, if one applies:

- The token file reason, for example `The token file (…) is not usable: its
  mode is 0644. Run chmod 600 /home/user/.config/subspace/token.` The
  server's token file lines do not appear, because that step did not run.
- The server's token file lines of the earlier spec.
- The old token file line.

## Setup

```bash
mkdir -p ~/.config/subspace
printf 'server_url = "wss://subspace.example.com"\n' > ~/.config/subspace/config.toml
(umask 077; cat > ~/.config/subspace/token)   # paste the credential, then Ctrl-D
```

A relay and a server on one machine still need no setup.

## Compatibility

No change to the wire protocol, so the plugin works with the deployed server.
A deployment that still sets a `NOTIFICATIONS_` name must switch to the
`SUBSPACE_` name or to the files.

## Tests

- Each URL step and each credential step, and their order: an option over
  the environment, the environment over a file.
- `XDG_CONFIG_HOME` moves both files.
- `config.toml`: an empty `server_url`; an unknown key and a `token` key log a
  warning without the key or the value; a file that is not valid TOML, a
  `server_url` that is not a string, a directory, and a dangling link each
  stop the connection with an error that names the file.
- A URL in `config.toml` turns off the server's token file.
- The token file: `0600` and `0400` pass; `0640` and `0604` fail with the
  mode and the `chmod` advice; a directory, a FIFO, an empty file, a dangling
  link, and a file of another owner fail; a link to a good file passes. A
  failed token file does not fall through to the server's token file.
- The mixed-source warning for each pair of kinds.
- A removed name logs its line and has no effect.
- The no-credential error for each harness, and with the old token file.
- No credential value in the logs, the errors, or a `repr`.
- Relay harness: the end-to-end test connects with only the two files.

# Credential hashes from files

Status: draft. Date: 2026-11-19.

This spec lets an account credential in the accounts file take its hash
from a separate file. Read the accounts file format in
[2026-10-10-remote-agent-mcp.md](2026-10-10-remote-agent-mcp.md) and the
identity model in [2026-10-10-identity.md](2026-10-10-identity.md).

## Problem

A credential in the accounts file is an `[[account.credential]]` table with
an `id` and the `secret_sha256` of its secret. The server keeps only the
hash. The token (`ssp_<id>_<secret>`) goes to the client.

In some deployments, the accounts file is static and kept in version
control, for review. A provisioner (for example OpenTofu) creates the
credentials, and it can write only secrets. It cannot edit the accounts
file. So the hash must be written into the file by hand, and the credential
cannot be created with no human step.

The webhook entries already solve the same problem for their keys:
`key_file` names a file that holds the key, so that the key can come from a
mounted secret.

A second problem is in the current code. When the hash of a credential
changes, the server does not close the connections that used the old
secret. The check after a reload compares only the account, the credential
id, and the expiry. So a rotation by an edit of `secret_sha256` leaves the
old sessions open.

## Goals

- A credential can take its hash from a file that a provisioner writes. The
  accounts file stays static and gives only the file's path.
- A hash file that is missing or not valid disables only its credential.
  The server starts, and the other credentials work.
- A change to a hash file takes effect without a restart, on the same check
  as a change to the accounts file.
- A change of hash closes the connections that used the old secret, for
  `secret_sha256` and for `secret_sha256_file`.

## Non-goals

- **The token in a file.** The server stores only hashes. This spec does
  not change that.
- **Credential creation in subspace.** The provisioner creates the secret.
  `scripts/new-credential.py` stays for manual use.
- **Rotation on the client.** A client reads its token as it chooses. See
  [Rotation](#rotation).
- **The accounts file check.** The server keeps its current check of the
  accounts file (time and size).

## Format

`[[account.credential]]` gets one new key, `secret_sha256_file`:

```toml
[[account.credential]]
id = "k3j9x2m4p7qa"
secret_sha256_file = "/etc/subspace-keys/credential-sha256-ci"
expires_at = 2027-01-01T00:00:00Z  # optional
```

These are errors in the accounts file:

- A credential with both `secret_sha256` and `secret_sha256_file`, or with
  neither.
- A `secret_sha256_file` that is not an absolute path.
- Two credentials with the same `secret_sha256_file`. Both ids would accept
  one secret.

An error in the accounts file has the current effect: at startup the server
does not start, and at a reload only the master token is accepted until the
file is fixed. The parse uses only the text of the accounts file. So the
check for a duplicate credential id, and the checks above, do not depend on
whether a hash file exists.

The hash file holds the SHA-256 of the secret part of the token: the same
value as `secret_sha256`. The server reads at most 1024 bytes. The content
is valid if it is ASCII, and if it is exactly 64 lowercase hex digits after
the server removes ASCII white space from the start and the end. Any other
content is "not a valid hash", for example upper-case hex, a `sha256sum`
line with a file name, or a longer file.

Mount a secret as a volume, not with `subPath`. With `subPath`, a changed
secret does not reach the file.

## Hash file state

At each load, the server reads each hash file once. The result is the
file's **state**: the hash, or one of the reasons `missing`, `unreadable`,
`not a regular file`, and `not a valid hash`.

- The server opens the file without blocking, and follows links, because a
  mounted secret is a link. It uses the file only if the open file is a
  regular file. A FIFO, a device, or a directory is `not a regular file`.
- A credential whose state is a hash is enabled with that hash.
- A credential whose state is a reason is **disabled**. No token matches it.
  The account exists, with its other credentials and its webhooks.
- The server logs one line for each disabled credential: the account id,
  the credential id, the path, and the reason. For an error from the system,
  the reason is the error's type name. The line never gives the file's
  content.

A missing hash must not stop the server, or block the other accounts. A
hash file usually comes from an optional secret.

## Reload

The server checks the accounts at the same times as now: on its interval
(`SUBSPACE_ACCOUNTS_CHECK_SECONDS`), and when a client connects. With this
change, the check also reads each hash file.

The check reads each hash file once and gets its state. The server loads
the accounts again if the accounts file changed, or if the state of a hash
file is different from the state at the last load. A change from a hash to
a reason is a change, and so is a change from a reason to a hash. The load
uses the states that the check read. It does not read the files again. So a
write between the check and the load cannot leave an old hash active: the
next check reads the new content and sees a change.

The server reads the hash files in a worker thread, so that a slow file
system does not stop the event loop. A read that does not finish in 5
seconds gives the state `unreadable`, and the credential is disabled.

Only one check runs at a time. The server holds one lock from the first
read of a check until the check has published its result. A check that
starts while another one runs waits for it. Without this rule, an older
check could finish last and publish an old hash after a newer check removed
it.

Authentication uses the result that the last check published. The hash
that a connection records comes from that same result.

## Connections and changed hashes

When a connection authenticates with a credential, the server records the
credential's hash on the connection. After each check, the server closes a
connection if any of these is true:

- The account or the credential no longer exists, or the credential has
  expired. This is the current rule.
- The credential is disabled.
- The credential's hash is not the hash that the connection recorded.

The server closes the connection with the unauthorized close code, as now.
The master token has no hash in the accounts file, and this rule does not
apply to it.

## Rotation

To rotate a credential, the provisioner writes a new secret and a new hash.
The server takes the new hash at its next check, and closes the
connections that used the old secret. A client that reads its token only at
startup gets "refused" until it restarts. A deployment that rotates
credentials therefore restarts the client in the same change.

The gateway keeps the result of a token check for
`SUBSPACE_GATEWAY_TOKEN_CACHE_SECONDS`. A gateway client can therefore get
a refusal for a new token, or a success for an old one, for up to that
time.

## Tests

- **Parse:**
  - `secret_sha256_file` alone is valid.
  - Both keys, neither key, a relative path, and two credentials with the
    same path are errors in the accounts file.
  - A duplicate credential id is an error, also when the hash file of one
    of the two is missing.
- **State:**
  - A valid hash file gives a working credential.
  - Each of these disables only its credential: a missing file, an
    unreadable file, an empty file, a file larger than 1024 bytes, a binary
    file, upper-case hex, `sha256sum` output, a FIFO, and a directory. The
    server starts, and another account's credential still works.
  - A FIFO does not block the server.
  - The log line has the account id, the credential id, the path and the
    reason, and not the file's content.
- **Reload:**
  - A changed hash file reloads the accounts at the next check, also when
    the file's time and size do not change.
  - A hash file that is created after startup enables its credential.
  - A hash file that becomes missing or unreadable disables its credential.
  - A file that changes between the check and the load is seen at the next
    check, and its old hash does not stay active.
  - Two checks that start together run one after the other. A check that
    read an old hash cannot publish after a check that read the new hash.
- **Connections:**
  - A changed hash under the same credential id closes the connection that
    used the old secret. The old token then fails, and the new token works.
  - This also applies to an edit of `secret_sha256` in the accounts file.
  - A disabled credential closes its connections.
  - Each close uses the unauthorized close code.
- **End to end:** the relay connects with a token whose hash is only in a
  file.

## Documentation

- `docs/specs/2026-10-10-remote-agent-mcp.md`: the accounts file example
  shows `secret_sha256_file` as an option.
- `server/README.md`: the accounts section describes `secret_sha256_file`,
  a disabled credential, and the volume mount.
- `scripts/new-credential.py`: the help says that its hash can also go into
  a file for `secret_sha256_file`.

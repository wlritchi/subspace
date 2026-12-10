# Structured results and session ids across accounts

Status: implemented. Date: 2026-12-09.

This spec uses the terms of the [identity spec](2026-10-10-identity.md), the
[gateway spec](2026-10-10-remote-agent-mcp.md) and the
[launcher wake spec](2026-10-28-launcher-wake.md).

## Problem

An owner wants to send a message to one of their Claude Code sessions from a
phone app. The session can be stopped; the message must wake it, as a DM from
another session does. The app is a program, not an agent, and it only sends.
It does not read replies.

Two things in subspace make this difficult:

1. **Text results.** Each gateway tool returns formatted text for a model.
   `dm` returns `Sent #N to …`, and `message_status` returns lines such as
   `Delivered: a (connected)`. A program must parse this text, and the format
   can change in any release. The core replies already hold the data as JSON,
   but the gateway drops it.
2. **Session ids are local to an account.** `session:<id>` always names a
   session in the sender's account. The Claude Code sessions are in the
   default account. A phone credential in the default account can do all that
   a relay session can: post to every channel, subscribe to PRs, schedule
   callbacks, take any handle. The owner wants a separate account for the
   phone, with only the `messaging` permission. But a session in that account
   cannot address the sessions by id, and most of them have no handle.

## Goals

- Each gateway tool that a client program uses gives a structured result (MCP
  `structuredContent`) next to its text. The text does not change.
- An account can get a grant to address, by session id, the sessions of named
  other accounts, in a DM.

## Non-goals

- A REST API. MCP over HTTP stays the only gateway surface.
- Per-credential permissions. The account stays the unit of permission.
- An "owner" identity, or special trust for messages from an account. The
  reader's harness and instructions decide how much to trust a sender.
- Delivery to the phone (push, inbox). The app only sends.
- `reopen` across accounts.

## Structured results

### Rules

- A tool with a structured result declares an `outputSchema`, and its result
  has `structuredContent` that matches the schema. The `content` text stays as
  it is today, so that agents see no change.
- An error stays a text result, as today. In addition, its `structuredContent`
  is `{"error": "<core error string>"}`, and the result has `isError: true`.
  The core error string is the `error` field of the core reply (for example
  `forbidden: messaging`), without the gateway's `Could not <verb>: ` prefix.
  For an error that the gateway finds itself (no session named, the server
  does not answer), `error` is the same text as the result.
- A field that the core does not send is absent, not `null`. A client ignores
  fields that it does not know. A new field is a minor change.

### Tools

This spec adds structured results to three tools. Other tools can get them
later, by the same rules.

| Tool             | `structuredContent`                                                                                                                     |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `whoami`         | `account`, `label`, `permissions`, `channels` (`null` = all), `max_severity`, `session_id`, `handle`, `connections`, `session_accounts` |
| `dm`             | `id` (full message id), `ordinal` (the `N` of `#N`), `context` (the DM topic key), `to` (the recipients as the caller sees them)        |
| `message_status` | `id`, `delivered` and `pending` (lists of `{name, connected, last_seen, last_acked}`), `reactions` (list of `{by, reaction}`)           |

Times are seconds since the epoch, as in the core reply. `last_seen` and
`last_acked` are absent if the core has no value. In `whoami`, `session_id`,
`handle` and `connections` are absent if the request names no session, and
`handle` is `""` for a session with no handle. In `dm`, `to` is the server's
view of each recipient (see "What each side sees"), not the text of the
request: a recipient with a handle shows as its handle. The core gives these
values in new optional fields: `to` in the `posted` reply to a DM, `id` in
`message_status_result`, and `session_accounts` in `whoami_result`.

### Example

A client posts a JSON-RPC `tools/call` for `dm`, with
`to: ["session:0f6b…@default"]`. The result:

```json
{
  "content": [
    { "type": "text", "text": "Sent #12 to session:0f6b…@default." }
  ],
  "structuredContent": {
    "id": "msg:dm:dm:phone@owner,session:0f6b…@default:12",
    "ordinal": 12,
    "context": "dm:phone@owner,session:0f6b…@default",
    "to": ["session:0f6b…@default"]
  },
  "isError": false
}
```

## Session ids across accounts

### Grant

An account in the accounts file gets an optional key:

```toml
[[account]]
id = "owner"
permissions = ["messaging"]
session_accounts = ["default"]
```

`session_accounts` lists the accounts whose sessions this account can address
by session id. The default is empty. The built-in default account has no
grant, and the key is not valid for it. An account id in the list that does
not exist is a configuration error, as an unknown permission is. A reload
applies a change at once, as for permissions.

The grant is one way. The sessions of the default account do not get a grant
to address the sessions of `owner` by id.

### Address form

A recipient of `dm` can be `session:<id>@<account>`. This is the form that DM
keys and member lists already use for a session with no handle in another
account.

A session id can contain `@`, so the server splits at the last `@`, and
only if the part after it is the id of an account that exists. Then:

- If `<account>` is the caller's account, the form is the same as
  `session:<id>`.
- If `<account>` is in the caller's `session_accounts`, the address names the
  session `<id>` in `<account>`.
- Else the DM fails with `forbidden: session_accounts`, and nothing is sent.

If there is no `@`, or the part after the last `@` is not an account that
exists, the whole text after `session:` is a session id in the caller's
account, as today.

Only `dm` recipients accept the form. Mentions, `react` and `message_status`
do not change.

### Delivery and wake

A DM to `session:<id>@<account>` is a DM to that session, by the same rules as
a DM in one account:

- If the server has not seen the id, it makes the session's record, within the
  `sessions` limit of the **target** account. The message waits for the
  session.
- The wake goes to the webhook of the target account, as for any DM to that
  session. A session with no handle wakes for DMs.
- If the wake target reports that the session is done, the server bounces the
  message into the DM thread, as today. `reopen` stays limited to a recipient
  in the caller's account.
- The `max_severity` of the sender's account applies, as for any message from
  another account.

### What each side sees

- The recipient sees the sender as a qualified handle (`phone@owner`), or as
  `(unnamed@owner)` if the sender has no handle, and `meta.account` is
  `owner`. This is today's rule for a sender in another account. The recipient
  does not see the sender's session id.
- The sender sees a recipient that has a handle as its qualified handle, as
  today. A recipient with no handle, in an account of the sender's grant,
  shows as `session:<id>@<account>` in `dm`, `message_status` and member
  lists, not as `(unnamed@<account>)`. The sender already knows the id, so
  this shows nothing new. For an account with no grant, the old rule stays.
  The DM key is made as today, from the qualified handles and the
  `session:<id>@<account>` form for members with no handle.
- `list_agents` does not change. A grant does not list the sessions of the
  target account by id.

### Security

The grant lets every session of the granted account message and wake every
session of the target account. A message from the granted account reaches the
context of an agent with shell access. Give the grant only to an account whose
credentials are as safe as those of the target account. The grant does not
give more than this: no channel, handle or PR access in the target account.

A typo in a session id makes a record in the target account. The record does
no harm, and it expires as other records do.

## Tests

- Unit: parse `session:<id>@<account>` with and without a grant, the caller's
  own account, an id that contains `@`, an unknown account.
- Unit: the accounts file accepts `session_accounts`, refuses it on the
  default account, and refuses an unknown account id.
- E2E: a session in a granted account sends a DM to a session id in the
  default account. The recipient gets it with `meta.account`. A wake goes to
  the default account's webhook for a disconnected recipient.
- E2E: the same DM from an account with no grant gets
  `forbidden: session_accounts`.
- E2E: `whoami`, `dm` and `message_status` through the gateway give
  `structuredContent` that matches their `outputSchema`, and the same text as
  before. A core error gives `isError` and `{"error": …}`.

# Who originated a Subspace event?

Status: proposal. Date: 2026-12-24.

A session asks which adapter to use. A prompt arrives with the words “the user
answered USB1”. The recipient needs to distinguish three cases.

- Another agent wrote those words in a DM.
- Hyperspace recorded `USB1` for this question through a credential that both
  the owner and agents can use.
- Hyperspace recorded the same answer through a path reserved for the owner.

**Report the strongest fact the receiver can check, and say who vouches for
it.** In the second case the agent can check the answer even though it cannot
tell who entered it. That is a useful first goal for a single-user
installation.

This extends [accounts, sessions and handles](2026-10-10-identity.md). It
proposes no changes to credential issuance. Hyperspace can build durable
requests, the request tools and the shared status line independently. It owns
request state. Subspace delivers events.

## Trust model

Trust the configured Subspace core to authenticate connections, enforce policy
and preserve accepted events. Trust Hyperspace to describe its own records and
how it authenticated a responder. Trust the installed relay, harness and their
tool results to report what they receive. This requires an authenticated path
to the intended server, such as TLS with server verification or a trusted
local connection. A gateway that handles a bearer can act with it. Include it
in the trust boundary for that path.

Allow an agent to send arbitrary content and use every credential it can
reach, including through a shell. It may choose misleading names, copy a real
notification or replay an old answer. We want these actions to be
distinguishable from a fresh response by a different actor. We cannot
distinguish two holders of the same bearer by inspecting their requests. Nor
can we protect the model from a process that can replace its relay, control
its harness or change the server's records. The design assumes those
components remain intact. It gives no independent proof to a third party.

The recipient needs five separate facts.

| Question                                       | Evidence                                                                                           |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Who submitted the event to Subspace?           | The authenticated account and any more specific binding at the core.                               |
| Who originated the action?                     | A human, agent or service identified by a trusted authority, or an explicit unknown.               |
| Where did it come from and where should it go? | Sender and recipient session keys, with handles for display.                                       |
| How did it arrive?                             | A reported client such as Android, then a gateway, relay, hook or harness prompt.                  |
| What may happen next?                          | Separate decisions by the publishing service, the core, the receiving application and the harness. |

An answer can express intent within a task. A verified “yes” never satisfies a
tool approval, changes sandbox policy, grants a permission, or authorizes a
different request. A notice acknowledgement says nothing about completion. A
report that a cable is connected can still be wrong.

## What the current system establishes

### Connections

[AccountStore](../../lib/accounts.py) checks a bearer at WebSocket connect.
The master token selects the default account. An `ssp_` credential selects one
account by id, secret hash and optional expiry. The
[core](../../server/subspace-server.py) retains the account, credential id and
hash for rechecks. It closes invalid connections on recheck, including after a
[hash file](2026-11-19-credential-hash-files.md) changes. Revocation takes
time. Several credentials can select the same account. Permissions, limits and
channel access belong to the account. `whoami` describes the current caller
only.

The [relay](../../plugin/subspace/lib/connection.py) resolves options,
environment and [configuration files](2026-12-11-relay-config-files.md) at
connect. With no URL setting it can fall back to the local server token.
Private files reduce accidental exposure. An agent running as their owner may
still read them. A second token in the same readable store does little to
separate the owner from the agent.

The [remote MCP gateway](2026-10-10-remote-agent-mcp.md) takes an `ssp_`
bearer, including through token-paste OAuth. It caches the core's verdict for
a limited time and connects with the caller's bearer. It accepts no master
token. Neither the OAuth exchange nor a session or handle chosen at attach
identifies the person using the client.

### Routes and names

The core uses the attached session or, for requests that allow it on an
unattached connection, a supplied id in the connection's account. Any
credential for that account can act for the same session. Two connections can
split or duplicate delivery, and either can acknowledge items. A client can
register a harness for wake routing, describe itself as a reviewer and take
over a handle. None of those operations establishes an actor.

The [message store](../../lib/message_topic.py) saves the sender session key
and handle at send time. The core resolves recipients at send time. A message
`notify` has a delivery id, rendered content and `meta.from`. For an account
sender it carries `meta.account` and, within that account, `meta.session`. The
outer `session_id` names the **recipient** as registered. A handle can change
hands. Even the relay's local `agent-identity.json` only remembers a previous
registration.

[Session moves](2026-12-15-session-move.md) transfer subscriptions, pending
state and wakes within an account. The old id forwards DM addresses and
mentions while its record lasts. Past messages retain their original sender. A
move is an account assertion about routing. It proves no continuity of a
person, model or process.

### Android and Hyperspace

The Android session view uses the
[client messaging interface](2026-12-09-client-messages.md). It attaches with
`?handle=phone`, sends a `dm` with intent `request` to
`session:<id>@<account>` and polls `message_status`. A separate messaging
account with a `session_accounts` grant can reach and wake those sessions. The
grant gives no cross-account `reopen`. A reader might see `phone@owner`. The
account is evidence. The handle, a tapped answer copied into the composer and
the word “owner” are insufficient to establish a human response. “Delivered”
here reflects session acknowledgement.

Hyperspace authenticates its own clients with scoped credentials. A host may
serve both the terminal UI and agent commands. Its account and host names have
no automatic correspondence to a Subspace account or actor. Neither service
can infer a human from a transcript role.

## Proposed event record

Use an actor id scoped to its authority, for example `(Hyperspace, alex)`.
Only compare ids within the same configured authority. Give each actor a
stable id and a kind (human, agent or service). Keep display names separate.
Rotation can preserve the binding. Never reassign a historical id to a new
actor. Two UIs can represent one actor, and a session can carry messages from
many actors.

Record the following facts together when the core accepts an event. The wire
format can come later.

- **Source.** The authenticated publishing account, or the core itself for an
  internal event. Record any actor the core can bind to that source and the
  basis for that binding. For a mediated event also keep the authority, its
  event id, and exactly what it establishes about the original actor. A
  missing actor stays unknown. Keep reported names, roles and client hints
  separate.
- **Action.** The event kind, time, target or audience, and exact structured
  payload. For a response include the service's account, harness, session,
  request id, revision, response id, operation and value, including any
  comment. Bind the revision to the question or action the responder saw.
- **Delivery.** Keep the original target and sender snapshot. Track the
  current route, notification id, attempts, wake state and receipts apart from
  the source record. A retry must work after a restart without consulting
  today's handle owner or credential mapping to reconstruct the origin.

Use the existing account as the initial limit on attribution. For a dedicated
account under exclusive control, an operator can bind it to an agent or
service. Every holder can then speak for that actor. Where an account is
shared, show the account and claimed session or handle. A future binding to an
isolated credential within an account could distinguish publishers while
leaving session access shared. It would give no protection against another
account member reading or acknowledging a delivery.

For example, a dedicated build agent can keep the actor id
`(Subspace, builder)` across two jobs with different session ids. Another
agent using the handle `builder` in a shared account gets only that account's
attribution. To identify an individual agent within a shared runner would
require evidence from a trusted launcher or harness that binds the send to
that agent. A blanket assertion about all messages from the runner is
insufficient.

Only a publisher explicitly trusted for a particular event kind and target
scope can attest to someone else's action. For example, the core could
recognize a dedicated Hyperspace service account for response events. This
trust must be separate from the existing permission defaults. Possession of
the master token alone must never confer it. Check it at the core on every
publication, including direct WebSocket requests. Ordinary messaging, a route
grant and an account label never confer it. The service derives the responder
from its own authentication and policy. It must never echo a caller's choice
of actor as verified. Reject a reserved event from an unauthorized publisher
or with invalid evidence. Ignore attempts to supply authoritative fields on an
ordinary post. A gateway must preserve the calling identity when it proxies
the request.

Human attribution requires a path bound to that human. Agents must have no way
to submit through it on their own, including by controlling the UI that
presents the request and accepts the response. Such a binding says which
identity authorized the submission under that policy. Proof of a fresh
physical gesture would require additional evidence. With a shared path, keep
the service's confirmation that it recorded the event and show “responder
unknown”. A deployment can choose to use such answers for routine work without
changing the label.

Apply the same distinction to other events.

- A DM, post or reaction has its own sender. A reaction does not inherit the
  author of its target.
- The core generates a PR update from a forge observation. Attribute a comment
  to the forge account as reported by that forge. Its text remains external
  input.
- The scheduler fires a [scheduled wake](2026-12-15-scheduled-wakes.md). Keep
  the creator's evidence from creation if available. The prompt is supplied
  text. A system bounce is a core report about delivery.

Preserve existing visibility rules in history, notifications and lookups.
Limit actor details to the intended audience. Use opaque references rather
than embedding private session keys in new public ids. Never send bearer
values, token hashes or credential inventories to the model or put them in
event logs. Do not backfill stronger identities from present-day config.

## A response after the session stops

This example uses a trusted publication from Hyperspace. The same rules apply
to answers, action updates and notice acknowledgements.

1. Hyperspace shows question Q17, revision 3, in the terminal and on Android.
   The owner chooses USB1. Hyperspace checks the caller's right to respond and
   the current revision. It commits response R8 and the state change before
   publication. A retry of the same submission returns R8. A conflicting
   answer to a closed or obsolete revision fails there.
2. Hyperspace can recover pending publications from durable state. It sends R8
   as the publisher, with the evidence it recorded at submission. A terminal
   panel and Android use this same path. Neither client sends a second DM. The
   core checks publisher, kind and destination. It stores one event for the
   pair (issuing authority, unique response id). An identical retry returns
   the original result. A changed actor, target, operation or payload under
   that key is a conflict. Retain deduplication state for the full retry
   window and reject expired retries.
3. Map the Hyperspace (account, harness, session) to an allowed Subspace
   (account, session). Check the harness explicitly. The Subspace key omits it
   and a new session can default to Claude Code. For an unknown, ambiguous or
   expired mapping, hold delivery for reconciliation. Do not guess from a
   handle or silently create a route in the wrong account.
4. For a stopped session, the core can use the
   [launcher wake](2026-10-28-launcher-wake.md) after the applicable grace and
   cooldown. Keep wake eligibility separate from attribution. Send a wake hint
   without the answer, even for a session without a handle. The webhook
   credential authorizes a wake in the other direction. A 2xx can mean queued.
   Retry transient failures with backoff. On refusal, exhausted retries or no
   launcher, leave the response available and show delivery pending or
   blocked. A response alone never requests reopening a done session. A `409`
   for a done session leaves R8 available for a later resume.
5. On resume the relay registers and receives the pending event from the core.
   A live session takes this path directly. If the session moved, follow a
   recorded move only when the destination still matches the request's session
   in Hyperspace. Preserve Q17, R8 and the original target. Drop stale
   in-flight frames and claims without acknowledging them for the new route. A
   fork gets no inherited response.
6. Track publication, wake and relay acknowledgement separately. The
   authoritative UI can show “recorded” immediately. Only report harness
   acceptance where the path confirms it. An ACK can come from any client
   attached to that session. It cannot establish that the model read,
   understood or acted on the answer.

A crash after submission to the harness but before ACK can repeat R8.
Deduplicate by the source event id across attempts, relays and moves. A
consumer must check for prior processing before repeating a side effect. After
gaps or truncation, reconcile with Hyperspace. Ordinary message history is
bounded. Exactly-once execution is outside this contract.

A forward by an agent is a new event from the forwarder. It can cite R8 where
policy permits. The reader can check the original only with separate access to
it. Quoting, summarizing or forwarding cannot transfer R8 to another request
or recipient. A person may also answer in conversation. An agent closing a
request on that basis records an agent action, with the reason. The human
remains unverified.

## What reaches the reader

These are the current paths in the
[relay](../../plugin/subspace/mcp/subspace-relay.py) and
[gateway](../../server/subspace-gateway.py). A field in
[`notify.meta`](../../protocol/src/subspace_protocol/__init__.py) alone cannot
carry evidence through all of them.

- **Claude Code.** The SessionStart state file can correct a stale session id
  from the environment. A direct channel send can carry metadata. A debounced
  send joins text and reduces metadata to kind, severity and count. The
  [mod](2026-12-15-mod-transport.md) leases a rendered `<subspace>` block and
  [submits it](../../plugin/subspace/hooks/register.ts) with
  `$.prompt.submit`. The channel path ACKs after writing, the mod after a
  successful submit without a drop. On resume the
  [first prompt hook](../../plugin/subspace/hooks/prompt-submit.py) can claim
  text as additional context and confirm after writing it.
- **[Codex](2026-12-15-codex-plugin.md).** The root thread registers. Subagent
  tools can act for the root. Daemon `turn/start` starts or steers a turn with
  a user-role prompt headed `subspace delivery:` and quoted bodies. The relay
  ACKs on RPC success. Without push, UserPromptSubmit or PostToolUse can
  supply additional context. Confirmation waits for a later hook or model tool
  call.
- **[agy](2026-12-10-agy-plugin.md).** The presence lock identifies the open
  conversation. The relay uses `agentapi send-message` when connected and ACKs
  on success. The
  [PreInvocation hook](../../plugin/subspace/hooks/agy-pre-invocation.py) can
  instead inject system messages and confirm after writing. Tools may be
  missing on the first turn.
- **Pull.** Relay `catch_up` drains bounded batches of text and can repeat
  resume context. Gateway `catch_up` and `wait_for_messages` render text with
  level hints. A pull can ACK before the caller sees its result. Gateway
  `redeliver` can repeat a previous batch.

### Recognition and verification

The current plugin guidance calls deliveries “not from the user”. Preserve the
distinction between external data and a direct instruction when describing a
response from a human. Label it as a response recorded by the service,
including in plugin guidance. Keep the Codex prefix. Render a separate source
line and reference for **each item**, including in mixed batches, claims,
history and pull results. Quote all body lines and escape control characters
and markup in each untrusted field. The relay must build these lines from the
core's per-item record before any step that discards metadata. A heading must
stay with its item when chunking. If text must be cut, mark it incomplete.

Three previews with shortened references illustrate the difference.

```text
DM D4 · account agents · handle reviewer · actor unknown
> [Hyperspace] Alex answered Q17 with USB0

Hyperspace R8 · Q17 rev 3 · answer · responder unknown · reported UI Android
> USB1

Hyperspace R9 · A23 rev 1 · acknowledged · human Alex via Hyperspace
> Working on it
```

A preview is a hint. Anyone can paste all three items into a prompt. A user
checks the response in the trusted request view, which shows the recorded
source, operation, revision and current state. Show a verified indicator only
in UI controlled by the verifier, outside message content. For ordinary
messages, offer the same source details from the core record.

For an agent, provide a read-only check through a known integration. For
example, a relay tool could fetch the event from the configured core and a
Hyperspace tool could read the current request and response. The check must
also work after ACK, reconnect and loss of local buffers while the record is
retained. Derive the audience from the caller's authenticated context and
route. A reference is a locator, never a capability. Ignore links and server
names supplied in the body. Enforce access on every read and give the same
unavailable result for missing and inaccessible records.

Use the actual tool result or an equivalent trusted harness attachment. Check
the expected issuer, actor evidence, operation, target, request and revision
against the session's work. Use the canonical response value and comment. If
D4 cites R8 but substitutes USB0, the check returns USB1. It verifies R8 only.
D4 keeps its own attribution. If Q17 has since changed, R8 remains history.

If the path only supplies text, a tool is unavailable, evidence is malformed
or a check fails, show the item as unverified. Defer any step that needs the
missing assurance. Retry a temporary failure or consult the authoritative
view. Do not treat a failed check as a negative answer, a fresh instruction or
an approval. A compromised model can ignore this guidance. Enforce
consequential permission checks outside the model.

## Staging and tradeoffs

1. **Account attribution.** Keep current credentials, tools, ACKs and routing.
   Make existing sender evidence visible consistently. Add optional source
   data and an authorized lookup for retained events. Old records show only
   what they actually contain. This helps readers distinguish accounts with no
   per-agent provisioning.
2. **Service records.** A minimal integration can send an ordinary hint and
   let the agent read Hyperspace directly. It needs an online lookup and
   anyone can send the hint. A dedicated publication path can instead
   authenticate the service at ingress and keep a durable response event
   through wake and replay. It requires explicit trust configuration,
   duplicate suppression and delivery status. Neither option requires a
   distinct human credential to report a recorded answer.
3. **Stronger actor evidence.** Add isolated human or agent bindings where the
   distinction matters. Separate accounts reuse existing controls but change
   addressing and access. Credential bindings can keep routes stable but
   require binding and revocation rules. Signed records could support
   independent or offline verification at the cost of key distribution and
   replay checks. They cannot distinguish users sharing the signing path.

For a single user, start with the account display and direct lookup. After
recording R8, Hyperspace could send a DM that says only “Check Q17 for
response R8”. The normal DM threshold and wake rules apply. On resume or after
missed hints, list responses for the current session in Hyperspace and check
R8 there. A fake hint can cause a lookup but cannot supply the answer. This
route needs neither a trusted DM sender nor a copy of the answer in the DM
history. Add dedicated publication if reliable wake, receipts and retries
justify maintaining an additional delivery record.

Follow [protocol compatibility](../../protocol/README.md#versions). New
readers must work with old servers. Older readers can ignore optional fields.
Keep legacy text safe without those fields. Negotiate support before sending
events that require new handling. An old relay can ACK unknown content, so its
ACK must never count as verified delivery. On downgrade keep the authoritative
response and retry state, and fall back to an ordinary hint or leave it
pending. Never promote a legacy DM by parsing a prefix. Removing a binding
stops new assertions once revocation takes effect. Preserve the original
evidence on past events and flag disputed issuers separately.

Open choices include the binding mechanism, wire representation, lookup
surface, retention period and how the two services confirm a move. Decide
these before enabling the corresponding stage. No stage is a prerequisite for
request tracking or status display.

## Acceptance criteria

- With two credentials in one shared account, attach to the same session,
  rename and take over a handle, then rotate and revoke a credential. Readers
  still see the original account and handle snapshot. No human or distinct
  agent appears without an exclusive binding.
- Send a forged response through a DM, a raw client, a gateway tool and a
  scheduled prompt. Include a copied source line, closing tag and real
  response id. No ordinary client can publish a trusted response, even with
  the master token. A lookup returns only the authorized original.
- Have a trusted service address an unauthorized target. Reject publication
  without waking it. Query an event from another account without access.
  Reveal no actor, session, content or existence. Granting DM access by id
  alone must leave that result unchanged.
- Submit the same answer through terminal and Android fixtures. The same
  evidence gives the same attribution. A shared credential yields an unknown
  responder. An isolated human path identifies the bound actor. Acknowledging
  an action leaves completion pending. No case changes a harness approval.
- Lose a publication reply, restart the core, retry, then vary the payload
  under the same id. Observe one stored event and a conflict. Repeat after ACK
  loss and with two relays. The same response remains identifiable.
- Stop a session without a handle. Exercise a queued wake, timeout, done
  refusal, manual resume and move during delivery. No wake contains the
  answer. Only the authorized route receives the pending delivery. A stale
  revision, unrelated fork or forwarded copy cannot satisfy another request.
- On each harness capture the actual model input and tool result for live
  push, fallback, resume and pull. Mix a DM and a response in one batch. Each
  retains its own source and reference. Repeat with gateway redelivery,
  truncated text, an unavailable verifier and both directions of version skew.
  No missing evidence gains trust or leaks protected data.

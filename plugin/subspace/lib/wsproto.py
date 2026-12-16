# vim: filetype=python
"""Frame names for the relay's WebSocket to a subspace server.

Messages are JSON text frames over a WebSocket. Request/response messages carry a
`req_id` the server echoes back so the relay can correlate replies; `notify`
messages are server-initiated and carry no `req_id`.

The specification is the subspace_protocol package (protocol/ in the subspace
repo). The relay keeps its own copy of the names it uses, so that it has no
dependency on that package at run time. tests/test_unit_relay_protocol.py checks
that the two agree.

The plugin tracks main and can reach agents before the server it needs is
deployed. A new frame or field must be optional here: the relay must also work
with an older server that does not send it. See "Releases" in README.md.

The URL and the credential that the relay connects with are in connection.py.

stdlib only.
"""

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8137
# The server closes a connection with this code if it refuses the credential:
# at connect, or later if the credential is revoked.
UNAUTHORIZED_CLOSE_CODE = 1008

# relay -> server
REGISTER = "register"  # {session_id}            attach this connection to a session
ACK = "ack"  # {id}                              a delivered notification was handled
SUBSCRIBE_PR = "subscribe_pr"  # {req_id, session_id, owner, repo, number}
UNSUBSCRIBE_PR = "unsubscribe_pr"  # {req_id, session_id, owner, repo, number}
LIST_PR_SUBSCRIPTIONS = "list_pr_subscriptions"  # {req_id, session_id}
# Forgejo/Gitea PR subscriptions (additive; parallel a separate REST poller). Reuse the
# SUBSCRIBED / UNSUBSCRIBED / SUBSCRIPTIONS_RESULT reply frames — same shapes as GitHub.
# Multi-instance (additive): an optional `instance` alias field selects a named Forgejo
# instance; absent/"" is the default instance, byte-identical to v1. The server echoes
# `instance` back in its replies so the relay can detect an old server that ignored it.
SUBSCRIBE_FORGEJO_PR = (
    "subscribe_forgejo_pr"  # {req_id, session_id, owner, repo, number, instance?}
)
UNSUBSCRIBE_FORGEJO_PR = (
    "unsubscribe_forgejo_pr"  # {req_id, session_id, owner, repo, number, instance?}
)
LIST_FORGEJO_PR_SUBSCRIPTIONS = "list_forgejo_pr_subscriptions"  # {req_id, session_id}
# On-demand poll of a tracked PR (any session may ask; results reach subscribers as
# normal PR events). The backoff level is untouched unless the poll finds activity.
REFRESH_PR = "refresh_pr"  # {req_id, session_id, owner, repo, number}
REFRESH_FORGEJO_PR = (
    "refresh_forgejo_pr"  # {req_id, session_id, owner, repo, number, instance?}
)
# agent directory (Phase A)
REGISTER_AGENT = "register_agent"  # {req_id, session_id, name, description?, capabilities?, default_threshold?}
UNREGISTER_AGENT = "unregister_agent"  # {req_id, session_id}
LIST_AGENTS = "list_agents"  # {req_id, session_id}
SET_AVAILABILITY = "set_availability"  # {req_id, session_id, default_threshold}
# agent messaging (Phase B) — relay -> server
JOIN_CHANNEL = "join_channel"  # {req_id, session_id, channel, threshold?, topic?}
LEAVE_CHANNEL = "leave_channel"  # {req_id, session_id, channel}
POST = "post"  # {req_id, session_id, channel, body, intent?, severity?, mentions?}
DM = "dm"  # {req_id, session_id, to: [name...], body, intent?, severity?}
SET_THRESHOLD = "set_threshold"  # {req_id, session_id, context, threshold}
SET_CHANNEL_TOPIC = "set_channel_topic"  # {req_id, session_id, channel, topic}
LIST_CHANNELS = "list_channels"  # {req_id, session_id}
LIST_SUBSCRIPTIONS = "list_subscriptions"  # {req_id, session_id}
# receipts + reactions (Phase C) — relay -> server
REACT = "react"  # {req_id, session_id, target, reaction}
MESSAGE_STATUS = "message_status"  # {req_id, session_id, target}
# The reply comes after the pending items of the registered session were sent
# (or after a short wait), so a client knows that it has seen everything pending.
WHOAMI = "whoami"  # {req_id}
# Claude Code moved the conversation of from_session_id to session_id. Servers
# before this verb reply ERROR "unknown message type: move_session".
MOVE_SESSION = "move_session"  # {req_id, session_id, from_session_id}
# Scheduled wakes. Servers before these verbs reply ERROR "unknown message type".
# {req_id, session_id, prompt, at? | delay_seconds? | cron?, tz?, until?}
WAKE_CREATE = "wake_create"
WAKE_LIST = "wake_list"  # {req_id, session_id}
WAKE_DELETE = "wake_delete"  # {req_id, session_id, id}

# server -> relay
# NOTIFY meta optionally carries message-gating fields when kind=="message":
#   {kind:"message", context, level, threshold, from, intent, severity, mentions}.
# session_id is the session the connection was attached to when the frame was
# sent, so that a relay that re-registered can drop an earlier session's item.
NOTIFY = (
    "notify"  # {id, content, meta, session_id?}  deliver this to the agent, then ack
)
WAKE_CREATED = "wake_created"  # {req_id, id, next_at, tz, wakeable}
WAKE_LIST_RESULT = "wake_list_result"  # {req_id, wakes}
WAKE_DELETED = "wake_deleted"  # {req_id, id, deleted}
SUBSCRIBED = "subscribed"  # {req_id, pr, summary, merged, closed, instance?}
UNSUBSCRIBED = "unsubscribed"  # {req_id, pr, instance?}
SUBSCRIPTIONS_RESULT = (
    "subscriptions_result"  # {req_id, items:[{pr, instance?, merged, pending}]}
)
# polled=false carries `reason` (no connected subscribers / closed / rate limited);
# ERROR reports an unknown (never subscribed or already reaped) PR.
PR_REFRESHED = "pr_refreshed"  # {req_id, pr, instance?, polled, reason?, subscribers}
AGENT_OK = "agent_ok"  # {req_id, agent}          resulting record dict (or null/{name} for unregister)
AGENT_LIST = "agent_list"  # {req_id, agents}      [record-dict + "connected": bool]
# agent messaging (Phase B) — server -> relay (AGENT_OK acks leave/set_threshold/
# set_channel_topic; ERROR reports not-registered/unknown-name/invalid args).
CHANNEL_JOINED = (
    "channel_joined"  # {req_id, channel, members, topic, history: [msg...]}
)
POSTED = "posted"  # {req_id, id, ordinal, context, members}
CHANNEL_LIST = (
    "channel_list"  # {req_id, channels: [{name, topic, members, last_activity}]}
)
SUBSCRIPTION_LIST = (
    "subscription_list"  # {req_id, subscriptions: [{context, kind, threshold}]}
)
# receipts + reactions (Phase C) — server -> relay (AGENT_OK acks a react, carrying
# the reaction's own id; ERROR reports not-a-member / unknown message / invalid reaction).
MESSAGE_STATUS_RESULT = "message_status_result"  # {req_id, delivered: [name...], pending: [name...], reactions: [{by, reaction}]}
WHOAMI_RESULT = "whoami_result"  # {req_id, session_id}
SESSION_MOVED = "session_moved"  # {req_id, topics, pr_subscriptions, wakes?, handle}
ERROR = "error"  # {req_id, error}

# Realtime System

## Connection lifecycle

1. The client opens a Gateway WebSocket with optional query parameters
   (`v=1`, `encoding=json`, `compress=permessage-deflate|none`). Unsupported
   values fail the HTTP upgrade with `400 Bad Request`; `permessage-deflate` is
   downgraded to `none` when server compression is disabled or the client omits
   `Sec-WebSocket-Extensions: permessage-deflate`.
2. Gateway sends `hello` with a 45-second heartbeat interval plus negotiated
   `protocol_version`, `encoding`, and `compression`.
3. The client sends `identify`, or `resume` with a session ID and sequence.
   Native clients provide an access token in `token`; browsers obtain a
   single-use ticket from API and provide `gateway_ticket`.
4. Gateway selects a ready Session node from etcd. For resume, it reads the
   owner from Redis and validates the node generation through etcd.
5. Gateway opens `SessionService.Connect` and forwards the first request.
6. Session verifies the access token or atomically redeems the ticket through
   Authenticator.
7. Session returns a sequenced `ready`, or replays missing events followed by
   `resumed`.
8. Presence updates, detach, and server events use the same stream; Gateway
   handles `heartbeat` frames locally and batches sequence checkpoints
   to Session.

A WebSocket connection and a logical Session are separate objects. Gateway IDs
include a generation so stale instances can be rejected.

## Presence updates

Clients may set the logical Session's initial Presence in `IDENTIFY` (opcode
`2`):

```json
{
  "op": 2,
  "d": {
    "gateway_ticket": "...",
    "device_type": "desktop",
    "status": "online",
    "client_state": "foreground"
  }
}
```

An omitted `status` preserves the existing user preference, initializing it to
`online` only when no preference exists. An omitted `client_state` defaults to
`foreground`. When present, `status` accepts only `online`, `idle`, `dnd`, or
`invisible`; `client_state` accepts only `foreground` or `background`.
`offline`, `null`, non-string values, empty strings, and unknown values are
invalid. An IDENTIFY status is only an initialization hint and never overwrites
an existing preference.

After the connection is established, opcode `3` partially updates the
user-level status preference and/or the current logical Session's client
state. Omitted fields retain their current values, and at least one field is
required:

```json
{"op":3,"d":{"status":"idle"}}
{"op":3,"d":{"client_state":"background"}}
{"op":3,"d":{"status":"invisible","client_state":"foreground"}}
```

`status` normally comes from a user-facing status selector and is shared by
all of the user's Sessions. Clients should derive the per-Session
`client_state` automatically from page visibility, window focus, or the
application lifecycle. Public presence is offline with no live Sessions,
offline when the shared preference is `invisible`, and otherwise equals the
shared preference. `RESUME` retains the logical Session's client state.

Gateway reports invalid input with stable `error` event codes:
`presence_update_empty` for an empty update, `presence_status_invalid` for an
invalid status, and `presence_client_state_invalid` for an invalid client
state. Session and the internal Presence service also reject invalid values
that bypass Gateway with `InvalidArgument`.

The `ready` payload includes extended role metadata (`color`, `hoist`,
`mentionable`), extended channel metadata (`rate_limit_per_user`, `nsfw`),
`notification_settings` (the user's Guild and channel mute/notification
preferences), and DM channel activity fields (`last_message_id`,
`last_activity_at`), in addition to `presence_preference` containing the current
user's private `status` and preference `version`, plus a `presences` array for
the current user and every
unique DM peer, but not all members of the user's Guilds. Each item contains
`user_id`, aggregate `status`, `last_seen_at`, and `version`. IDs and versions
are decimal strings in WebSocket JSON. Clients keep the greatest version seen
per user: apply a later `presence.updated` event only when its version is
greater than the READY or previously applied version. This makes events
buffered during READY assembly safe even when the snapshot and event describe
the same aggregate transition.

A private `presence.preference.updated` dispatch synchronizes a changed
preference to all Sessions belonging to the user. It contains `status` and its
own monotonic `version`, travels only through the user route, and is not exposed
to Guild members or friends. Public `presence.updated` continues to project
`invisible` as offline. Session nodes deduplicate one public transition across
overlapping Guild and user routes before WebSocket delivery; clients still
deduplicate by version for replay and at-least-once delivery.

## Replay

Replayable dispatches receive monotonically increasing sequence numbers. Each
session retains at most 2048 entries. Heartbeats carry the highest processed
sequence; ACK progress is monotonic and releases the acknowledged prefix.

Resume fails when the requested sequence is below the replay floor, beyond the
server sequence, or the detached session has expired. Replay is memory-only and
cannot move between nodes.

## Routing and permissions

IDENTIFY creates user and Guild routes. Dispatcher routes Guild messages and thread events to candidate Session nodes
by Guild, passing any `parent_channel_id` as `visibility_channel_id`. Session
checks its revisioned per-user visibility snapshot against
`visibility_channel_id` (keeping `stream_sequence` watermarks independent per
thread `channel_id`) before delivering to all of that user's local logical
sessions. Access events capture prior channel visibility, invalidate and
rebuild affected snapshots with bounded concurrency, and are delivered to the
union of previous and current viewers. Rebuilds fail closed; a failed rebuild
produces one sequenced `session.reconcile` hint for the current invalid snapshot
generation. Membership removal or ban events are sent before the user's Guild
index is revoked.

For `user.profile.updated`, Dispatcher loads shared Guilds, non-blocked
relationships, and existing DM peers, then also includes the profile owner's
user route. Session deduplicates each local recipient by event ID across Guild
and direct-user paths before delivering the full profile snapshot.

## etcd directory and Redis keys

- `/cordis/session/nodes/{node_id}`: leased etcd key containing generation,
  RPC address, and ready/draining state;
- `session:owners:{session_id}`: logical Session owner;
- `gateway:routes:users:{id}:nodes`;
- `gateway:routes:guilds:{id}:nodes`.

Route members contain node ID and generation. Redis TTLs, etcd leases, and
read-time generation validation remove stale processes.

Domain services publish `{t,d}` envelopes to Kafka. Dispatcher uses an
independent consumer group and loop for each domain topic, plus one long-lived
serial worker for each currently assigned partition. It resolves routes and
invokes target Session nodes concurrently (bounded) through a shared
connection pool. A retry blocks only its own partition; other partitions and
topics continue consuming. Session filters Guild messages with visibility
snapshots, applies process-local sharded `idempotency_key` deduplication and
`stream_sequence` watermarks, assigns sequence, stores replay, and writes a
response to Gateway. Delivery remains at least once across restarts, so
clients should still tolerate rare duplicates.

Transient events such as `typing.started` set `EventEnvelope.ephemeral = true`.
Dispatcher drops them on dispatch errors instead of retrying Kafka, and Session
skips deduplication, watermarks, sequence assignment, and the replay buffer,
dropping frames silently when a binding's send queue is full. Gateway omits the
`s` field when `sequence == 0` and does not advance `highestSequence`.

## Voice State Routing and READY Bootstrap

- **READY payload**: `READY.guilds[].voice_states` contains active voice states restricted to voice channels visible to the connecting user.
- **Dispatcher routing**: `voice.state.updated` is a canonical event routed to Guild Session nodes via `DispatchGuildEvent`.
- **Session visibility filtering**: Session always delivers `voice.state.updated` to the target user. For other Guild members, Session verifies channel visibility:
  - Visible destination `channel_id`: original payload delivered.
  - Hidden destination `channel_id` with visible `previous_channel_id`: payload delivered with `channel_id` masked to `""` so private channels are never leaked while departure from the public channel is reflected.
  - Neither visible: event dropped.
  - Visibility reload outage: fail closed and emit deduplicated `session.reconcile`.

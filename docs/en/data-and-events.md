# Data Storage and Events

PostgreSQL ownership is divided by service: User owns users/profiles,
Authenticator owns authentication sessions and `email_change_tokens`, Guild
owns guild domain tables (including `guild_audit_logs`,
`guild_members.communication_disabled_until`, `guild_roles.{color,hoist,mentionable}`,
`guild_channels.{rate_limit_per_user,nsfw}`, and `pg_trgm` member-search indexes),
Media owns `assets` (including `ready_at` and `unreferenced_at`) and
`asset_references`, and Message owns messages (including `mention_channel_ids`
and FTS/`pg_trgm` search indexes), mentions, serialized attachment data,
`message_reactions`, `channel_pinned_messages`, `channel_threads`,
`thread_members`, `dm_channels` (with `last_message_id` and `last_activity_at`),
and `user_notification_settings`. Message uses a transactional outbox for durable
event delivery and publishes `typing.started` directly to Kafka best-effort.

SQL migrations are embedded into service binaries and applied lexicographically
by `pkg/migration.Apply`; `*.down.sql` is skipped. Cross-table integrity is
mostly enforced by application logic rather than foreign keys. Active soft
deleted entities generally use `deleted_at = 0`.

Stores are interfaces. All five PostgreSQL domain stores (Message, User,
Authenticator, Media, and Guild) use the native pgx API (`*pgxpool.Pool` and
`pgx.Tx`) and receive query tracing from `otelpgx`.
`pkg/database.NewPostgres` (wrapped with otelsql) is currently used only by
the `pkg/migration` runners. User, Guild, and Message roll back on errors and
panics. Tests inject fake stores and other dependencies.

Entity IDs use Snowflake with a 2025-01-01 epoch, a node derived from a
non-loopback IP hash, 16 node bits, and 8 step bits. Event JSON encodes 64-bit
IDs as strings to preserve JavaScript precision.

Kafka events use:

```json
{
  "t": "message.deleted",
  "d": {
    "id": "123",
    "channel_id": "456",
    "revision": 3,
    "deleted_at": 1784190002000
  }
}
```

Stable names live in `pkg/realtime` and use dot-separated hierarchy.
Message created/updated events carry the parsed mention set
(`mention_user_ids`, `mention_role_ids`, `mention_channel_ids`,
`mention_everyone`) and, for updates, a best-effort previous set. Thread events
and messages emitted inside threads carry `parent_channel_id` so Dispatcher and
Session check parent-channel visibility while preserving per-thread ordering. The Message service's mention expansion consumer
(`cordis.message.mentions.v1`) reads the same transactional outbox event topic,
so role and `@everyone` targets are materialized from the same reliable event
stream that delivers events to clients; see
[mention-expansion.md](mention-expansion.md).
Guild channel list responses expose a Guild-level `channel_layout_revision`.
Create, delete, parent-move, and reorder events carry the committed layout
revision in addition to each channel's own `revision`; stale structural
requests are rejected rather than replayed.

Presence does not use an outbox. After the business transaction commits,
Presence publishes public transitions and private preference changes
best-effort to `cordis.presence.events.v1`. Presence persists the relevant
versioned state before publishing and uses that same version as the event
idempotency key. Publish failure is logged and does not fail the already
committed RPC, so database and Kafka delivery are not atomic.

Guild uses a PostgreSQL transactional outbox. Guild transactions insert
outbox rows together with the business changes, and a separate relay publishes
them to `cordis.guild.events.v1`. Every guild event uses the guild ID as both
the stream key and Kafka key; `access_revision` is captured inside the writing
transaction and the envelope carries `stream_sequence` alongside the existing
`idempotency_key`.

User uses a PostgreSQL transactional outbox. Profile and relationship
transactions insert outbox rows together with the business changes, and a
separate relay publishes them to `cordis.user.events.v1`. All user events use
the recipient user ID as both the stream key and Kafka key; fanout records of
one logical event share `event_id` and are distinguished by `delivery_index`.
The envelope carries `idempotency_key` (the logical `event_id`),
`stream_sequence`, and `delivery_index`.

Message uses a PostgreSQL transactional outbox. The business transaction
inserts outbox rows together with message state changes, and a separate relay
publishes them to `cordis.message.events.v1`. Message events
(`message.created`, `message.updated`, `message.deleted`,
`message.deleted.bulk`, `message.reaction.added`, `message.reaction.removed`,
`message.pinned`, `message.unpinned`, `thread.created`, `thread.updated`,
`thread.deleted`, and `dm.channel.created`) use `channel_id` as both the
stream key and Kafka key. Reaction and typing payloads use `actor_user_id` for
the acting user so `user_id` stays reserved for DM recipient routing.
Read-state events (`message.read.updated`) and notification setting updates
(`notification.setting.updated`) use the separate read-state outbox; read-state
events key by `user_id:channel_id`, while notification updates key by `user_id`;
Dispatcher routing still uses the payload `user_id`. The envelope carries
`idempotency_key` (the logical `event_id`), `stream_sequence`, and
`delivery_index`; fanout records of one logical event share `event_id` and are
distinguished by `delivery_index`.

The User, Guild, and Message outbox relays expose `/livez`, `/readyz`, and
`/metrics` on internal probe ports (defaults `6071`, `6072`, and `6070`),
exporting Prometheus metrics for publish/fail/delete counts, scan errors, batch
duration, and repeated failure alerts. If `pg_advisory_unlock` fails or reports
the lock was not held, the relay destroys the physical connection so a session
advisory lock cannot leak back into the pool.

Guild's `guild_member_profiles` table is a local search projection, not the
source of truth for User profiles. It stores username, Guild nickname, profile
name, and avatar data for active members; membership removal deletes the
projection row in the same transaction. User profile events update related
rows best-effort, and the Guild startup rebuild can repopulate the projection.
`CreateGuild` commits a placeholder projection row before its best-effort User
profile hydration, so a temporary User outage does not fail Guild creation.
The profile projector consumes `cordis.user.events.v1` in the
`cordis.guild.user.profiles.v1` group.

For `CreateMessage`, an optional request idempotency record is committed with
the message and mentions. `CreateMessage` no longer advances the author's read
state; clients locally mark the channel read after sending and call
`AckMessage` later with debounce, following Discord's model. A same-key retry
returns the existing message without inserting another outbox row when normal
authentication, authorization, and request validation succeed. Those checks
may still return their usual error without creating another message.

Guild creation RPCs (`CreateGuild`, `CreateGuildRole`, `CreateGuildChannel`,
and `CreateGuildInvite`) commit their idempotency record in the same
transaction as the resource writes. A same-key retry returns the originally
created resource without republishing creation, channel-shift, or overwrite
events. Creation events commit atomically with the resource writes and are
delivered by the outbox relay with retries.

Upload creation RPCs (`CreateAvatarUpload`, `CreateGuildIconUpload`,
`CreateAttachmentUpload`) commit their idempotency record in the same
transaction as the asset write. A same-key retry returns the same upload
without creating another asset or consuming the quota again; Media publishes
no creation events itself, so upload idempotency has no event-suppression
concerns. The response exposes the Media status snapshot and whether the
existing idempotency record was replayed; terminal assets remain bound to the
old key until its retention expires.

## Outbox Dead-Letter Queues and Phase 4 Schemas

- **PostgreSQL Outbox DLQ**: Migrations `000009_add_user_outbox_dlq.sql`, `000019_add_guild_outbox_dlq.sql`, and `000018_add_message_outbox_dlq.sql` add `*_outbox_dead_letters`. `pkg/outbox/relay` quarantines records atomically after `MaxAttempts` (default 16), unblocking the stream while incrementing `cordis_outbox_relay_dead_lettered_total{namespace}`. `outbox.ReplayDeadLetters` supports atomic recovery.
- **Presence Redis Streams Outbox**: Uses hash-tagged keys `presence:outbox:{<shard>}`, `:dlq`, and `:attempts` for Redis Cluster compatibility, exposing `cordis_presence_outbox_events_total` and `cordis_presence_outbox_dead_lettered_total`.
- **`user_push_tokens` (Message `000019_create_push_tokens.sql`)**: Stores per-device APNs, FCM, and Web Push registrations with `UNIQUE (user_id, device_id)`. Raw token secrets are never returned by list or register RPCs.
- **`guild_voice_states` (Guild `000020_add_voice_states.sql`)**: Keyed by `(guild_id, user_id)` with index `(channel_id, joined_at, user_id)`. Preserves `server_mute` and `server_deaf` across voice channel switches.
- **`voice.state.updated`**: Guild-routed realtime event emitted on join, switch, update, leave, timeout, kick, ban, and voice channel deletion.

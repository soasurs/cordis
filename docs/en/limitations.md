# Current Limitations and Evolution

Local examples use single-node Redis and etcd, but the production target is
Redis Cluster plus an etcd cluster. Redis stores Presence, Presence outbox
streams, resume ownership, and aggregate realtime routing; etcd stores leased
Session-node discovery. Loss of availability or quorum affects the corresponding
paths. Route caches and broadcast fallback are not implemented.

Redis keys use per-entity hash tags and there are no cross-key Lua scripts or
transactions, so Redis Cluster can route them by slot. Cross-slot pipelines are
batching only, not atomic; TTLs, generations, and read-time validation converge
partial writes and stale records.

Logical Session state and the 2048-entry replay buffer exist only in memory.
Node failure loses them. Graceful drain asks clients to identify again; live
state migration is not implemented.

User, Message, and Guild events use transactional PostgreSQL outboxes with
separate relays, Prometheus metrics, and atomic dead-letter quarantine/replay
(`*_outbox_dead_letters`). Presence events use sharded, hash-tagged Redis
Streams outboxes (`presence:outbox:{<shard>}`) with consumer-group reclaim and
DLQ quarantine. Dispatcher invokes target Session nodes concurrently (bounded)
and aggregates errors without canceling healthy sibling calls; a failed node
still retries the Kafka record on its partition. Session performs process-local
`idempotency_key` deduplication and `stream_sequence` watermark filtering,
though brief duplicates remain possible across node restarts.

Voice signaling and LiveKit-compatible SFU token issuance are implemented; the
media plane itself runs in an external SFU cluster. Web Push uses
privacy-preserving empty-payload VAPID wake-ups (no plaintext sent to third
parties); end-to-end encrypted Web Push payload delivery is not yet implemented.

Remaining feature gaps include:

- Custom emoji and stickers
- Link embeds
- Group DMs
- Account deletion flows
- Background garbage collection for expired idempotency/session rows outside Media
- Gateway/Session sharding
- End-to-end encrypted Web Push payloads
- Live Session state migration across nodes

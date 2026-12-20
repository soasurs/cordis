# Current Limitations and Evolution

Local examples use single-node Redis and etcd, but the production target is
Redis Cluster plus an etcd cluster. Redis stores Presence, resume ownership,
and aggregate realtime routing; etcd stores leased Session-node discovery.
Loss of availability or quorum affects the corresponding paths. Route caches
and broadcast fallback are not implemented.

Redis keys use per-entity hash tags and there are no cross-key Lua scripts or
transactions, so Redis Cluster can route them by slot. Cross-slot pipelines are
batching only, not atomic; TTLs, generations, and read-time validation converge
partial writes and stale records.

Logical Session state and the 2048-entry replay buffer exist only in memory.
Node failure loses them. Graceful drain asks clients to identify again; live
state migration is not implemented.

Presence events publish to Kafka best-effort after their state is persisted and
have no transactional outbox, leaving a loss window between persistence and
publish. User, Message, and Guild events use a transactional outbox with a
separate relay (including probes and Prometheus metrics), so committed events
are not lost while Kafka is unavailable; there is still no dead-letter queue
beyond repeated-failure alerts and backoff retries. Dispatcher invokes target
Session nodes concurrently (bounded) and aggregates errors without canceling
healthy sibling calls; a failed node still retries the Kafka record on its
partition. Session performs process-local `idempotency_key` deduplication and
`stream_sequence` watermark filtering, though brief duplicates remain possible
across node restarts.

Known feature gaps include reactions/custom emoji/stickers, pinned messages,
full-text message search, threads, typing indicators, link embeds, group DMs
and activity-ordered DM lists, mute/notification preferences, audit logs,
member timeouts, extended role/channel metadata (color, hoist, mentionable,
slowmode), advanced mentions (`allowed_mentions`, `@here`, `<#channel>`, fuzzy
search), voice media, push notifications, verified email-change and account
deletion flows, background garbage collection for orphaned `READY` media assets
and expired idempotency/session rows, and Gateway protocol version negotiation,
compression, and sharding.

The repository includes Docker Compose manifests for local infrastructure and
end-to-end development, but production Kubernetes/Helm manifests, internal gRPC
mTLS, built-in API CORS middleware, dashboards/alerting rules, and a complete
operational runbook are not yet provided. Redis, etcd, and Kafka failure
scenarios for Gateway, Session, and Dispatcher still need further chaos and load
testing.

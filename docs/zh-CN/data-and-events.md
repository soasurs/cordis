# 数据存储与事件

## PostgreSQL 所有权

- User：`users`、`user_profiles`。
- Authenticator：认证 `sessions`、`email_change_tokens`。
- Media：`assets`（含 `ready_at`、`unreferenced_at`）、`asset_references`。
- Guild：Guild、成员（含 `communication_disabled_until`）、封禁、角色（含 `color`、`hoist`、`mentionable`）、成员角色、频道（含 `rate_limit_per_user`、`nsfw`）、权限覆盖、`guild_audit_logs` 以及 `pg_trgm` 成员搜索索引。
- Message：消息（含 `mention_channel_ids` 与 FTS/`pg_trgm` 检索索引）、提及、附件序列化数据、`message_reactions`、`channel_pinned_messages`、`channel_threads`、`thread_members`、`dm_channels`（含 `last_message_id`、`last_activity_at`）以及 `user_notification_settings`。Message 使用事务性 Outbox 投递持久化事件，`typing.started` 则尽力而为直写 Kafka。

迁移以 SQL 文件嵌入服务二进制，通过 `pkg/migration.Apply` 按文件名字典序执行，并跳过 `*.down.sql`。当前表之间不依赖数据库外键，跨实体完整性主要由应用层检查。业务实体普遍以 `deleted_at = 0` 表示未软删除。

## Store 与事务

服务通过 Store 接口隔离业务和 SQL。Message、User、Authenticator、Media 与 Guild Store 均使用原生 pgx API（`*pgxpool.Pool` 与 `pgx.Tx`），查询 tracing 由 `otelpgx` 提供。`pkg/database.NewPostgres`（通过 otelsql 包装）目前仅用于 `pkg/migration` 迁移运行器。User、Guild 和 Message 在 error 或 panic 时回滚。依赖通过 `NewDependencies` 创建，测试通过 `NewServiceContextWithDependencies` 注入 fake。

## ID

主要实体使用 Snowflake ID。自定义 epoch 为 2025-01-01，节点号由非 loopback IP 哈希派生，分配 16 位 node 和 8 位 step。事件 JSON 中的 64 位 ID 通常编码为字符串，避免 JavaScript 数字精度损失。

## 事件 envelope

Kafka 事件统一为：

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

事件名常量集中在 `pkg/realtime`，领域事件只使用点分层级，不新增下划线变体。现有事件包括 Guild、成员、角色、频道、权限覆盖、消息、关系、用户资料和 Presence 事件。
Guild 频道列表响应携带 Guild 级 `channel_layout_revision`。创建、删除、parent
移动和 reorder 事件除了频道自身的 `revision` 外，还携带提交后的 layout
revision；过期的结构变更请求会被拒绝，不会自动重放。

消息 created/updated 事件携带解析后的 mention 集合（`mention_user_ids`、
`mention_role_ids`、`mention_channel_ids`、`mention_everyone`），更新事件还携带
best-effort 的 previous 集合。Thread 事件和 Thread 内消息携带
`parent_channel_id`，供 Dispatcher 与 Session 校验父频道可见性并保持按 Thread 独立有序。Message 服务的 mention 展开消费组（`cordis.message.mentions.v1`）
消费同一事务性 Outbox 发布的事件 topic，角色和 `@everyone` 目标与推送给客户端的事件来自同一条事件流；详见 [mention-expansion.md](mention-expansion.md)。

## 事件发布

Presence 不使用 Outbox。业务事务成功后，Presence 将公开状态变化和私有偏好变化 best-effort 发布到 `cordis.presence.events.v1`。Presence 在发布前持久化对应的版本化状态，并把同一个 version 用作事件幂等键。发布失败只记录日志，不改变已经成功的 RPC；数据库提交与 Kafka 发布之间没有原子性。

Guild 使用 PostgreSQL 事务性 Outbox。Guild 事务与业务变更一起写入 outbox 行，由独立 relay 发布到 `cordis.guild.events.v1`。所有 guild 事件都以 guild ID 同时作为 stream key 和 Kafka key；`access_revision` 在写入事务内捕获，事件信封在原有 `idempotency_key` 之外携带 `stream_sequence`。

User 使用 PostgreSQL 事务性 Outbox。资料和关系事务与业务变更一起写入 outbox 行，由独立 relay 发布到 `cordis.user.events.v1`。所有 user 事件都使用接收者 user ID 同时作为 stream key 和 Kafka key；同一逻辑事件的 fanout 记录共享 `event_id`，用 `delivery_index` 区分。事件信封携带 `idempotency_key`（逻辑 `event_id`）、`stream_sequence` 和 `delivery_index`。

Message 使用 PostgreSQL 事务性 Outbox。业务事务与消息状态变更一起写入 outbox 行，由独立 relay 发布到 `cordis.message.events.v1`。消息事件（`message.created`、`message.updated`、`message.deleted`、`message.deleted.bulk`、`message.reaction.added`、`message.reaction.removed`、`message.pinned`、`message.unpinned`、`thread.created`、`thread.updated`、`thread.deleted` 和 `dm.channel.created`）使用 `channel_id` 同时作为 stream key 和 Kafka key；reaction 和 typing 事件使用 `actor_user_id` 标识操作者，避免与 DM 路由字段 `user_id` 冲突。已读事件（`message.read.updated`）和通知偏好事件（`notification.setting.updated`）使用独立的 read-state outbox（前者以 `user_id:channel_id` 作为 stream/Kafka key，后者以 `user_id` 作为 Kafka key）；Dispatcher 仍按 payload 的 `user_id` 路由。事件信封携带 `idempotency_key`（逻辑 `event_id`）、`stream_sequence` 和 `delivery_index`；同一逻辑事件的 fanout 记录共享 `event_id`，用 `delivery_index` 区分。

User、Guild 和 Message 的 outbox relay 均提供 `/livez`、`/readyz` 和 `/metrics` 内部 HTTP 探针端口（默认分别为 `6071`、`6072`、`6070`），并输出批量投递耗时、事件计数、扫描错误和重复失败告警等 Prometheus 指标；若 `pg_advisory_unlock` 失败或锁未持有，relay 会直接销毁该物理连接，避免 session 级 advisory lock 残留到连接池。

Guild 的 `guild_member_profiles` 是本地搜索投影，不是 User profile 的权威数据。
它为活跃成员保存 username、Guild nickname、profile name 和头像信息；成员移除时，
投影行会在同一事务中删除。User profile 事件会 best-effort 更新相关行，Guild 启动时
的重建流程可以重新填充投影。`CreateGuild` 会先提交 profile 占位行，再 best-effort
从 User 补齐资料，因此 User 暂时不可用不会导致 Guild 创建失败。
Guild profile projector 使用 `cordis.guild.user.profiles.v1` 消费组消费
`cordis.user.events.v1`。

`CreateMessage` 的可选请求幂等记录会与消息和 mentions 一起提交。
`CreateMessage` 不再推进作者 read state；客户端发送成功后本地标记已读，再延迟调用
`AckMessage`（Discord 模型）。认证、授权和请求校验正常通过时，相同 key 的重试
会返回已有消息，不再插入新的 outbox 行；这些检查仍可能返回原有错误，但不会创建新消息。

Guild 创建类 RPC（`CreateGuild`、`CreateGuildRole`、`CreateGuildChannel`、
`CreateGuildInvite`）的幂等记录与资源写入在同一事务内提交。相同 key 的重试
返回第一次创建的资源，不重复发布创建、频道位移或 overwrite 事件。创建事件
与资源写入在同一事务内原子提交，并由 outbox relay 重试投递。

上传创建类 RPC（`CreateAvatarUpload`、`CreateGuildIconUpload`、
`CreateAttachmentUpload`）的幂等记录与 asset 写入在同一事务内提交。相同
key 的重试返回同一个上传，不会再次创建 asset 或消耗配额；Media 自身不发布
创建事件，因此上传幂等不涉及事件抑制。响应会暴露 Media 的状态快照以及
是否重放已有幂等记录；终态 asset 在幂等记录保留期内仍绑定旧 key。

## Outbox 死信队列与阶段 4 数据表

- **PostgreSQL Outbox 死信队列**：迁移 `000009_add_user_outbox_dlq.sql`、`000019_add_guild_outbox_dlq.sql`、`000018_add_message_outbox_dlq.sql` 新增 `*_outbox_dead_letters` 表。`pkg/outbox/relay` 在超过 `MaxAttempts`（默认 16）后原子性地将毒丸记录移入死信并解除 Stream 阻塞，同时累加 `cordis_outbox_relay_dead_lettered_total{namespace}`；可通过 `outbox.ReplayDeadLetters` 原子回放。
- **Presence Redis Streams Outbox**：使用带 hash tag 的 `presence:outbox:{<shard>}`、`:dlq` 与 `:attempts` 以兼容 Redis Cluster，并暴露 `cordis_presence_outbox_events_total` 与 `cordis_presence_outbox_dead_lettered_total`。
- **`user_push_tokens`（Message `000019_create_push_tokens.sql`）**：保存用户设备级 APNs、FCM 与 Web Push 注册信息，约束 `UNIQUE (user_id, device_id)`，对外永不回显原始 token 或密钥。
- **`guild_voice_states`（Guild `000020_add_voice_states.sql`）**：主键 `(guild_id, user_id)`，索引 `(channel_id, joined_at, user_id)`；同 Guild 内切换语音频道保留 `server_mute` 与 `server_deaf`。
- **`voice.state.updated`**：Guild 路由实时事件，在加入、切换、状态更新、离开、禁言、踢出、封禁和删除语音频道时发出。

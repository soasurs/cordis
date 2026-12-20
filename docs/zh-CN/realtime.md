# 实时系统

## 连接生命周期

1. 客户端连接 Gateway WebSocket，可选查询参数 `v=1`、`encoding=json`、`compress=permessage-deflate|none`（非法值返回 HTTP `400 Bad Request`；服务端关闭压缩或客户端未发送 `Sec-WebSocket-Extensions: permessage-deflate` 时降级为 `none`）。
2. Gateway 返回 `op=10`、`t=hello` 的事件，包含 45 秒心跳间隔及协商后的 `protocol_version`、`encoding` 与 `compression`。
3. 客户端发送 `identify`，或携带 `session_id` 与最后 sequence 发送 `resume`。原生客户端在 `token` 中提供 access token；浏览器并行向 API 获取单次 ticket，并在 `gateway_ticket` 中提供。
4. Gateway 从 etcd 选择可用 Session 节点；Resume 先从 Redis 查找 Session owner，再用 etcd 校验节点 generation。
5. Gateway 建立 `SessionService.Connect` 双向流，并发送首条 `ConnectRequest`。
6. Session 通过 Authenticator 校验 access token 或原子兑换 ticket。
7. IDENTIFY 成功后 Session 返回 sequence 化的 `ready`；RESUME 成功后重放缺失事件并返回 `resumed`。
8. 后续 Presence、detach 和服务端事件经同一条流传递；Gateway 本地处理 `heartbeat`，并批量向 Session 同步 sequence checkpoint。

Gateway 实例身份包含 ID 与 generation，可区分同名进程重启。逻辑 Session 与 WebSocket connection 分离，因此一次断线重连可以绑定到原 Session。

## Presence 设置

客户端可在 `IDENTIFY`（opcode `2`）中设置逻辑 Session 的初始 Presence：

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

`status` 缺失时保留已有的用户级偏好，仅在偏好尚不存在时初始化为 `online`；`client_state` 缺失时默认为 `foreground`。显式提供时，`status` 只接受 `online`、`idle`、`dnd`、`invisible`，`client_state` 只接受 `foreground`、`background`。`offline`、`null`、非字符串、空字符串和未知值均无效。IDENTIFY 中的 status 只作为首次初始化提示，不能覆盖已有偏好。

连接建立后，客户端发送 opcode `3`，部分更新用户级 status 偏好和/或当前逻辑 Session 的 client state。缺失字段保留现值，至少必须提供一个字段：

```json
{"op":3,"d":{"status":"idle"}}
{"op":3,"d":{"client_state":"background"}}
{"op":3,"d":{"status":"invisible","client_state":"foreground"}}
```

`status` 通常来自用户的状态选择，并由该用户的所有 Session 共享；Session 不再独立保存 status。`client_state` 仍由每个客户端根据页面可见性、窗口焦点或应用生命周期独立维护。没有活动 Session 时公开状态为 offline；偏好为 `invisible` 时公开状态也为 offline；其他情况下公开状态等于用户偏好。`RESUME` 保留当前逻辑 Session 的 client state。

Gateway 对非法输入返回带稳定 code 的 `error` 事件：空更新为 `presence_update_empty`，非法 status 为 `presence_status_invalid`，非法 client state 为 `presence_client_state_invalid`。Session 和 Presence 内部服务也会以 `InvalidArgument` 拒绝绕过 Gateway 的非法值。

`ready` payload 除 `presence_preference` 与 `presences` 外，还包含角色扩展属性（`color`、`hoist`、`mentionable`）、频道扩展属性（`rate_limit_per_user`、`nsfw`）、`notification_settings`（用户的 Guild/频道静音与通知偏好）以及 DM 频道活跃字段（`last_message_id`、`last_activity_at`）。`presence_preference` 提供当前用户私有的 `status` 和偏好 `version`；`presences` 数组包含用户本人和所有去重后的 DM 对端，但不包含全部 Guild 成员。每项提供 `user_id`、公开 `status`、`last_seen_at` 和公开状态 `version`；WebSocket JSON 中的 ID 与 version 都是十进制字符串。客户端应分别维护偏好 version，并为每个用户保留已见过的最大公开状态 version，仅当后续事件 version 更大时应用。这样即使 READY 组装期间缓冲的事件与快照代表同一次变化，也不会回退状态。

用户偏好变化后，私有的 `presence.preference.updated` 只沿 user route 同步到该用户的全部 Session，携带真实 `status` 和独立单调递增的 `version`，不会暴露给 Guild 成员或好友。公开的 `presence.updated` 仍将 `invisible` 投影为 offline。Session 节点会在 WebSocket 投递前按用户和事件幂等键消除 Guild 与 user 重叠路由造成的重复；客户端仍需按 version 处理回放和至少一次投递。

## Sequence、ACK 与回放

只有需要恢复的 dispatch 事件进入回放缓冲区并获得递增 sequence。每个逻辑 Session 最多保存 2048 条；溢出时移动 replay floor。客户端 heartbeat 携带已处理 sequence，Session 单调更新 ACK，并清理不再需要的前缀。

Resume sequence 低于 replay floor、超过服务端 sequence，或 Session 已过期时，Resume 无效，客户端必须重新 IDENTIFY。缓冲区只在内存中，不跨 Session 节点迁移。

## 路由与权限

IDENTIFY 自动建立用户和 Guild 路由。Dispatcher 按 Guild 将消息与 Thread 事件路由到候选 Session 节点，并将 `parent_channel_id` 透传为 `visibility_channel_id`；Session 按 `visibility_channel_id` 过滤带 revision 的用户可见性快照（同时在 `channel_id` 维度保持独立 Thread `stream_sequence` 水位），然后投递给该用户的全部本地逻辑 Session。权限事件先记录频道的原可见用户，使受影响快照失效后再以受控并发重建，事件投递给原可见与当前可见用户的并集。重建失败时保持 fail closed，并为当前失效代发送一次带 sequence 的 `session.reconcile`。

成员被踢出或封禁时，事件先投递给当前 Guild 会话，再撤销其 Guild 索引。这样客户端能够收到导致访问失效的最终状态事件。

对于 `user.profile.updated`，Dispatcher 加载共同 Guild、非 block 关系和已有 DM 对端，并始终包含资料所有者的 user route。Session 按接收用户和 event ID 对 Guild 与直接用户路径去重，再投递完整 profile 快照。

## etcd 节点目录与 Redis 索引

- `/cordis/session/nodes/{node_id}`：etcd 租约 key，保存节点 generation、RPC 地址和 ready/draining 状态。
- `session:owners:{session_id}`：逻辑 Session 所属节点。
- `gateway:routes:users:{id}:nodes`：用户所在 Session 节点。
- `gateway:routes:guilds:{id}:nodes`：Guild 成员所在 Session 节点。

路由成员包含 node ID 与 generation。Redis TTL 与 etcd 租约、读取时 generation 校验共同排除旧进程记录。

## 事件路径

```mermaid
sequenceDiagram
    participant Domain as User/Guild/Message
    participant Kafka
    participant Dispatcher
    participant Redis
    participant etcd
    participant Session
    participant Gateway
    participant Client
    Domain->>Kafka: {t, d}
    Dispatcher->>Kafka: poll
    Dispatcher->>Redis: resolve route
    Dispatcher->>etcd: resolve node generation
    Dispatcher->>Session: Dispatch*Event
    Session->>Session: filter + sequence + replay
    Session->>Gateway: ConnectResponse
    Gateway->>Client: WebSocket envelope
```

Dispatcher 为每个领域 topic 使用独立 consumer group 与消费循环，并为每个当前分配的 partition 维护一个长期存在的串行 worker；共享路由和 Session 连接池，对同一事件的多个目标 Session 节点执行有界并发分发。因此一个 topic 的积压、重试或 rebalance 不会阻塞其他 topic，单个 partition 的 retry 也不会阻塞同 topic 的其他 partition。事件在 Dispatcher 重试下是至少一次语义；Session 节点维护进程内分片多代 `idempotency_key` 去重与 `stream_sequence` 水位过滤，但节点重启后仍可能短暂重放，客户端应继续容忍重复。

对于 `typing.started` 等临时事件，`EventEnvelope.ephemeral = true`。Dispatcher 在投递失败时直接丢弃而不触发 Kafka 重试；Session 跳过幂等去重、水位过滤、sequence 分配与回放缓冲，当 binding 发送队列已满时静默丢弃而不关闭连接。Gateway 在 `sequence == 0` 时省略 JSON 中的 `s` 字段，且不推进 `highestSequence`。

## 语音状态路由与 READY 初始化

- **READY 载荷**：`READY.guilds[].voice_states` 仅包含当前用户可见语音频道中的活跃语音状态。
- **Dispatcher 路由**：`voice.state.updated` 作为规范事件经 `DispatchGuildEvent` 扇出至目标 Guild 所在的 Session 节点。
- **Session 可见性过滤**：始终投递给目标用户本人；对其他 Guild 成员执行频道可见性校验：
  - 目标 `channel_id` 可见：原样投递。
  - 目标 `channel_id` 不可见但 `previous_channel_id` 可见：将 `channel_id` 脱敏置空 `""` 后投递，既不泄露私有目标频道，也通知离开公开频道。
  - 两者均不可见：直接丢弃。
  - 可见性快照重载故障：fail-closed 并发送去重后的 `session.reconcile`。

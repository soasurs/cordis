# 当前限制与演进方向

以下内容描述当前实现边界，不代表已经承诺的交付顺序。

## 可用性

仓库内的本地示例使用单节点 Redis 和 etcd，但生产目标是 Redis Cluster 与 etcd Cluster。Redis 承载 Presence、Presence Outbox Stream、Resume owner 和实时聚合路由；etcd 承载 Session 节点租约与发现。任一集群失去 quorum 或不可用都会影响对应路径。当前尚未实现路由缓存或广播降级。

Redis key 已按实体使用 hash tag，且没有跨 key Lua 脚本或事务，因此可以由 Redis Cluster 分槽执行。跨 slot pipeline 仅用于批处理，不提供原子性；当前依靠 TTL、generation 和读取时校验清理部分写入或旧记录。

Session 状态与 2048 条回放记录只在内存中。节点故障后无法恢复原 Session；当前只支持优雅 drain 时要求客户端重新 IDENTIFY，不支持状态迁移。

## 事件可靠性

User、Message 和 Guild 事件使用 PostgreSQL 事务 Outbox 和独立 relay（含探针、Prometheus 指标与 `*_outbox_dead_letters` 死信隔离/回放）。Presence 事件使用带 hash tag 的分片 Redis Streams Outbox（`presence:outbox:{<shard>}`），支持 `XAUTOCLAIM` 恢复与死信隔离。Dispatcher 对同一事件的多个 Session 节点执行有界并发分发，单节点失败时不会取消健康节点的投递，但仍会触发该条 Kafka 记录在所属 partition 内重试；Session 进程内维护 `idempotency_key` 去重与 `stream_sequence` 水位过滤，但重启后仍可能短暂重复投递。

## 媒体与推送边界

语音信令与 LiveKit 兼容的 SFU token 签发已内置，实际音视频媒体面由外部 SFU 集群承载。Web Push 当前采用隐私保护的空载荷 VAPID 唤醒机制（不向第三方推送网关传输明文正文），端到端加密载荷投递尚未实现。

## 剩余功能缺口

- 自定义 Emoji 与 Stickers；
- 链接预览 Embeds；
- 群组私信（Group DM）；
- 账号注销流程；
- 非 Media 服务的过期幂等键/会话的后台定期回收；
- Gateway/Session 协议分片（Sharding）；
- Web Push 端到端加密载荷；
- Session 内存状态的跨节点实时迁移。

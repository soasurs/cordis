# 当前限制与演进方向

以下内容描述当前实现边界，不代表已经承诺的交付顺序。

## 可用性

仓库内的本地示例使用单节点 Redis 和 etcd，但生产目标是 Redis Cluster 与 etcd Cluster。Redis 承载 Presence、Resume owner 和实时聚合路由；etcd 承载 Session 节点租约与发现。任一集群失去 quorum 或不可用都会影响对应路径。当前尚未实现路由缓存或广播降级。

Redis key 已按实体使用 hash tag，且没有跨 key Lua 脚本或事务，因此可以由 Redis Cluster 分槽执行。跨 slot pipeline 仅用于批处理，不提供原子性；当前依靠 TTL、generation 和读取时校验清理部分写入或旧记录。

Session 状态与 2048 条回放记录只在内存中。节点故障后无法恢复原 Session；当前只支持优雅 drain 时要求客户端重新 IDENTIFY，不支持状态迁移。

## 事件可靠性

Presence 事件在状态持久化后仍 best-effort 直写 Kafka，没有事务 Outbox，因此状态持久化与事件发布之间存在丢失窗口。User、Message 和 Guild 事件使用事务 Outbox 和独立 relay（含探针与 Prometheus 指标），Kafka 不可用时已提交的事件不会丢失；但尚无独立的死信队列（毒丸消息仅记录告警并持续退避重试）。Dispatcher 对同一事件的多个 Session 节点执行有界并发分发，单节点失败时不会取消健康节点的投递，但仍会触发该条 Kafka 记录在所属 partition 内重试；Session 进程内维护 `idempotency_key` 去重与 `stream_sequence` 水位过滤，但重启后仍可能短暂重复投递。

## 功能缺口

- 表情回应（Reactions）、自定义 Emoji 与 Stickers；
- 消息置顶（Pins）与消息全文搜索；
- Thread 消息与 Thread 生命周期；
- Typing Indicator 与链接预览 Embeds；
- 群组私信（Group DM）与 DM 按最后活跃时间排序；
- 频道/Guild 静音与通知偏好、审计日志（Audit Log）、成员禁言（Timeout）及角色/频道扩展元属性（如颜色、hoist、mentionable、slowmode）；
- Mention 进阶能力（`allowed_mentions`、`@here`、`<#channel>`、模糊搜索）；
- 语音频道仅有类型和元数据，没有语音媒体能力；
- 离线推送通知（APNs / FCM / Web Push）；
- 安全邮箱换绑确认流程、账号注销流程；
- Media 孤儿 `READY` 资产及过期幂等键/会话的后台定期回收；
- Gateway/Session 协议尚无压缩、分片和明确的版本协商。

## 运维缺口

仓库已提供本地开发和全量联调用的 Docker Compose 编排，但尚未提供生产级 Kubernetes/Helm 部署清单、内部 gRPC mTLS、API 内置 CORS 中间件、跨服务仪表盘/告警规则和端到端运行手册。Dispatcher、Gateway 和 Session 的 Redis、etcd、Kafka 故障场景仍需更多混沌注入测试与压力测试。配置中的明文开发地址只适用于本地环境，生产环境应使用独立 secret 和配置管理。

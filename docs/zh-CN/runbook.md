# 运维运行手册

本文档记录 Cordis 实时后端的生产部署、监控告警与故障处理流程。

## 1. 生产部署（Helm）

生产部署清单位于 `deploy/helm/cordis/`，使用根目录 `Dockerfile` 构建的统一镜像（所有二进制位于 `/app/bin/*`）。

```bash
helm upgrade --install cordis ./deploy/helm/cordis \
  --namespace cordis --create-namespace \
  -f ./deploy/helm/cordis/values-production.yaml \
  --set image.tag=<release-sha>
```

在升级业务工作负载前，Helm `pre-install,pre-upgrade` hook Job（`templates/migration-job.yaml`）会执行全部 5 个数据库迁移：`migrate-authenticator`、`migrate-user`、`migrate-guild`、`migrate-message` 和 `migrate-media`。

敏感配置通过 `cordis-secrets` Secret 注入（`CORDIS_DATABASE_DSN`、`CORDIS_ACCESS_TOKEN_SECRET`、`CORDIS_REFRESH_TOKEN_SECRET`、`CORDIS_CURSOR_SECRET`、`CORDIS_TOTP_ENCRYPTION_KEY`、`CORDIS_VOICE_API_KEY`、`CORDIS_VOICE_API_SECRET`），各服务 YAML 配置通过 `config.existingConfigMap` 挂载。

## 2. 可观测性与告警

- Prometheus 告警规则：`deploy/observability/prometheus-alerts.yaml`
- Grafana 总览仪表盘：`deploy/observability/grafana-dashboard.json`
- 在 Helm 中开启 `serviceMonitor.enabled: true` 即可被 Prometheus Operator 自动采集。

核心告警项：
- `CordisAPIHighErrorRate` / `CordisAPIHighLatencyP99` / `CordisAPIProtectionPanics`
- `CordisOutboxRelayDeadLetters` / `CordisOutboxRelayPoisonEvents` / `CordisOutboxRelayScanErrors`
- `CordisPresenceOutboxDeadLetters`
- `CordisPushDeliveryFailureRate`
- `CordisSessionQueueOverflows` / `CordisGatewayWriteFailures`

## 3. 故障排查手册

### 3.1 PostgreSQL Outbox 死信队列（`*_outbox_dead_letters`）增长

1. 根据告警标签 `namespace` 确定受影响服务（`user`、`guild` 或 `message`）。
2. 查询死信记录：
   ```sql
   SELECT outbox_id, stream_key, event_type, attempts, last_error, dead_lettered_at
   FROM <service>_outbox_dead_letters
   ORDER BY dead_lettered_at DESC
   LIMIT 50;
   ```
3. 排查并修复根因（Kafka 故障、消息体过大、ACL 权限或序列化缺陷）。
4. 使用 `pkg/outbox.ReplayDeadLetters`（或在单事务内重插回活跃 outbox 表并重置 `attempts = 0`）回放死信，并确认 `cordis_outbox_relay_events_total{result="published"}` 恢复增长。

### 3.2 Presence Redis Streams Outbox 堆积与死信

Presence 通过带 hash tag 的 Redis Streams（`presence:outbox:{<shard>}`）实现可靠事件投递，重试耗尽后进入 `presence:outbox:{<shard>}:dlq`。

1. 检查分片 Pending 与死信长度：
   ```bash
   redis-cli XPENDING presence:outbox:{0} presence-relay
   redis-cli XLEN presence:outbox:{0}:dlq
   redis-cli XRANGE presence:outbox:{0}:dlq - + COUNT 20
   ```
2. 确认 Kafka 或网络恢复后，观察 `XAUTOCLAIM` 自动排空 Pending，监控 `cordis_presence_outbox_events_total` 与 `cordis_presence_outbox_dead_lettered_total`。
3. Redis 主从切换后，检查 Presence Pod 连接与 Readiness 探针是否恢复。

### 3.3 Session 排空、etcd 租约过期与重连风暴

1. 发布时依赖滚动更新和 PDB `minAvailable`，确保 Session 优雅 drain 并通知客户端重新 `IDENTIFY`。
2. 若 Dispatcher 或 Gateway 无法发现 Session 节点，检查 etcd quorum 与租约健康状态。
3. 重连高峰期重点关注 `cordis_gateway_session_streams_active`、`cordis_session_gateway_streams_active` 与 `cordis_session_binding_queue_overflows_total`。

### 3.4 Kafka 消费延迟

重点消费组：
- Dispatcher：`cordis.dispatcher.{guild,message,user,presence}.v1`
- Mention 展开器：`cordis.message.mentions.v1`
- 离线推送 Worker：`cordis.message.push.v1`
- Guild Profile 投影器：`cordis.guild.user.profiles.v1`

消费延迟持续上升时可按 topic partition 数横向扩容。Mention 展开器与离线推送 Worker 在有界重试耗尽后会记录日志并丢弃毒丸事件，避免永久阻塞 partition。

### 3.5 内部 gRPC mTLS 证书轮换

全部 11 个服务均集成 `pkg/grpctls`，支持 TLS 1.3 双向认证与基于文件 mtime 的证书热重载。

1. 更新 `cordis-internal-mtls` Secret 中的 `ca.crt`、`tls.crt` 和 `tls.key`（过渡期保留旧 CA）。
2. 等待 kubelet 同步挂载卷，`pkg/grpctls` 会自动检测文件变化并热重载，无需重启 Pod。
3. 使用 `grpc-healthcheck` 验证 mTLS 握手与就绪状态：
   ```bash
   /app/bin/grpc-healthcheck -addr=127.0.0.1:3002 -tls \
     -tls-ca=/etc/cordis/tls/ca.crt \
     -tls-cert=/etc/cordis/tls/tls.crt \
     -tls-key=/etc/cordis/tls/tls.key
   ```

### 3.6 推送（APNs/FCM/VAPID）与语音 SFU 凭据轮换

1. **APNs**：在 Apple Developer 签发新 `.p8` 密钥，更新 `keyId` 与私钥 Secret 后滚动重启 `message`。
2. **FCM**：轮换 Service Account JSON 密钥，更新 `credentialsFile` / `privateKeyPEM` 后滚动重启 `message`。
3. **Web Push（VAPID）**：更新 VAPID 私钥；若公钥变更，需要引导 Web 客户端重新订阅。
4. **Voice SFU（LiveKit 兼容）**：在 SFU 集群与 `guild` 中同步轮换 `CORDIS_VOICE_API_KEY` 和 `CORDIS_VOICE_API_SECRET`（SFU 侧过渡期保留新旧双密钥），再滚动重启 `guild`。

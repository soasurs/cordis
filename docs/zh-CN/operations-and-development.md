# 配置、可观测性与开发

## 默认端口

| 服务 | 端口 |
| --- | --- |
| User | 3000 |
| Authenticator | 3001 |
| Message | 3002 |
| Presence | 3003 |
| Guild | 3005 |
| Session | 3006 |
| API | 8080 |
| Gateway | 8081 |

Dispatcher 没有监听端口。各服务配置位于 `services/<name>/v1/etc/config.yaml`，通过 `conf.LoadConfig(..., conf.UseEnv())` 加载并展开 `${CORDIS_*}`。

API 的 `inbound` 配置同时控制 HTTP 超时和 header 限制、HTTP 总 body 上限、Connect 解压后单消息上限、默认 RPC deadline、优雅关闭预算、单实例全局并发帽、CPU shedding 阈值及入站 breaker。`procedureTimeouts` 可以用完整 Connect procedure 覆盖默认 deadline；`serviceMaxMessageBytes` 可以分别覆盖 `authenticator`、`user`、`message` 和 `guild` handler 的解压后消息上限。未覆盖的 procedure 与 service 使用全局默认值。写超时必须大于读超时与最大 RPC deadline 之和，为读取请求体后的业务处理和 Connect 响应编码保留完整预算；优雅关闭预算必须再大于写超时。API 到每个领域服务的下游 zrpc timeout 默认显式配置为 2 秒，并受默认 3 秒入站父 deadline 约束。`cpuThreshold` 使用千分比 CPU 单位，默认 `900` 表示 90%；设置为 `0` 可禁用自适应 shedding。`maxConcurrency` 是四个公开 service 共享的 HTTP/1 与 HTTP/2 请求并发数，不是 TCP 连接数。

## 基础设施

- PostgreSQL：User、Authenticator、Guild、Message。
- Kafka：Guild 与 Message 事件，Dispatcher 必须配置 broker。
- etcd：Session 节点租约注册与发现，Gateway、Session、Dispatcher 必须配置 endpoint。
- Redis：Presence、Session owner 和用户/Guild/频道聚合路由。
- OpenTelemetry：RPC 服务可通过 `CORDIS_OTEL_ENDPOINT` 输出 trace。`pkg/database.NewPostgres` 使用 `github.com/XSAM/otelsql` 包装 Postgres 连接；Message、User、Authenticator、Media 与 Guild 的原生 pgx pool（`pkg/database.NewPostgresPool`）使用 `github.com/exaring/otelpgx`。两条路径都会让带 request context 的 Store SQL 成为当前 RPC span 的子 span。原生 pool 保持 pgxpool 默认的空闲连接行为，不把 `MaxIdleConns` 映射为 `MinIdleConns`。
- Authenticator 的 TOTP secret 使用独立的 `CORDIS_TOTP_ENCRYPTION_KEY` 以 AES-256-GCM 加密；该值是 Base64 编码的 32 字节随机密钥，不能与 JWT 密钥复用。
- Guild、User、Message 使用同一 `CORDIS_CURSOR_SECRET`（至少 32 字节）对 opaque list cursor 做 HMAC 签名。
- Mailer 通过 `CORDIS_EMAIL_CHANGE_URL` 构造邮箱换绑确认链接（未配置时回退至邮箱验证链接）。
- Media 数据库迁移通过独立的 `migrate-media` 二进制（`services/media/v1/cmd/migrate`）执行。
- Prometheus：go-zero dev server 或 API 自有 observability 配置提供指标。

## 常用命令

```bash
go fix ./...
go build ./...
go vet ./...
go tool staticcheck -checks=inherit,-SA5008 ./...
make generate
make lint
make test
```

每轮 Go 代码改动后，先运行 `go fix ./...`，再执行相应的 build 和 test。Staticcheck 已通过 `go.mod` 固定版本，并使用 `go tool` 调用，不依赖本机另行安装的二进制。`SA5008` 已排除，因为 go-zero 配置在 `json` struct tag 中扩展的 `default`、`optional`、`options` 和 `range` 会产生误报，且这些扩展必须保留；修改配置 tag 时仍需人工确认语法。当前改动涉及的其他可执行诊断应当解决。

单元测试使用 `testify/require`。日常开发不要求 Docker：

```bash
make test
```

SQL Store 由 Postgres 集成测试覆盖（`make test-integration`），不再使用 mock 的 database/sql 驱动。

真实依赖测试显式使用 `integration` tag。它通过 Testcontainers 启动并清理固定版本的 PostgreSQL、Redis、Kafka（KRaft）与 etcd，不依赖开发机上已有的服务：

```bash
make test-integration
```

集成测试会执行 User、Authenticator、Guild 与 Message 的 SQL migration/事务；验证 Guild、Message 的真实 Kafka 发布；覆盖 Presence 与 Session 的 Redis Store、Gateway 的 Redis + etcd 解析，以及 Kafka → Dispatcher → Redis 路由 → etcd Session 节点目录 → gRPC Session 投递链路。Kafka topic、consumer group 与 etcd prefix 均按测试运行随机命名，避免并行运行互相污染。跨服务组合测试以调用方进程内、被依赖方真实二进制的方式，验证 Message → Guild(+User) 的频道授权和 Authenticator → User 的注册/登录。

需要手动调试整套依赖时，使用仓库根目录的固定版本 Compose 编排：

```bash
make compose-up
# 按 README 的顺序运行 migration 和各服务
make compose-down
```

Compose 保存命名卷；如需删除本地开发数据，显式执行 `docker compose down -v`。

## 运行顺序

本地通常先启动 PostgreSQL、Redis、etcd、Kafka，再启动 User、Authenticator、Guild、Message、Presence、Session，随后启动 API、Gateway 和 Dispatcher。Session 的 `advertiseAddress` 必须是 Gateway 与 Dispatcher 可访问的地址。

本地配置中的单地址只用于开发。生产环境应给 `sessionRegistry.hosts` 配置多个 etcd endpoint，并将 Redis 配置设为：

```yaml
redis:
  host: redis-0:6379,redis-1:6379,redis-2:6379
  type: cluster
```

Redis Cluster 的 pipeline 可以跨 slot 分发命令，但不保证跨 key 原子性。当前 owner 写入只操作单 key；聚合路由和 Presence 索引使用 TTL、generation 与读时校验容忍部分更新。

## 生成与提交约定

`gen` 是生成产物，不手改。内部 Proto 变更必须同时生成代码。提交使用带 scope 的 Conventional Commit，并通过 `git commit -s` 添加 sign-off。

## 生产运维、mTLS 与混沌测试

- **Kubernetes / Helm**：`deploy/helm/cordis/` 提供全部工作负载的 Deployment、Service、HPA、PDB、NetworkPolicy、Ingress（含 WebSocket 超时注解）、ServiceMonitor 与 `pre-install,pre-upgrade` 迁移 Job。生产高可用与 mTLS 配置见 `values-production.yaml`。
- **可观测性清单**：`deploy/observability/prometheus-alerts.yaml` 与 `deploy/observability/grafana-dashboard.json`（由 `go test ./deploy/helm/...` 自动校验）。
- **内部 gRPC mTLS**：各服务可通过 `grpctls`（`enabled`、`caFile`、`certFile`、`keyFile`、`serverName`）启用双向认证；`cmd/grpc-healthcheck` 支持 `-tls`、`-tls-ca`、`-tls-cert`、`-tls-key` 与 `-tls-server-name`。
- **混沌与压测**：Gateway、Dispatcher、Session 下的 `chaos_load_test.go` 覆盖 50 并发 WebSocket 突发连接、Session 突发断开、限流饱和、部分 Session 节点故障、Redis 路由解析中断恢复、Guild 可见性中断 fail-closed 及并发分发/摘挂/排空风暴（全部在 `-race` 下通过）。
- 部署与应急操作手册见[运维运行手册](runbook.md)。

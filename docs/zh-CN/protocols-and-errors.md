# API、协议与错误

## Protobuf 与代码生成

公开协议位于 `proto/api`，生成 opaque Go API 和 Connect-Go；内部协议位于各服务目录，同样使用 edition 2023 和 opaque Go API。所有生成的 protobuf 消息都应通过 getter、setter 和 builder 访问，不能依赖生成 struct 字段。

修改 `.proto` 后运行：

```bash
make generate
make lint
```

## 资源更新语义

资源的 `Update` RPC 默认采用部分更新：只修改请求中明确出现的字段，未出现的字段保持存储值不变。显式提供的默认值仍表示一次更新，例如显式传入空 `bio` 会清除简介，显式传入 `avatar_asset_id = 0` 会清除头像；没有提供任何可变字段的请求会被拒绝。

公开与内部 protobuf API 都使用 edition 2023 的标量字段 presence。API 适配层只有在入站请求的 `HasFoo` 为 true 时才向内部请求调用对应 setter；服务与 Store 使用指针或等价的 presence-aware 参数把该信息一直传到 SQL，只更新被选中的列。调用方不得先读取资源、拼出完整的新状态，再把无关字段一并写回。集合字段一旦出现，默认替换完整集合，除非 API 已定义专门的增删操作。

频道创建、删除、parent 移动和 reorder 使用 Guild 级
`channel_layout_revision` 作为乐观并发 token。`ListGuildChannels` 返回该
token，结构变更请求必须携带客户端快照中的 revision。Guild 服务在获取事务级
advisory lock 后校验它；token 过期时事务以 `Aborted` 终止并回滚，公开 Connect
API 对应 HTTP `409 Conflict`。服务端不会自动刷新列表或重放过期操作；客户端应由
用户主动刷新后重新操作。仅修改频道 name/topic 不改变也不要求 layout revision。
内部 READY 的每个 Guild 条目和公开 `ready` event 都会携带其频道快照对应的
layout revision；Resume 继续使用现有 event replay 协议，不额外携带 layout token。

## 创建请求幂等

创建类 RPC `CreateMessage`、`CreateGuild`、`CreateGuildRole`、
`CreateGuildChannel`、`CreateGuildInvite`、`CreateAvatarUpload`、
`CreateGuildIconUpload` 和 `CreateAttachmentUpload` 支持可选的
`idempotency_key`。存在时不得为空、首尾不得有空白，长度最多为 255 个
UTF-8 字节。key 的作用域由认证 actor 和 operation 共同决定，包括
`message.create`、`guild.create`、`guild.role.create`、
`guild.channel.create`、`guild.invite.create`、`media.create.user_avatar`、
`media.create.guild_icon` 和 `media.create.message_attachment`。客户端应为
每次业务意图生成新 key，仅在重试同一意图时复用。

资源所属服务会保存规范化请求的 SHA-256 指纹。消息指纹（版本 2）包含
channel、正文、规范化后的 type、flags、引用消息、按提交顺序排列的附件
asset ID，以及解析后的 mention 集合（用户 ID、角色 ID 和 everyone 标记）。
Guild 资源指纹覆盖规范化名称（Guild、角色、频道）和频道
类型、按提交值计算的 topic 与 parent（频道）、权限（角色），以及原始相对值
`expires_in_ms`（邀请）。相同 key 与相同指纹会返回第一次创建的资源；相同
key 搭配不同参数时返回 `InvalidArgument`，公开 code 为
`request.idempotency_key_reused`。记录按 operation 保留（CreateMessage 默认
30 分钟，Guild 创建类 RPC 和上传类 RPC 默认 24 小时）；不携带 key 的请求
继续兼容旧客户端。上传 key 的保留时间不会低于 upload session TTL，保证
整个上传窗口内重试仍然有效。重试仍会执行正常的认证、授权和请求校验；这些
检查可以返回原有错误，但不会创建新资源。TTL 按 operation 独立配置，因为
不同创建类 RPC 的重试窗口可能不同。

首次创建的资源被删除后，重放同一 key 不会重新创建资源：服务端按已删除资源
返回 `NotFound`，且该 key 在保留期内仍然占用，因为幂等记录不会随资源删除
而清除。客户端应把已删除的资源视为已完成的意图，新的创建使用新 key。

上传指纹包含 actor、上传 purpose 及其目标（用户、Guild 或频道）、期望大小、
规范化后的 content type，以及附件存在时的 filename。相同 key 的重试返回
同一个 `upload_id`，不会再次创建 asset 或重复消耗上传配额。asset 仍处于
`CREATED` 时，Media 会为同一个 object key 重新签发 presigned PUT URL；
不同重试之间 URL 和过期时间可能变化，但 asset ID 永远不变。重试时 asset
响应同时返回共享枚举 `status` 和 `idempotent_replay`。`status` 是响应时刻的
状态快照，不能保证响应后仍不变化；`idempotent_replay` 仅在命中已有幂等记录
时为 true。没有 `idempotency_key` 的新建请求返回 false；同 key 但参数不同
仍返回 `request.idempotency_key_reused`。

`CREATED` 响应必须包含 presigned URL；如果状态为 `CREATED` 但 URL 为空，
客户端应继续使用原 key 重试 Create，而不是直接 Complete。`COMPLETING` 不
再签发 URL，客户端应复用同一个 upload ID 重试 Complete，并使用退避。
`READY` 表示 Media asset 已完成，但不保证已经关联到 User、Guild 或 Message；
客户端仍应调用对应的 Complete RPC 完成业务关联。头像可以使用
`CompleteAvatarUpload`，或在资料更新时通过 `UpdateUserProfile.avatar_asset_id`
挂载 READY asset。

`FAILED`、`ABORTED` 和 `EXPIRED` 都是不可恢复的终态，不附带 presigned URL。
客户端应废弃本地旧 key 并生成新的 `idempotency_key`；服务端不会删除旧幂等
记录或让同一个 key 重新创建上传，旧记录保留到 TTL 到期。

## 可用性检查与头像约束

`CheckUsernameAvailability` 复用与 `UpdateUsername` 相同的用户名规范化与格式规则。非法用户名返回 `InvalidArgument`；合法但已占用返回 `available=false`。最终改名仍以数据库唯一约束为准。Media 使用稳定的内部 `media.cordis` reason 表示头像校验失败；API 将它们映射为公开 code：`profile.avatar_file_too_large`、`profile.avatar_content_type_invalid`、`profile.avatar_dimensions_exceeded`、`profile.avatar_pixels_exceeded`。`GetAvatarUploadConstraints` 返回 Media 当前 `userAvatar` 图片上传限制，供客户端在申请预签名 PUT 前遵守。

## WebSocket envelope

WebSocket 消息采用 `op`、可选 `s`、可选 `t` 和 `d`。升级请求支持 `v=1`、`encoding=json` 和 `compress=permessage-deflate|none`，`hello` 回显协商后的 `protocol_version`、`encoding` 与 `compression`。主要 opcode：

- `0`：服务端 dispatch；
- `1`：heartbeat；
- `2`：identify；
- `3`：Presence 更新；
- `6`：resume；
- `9`：invalid session；
- `10`：hello；
- `11`：heartbeat ACK。

所有事件的 `t` 都使用小写点分名称。Gateway 事件类型及方向如下：

| `t` | 方向 | `op` |
| --- | --- | ---: |
| `hello` | 服务端到客户端 | `10` |
| `identify` | 客户端到服务端 | `2` |
| `ready` | 服务端到客户端 | `0` |
| `resume` | 客户端到服务端 | `6` |
| `resumed` | 服务端到客户端 | `0` |
| `heartbeat` | 客户端到服务端 | `1` |
| `heartbeat.ack` | 服务端到客户端 | `11` |
| `error` | 服务端到客户端 | `4000` |

WebSocket JSON 中的 Snowflake ID 使用十进制字符串。`ready` 和领域事件 payload 中的 ID 输出为字符串；sequence、revision 和时间戳仍使用 JSON number。

`identify` 和 `resume` 的 `d` 必须且只能包含一种凭证：原生客户端通过 `token` 发送 access token，浏览器通过 `gateway_ticket` 发送短期单次 ticket；两个字段同时出现或同时缺失都会被拒绝。

## 内部错误

领域服务使用 `pkg/rpcerror.New` 创建 gRPC status，并附带 `google.rpc.ErrorInfo`，其中包含稳定的 domain 和 reason。错误消息保持面向开发者，稳定判断应使用 code/domain/reason。

公开 API 通过 `apierror.FromRPC` 映射已知错误，并附加 `api.v1.PublicErrorInfo`。未知错误不会泄露内部实现细节。Gateway 和 Presence 的部分校验目前仍直接使用普通 gRPC status。

邮箱换绑、慢速模式与限流流程新增内部 reason `invalid_email_change_token`、`email_change_rate_limited`、`email_mismatch` 和 `slowmode_active`，并新增 `request.failed_precondition`、`rate_limit.exceeded` 等公开错误码。分页游标新增 `reaction_users`、`guild_audit_logs`、`message_search` 与 `channel_threads` 类型，并将 `dm_channels` 游标扩展为 `(last_activity_at, id)` 复合键。

## 鉴权边界

公开业务请求携带 actor user ID 到内部服务。Authenticator 校验凭证并签发 token；Gateway 的 IDENTIFY/RESUME 由 Session 调用 Authenticator 验证 access token 或原子兑换 Gateway ticket。浏览器 API 使用 HttpOnly Cookie 和透明刷新，原生客户端使用 Bearer access token 和显式 Refresh；完整轮换与客户端约定见[认证与令牌轮换](authentication.md)。Guild 是成员、角色和频道权限的权威来源，Message 和 Session 不复制权限算法，而是调用 Guild 授权接口。

## 阶段 4 协议与错误扩展（推送、语音、CORS）

- **推送 Token RPC**（`api.v1.MessageService`）：`RegisterPushToken`、`UnregisterPushToken`、`ListPushTokens`（`PushPlatform`：`APNS`、`FCM`、`WEB_PUSH`），仅返回脱敏 `PushDevice` 元数据。
- **语音信令 RPC**（`api.v1.GuildService`）：`JoinVoiceChannel`、`LeaveVoiceChannel`、`UpdateVoiceState`（presence-aware 部分更新）、`ListGuildVoiceStates`、`RefreshVoiceToken`。
- **语音权限与审计枚举**：`GUILD_PERMISSION_CONNECT`（`65536`）、`GUILD_PERMISSION_SPEAK`（`131072`）、`GUILD_PERMISSION_MUTE_MEMBERS`（`262144`）、`GUILD_AUDIT_LOG_ACTION_TYPE_MEMBER_VOICE_UPDATE`（`25`）。
- **错误映射**：`guild.cordis` 域的 `voice_unavailable` 映射为 `connect.CodeUnavailable` / `system.unavailable`。
- **CORS 预检**：`services/api/v1/cors` 处理 `OPTIONS`（`204`/`403`）、设置 `Vary: Origin` 并放行 Connect-RPC 请求与响应头。

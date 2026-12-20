package config

import (
	"time"

	"github.com/zeromicro/go-zero/zrpc"

	"github.com/soasurs/cordis/pkg/database"
	"github.com/soasurs/cordis/pkg/grpctls"
	"github.com/soasurs/cordis/pkg/kafka/partitionconsumer"
)

type Config struct {
	zrpc.RpcServerConf
	GRPCTLS         grpctls.Config  `json:",optional"`
	ShutdownTimeout time.Duration   `json:",default=20s"`
	Database        database.Config `json:",optional"`
	Kafka           KafkaConfig     `json:",optional"`
	Cursor          CursorConfig
	Outbox          OutboxConfig
	Limits          ResourceLimitsConfig
	Idempotency     IdempotencyConfig
	Voice           VoiceConfig `json:",optional"`
	Services        ServiceConfig
}

// ShutdownDuration is the process shutdown budget, including the shared
// consumer's final worker stop and offset commit.
func (c Config) ShutdownDuration() time.Duration {
	if c.ShutdownTimeout <= 0 {
		return partitionconsumer.DefaultShutdownTimeout
	}
	return c.ShutdownTimeout
}

// CursorConfig holds the HMAC secret for opaque list continuation tokens.
type CursorConfig struct {
	Secret string
}

// ResourceLimitsConfig controls persistent Guild resource quotas.
type ResourceLimitsConfig struct {
	OwnedGuildsPerUser    int `json:",default=10"`
	JoinedGuildsPerUser   int `json:",default=100"`
	RolesPerGuild         int `json:",default=250"`
	ChannelsPerGuild      int `json:",default=500"`
	ActiveInvitesPerGuild int `json:",default=100"`
	OverwritesPerChannel  int `json:",default=100"`
}

// OwnedGuilds returns the active ownership limit per user.
func (c ResourceLimitsConfig) OwnedGuilds() int {
	if c.OwnedGuildsPerUser <= 0 {
		return 10
	}
	return c.OwnedGuildsPerUser
}

// JoinedGuilds returns the active membership limit per user.
func (c ResourceLimitsConfig) JoinedGuilds() int {
	if c.JoinedGuildsPerUser <= 0 {
		return 100
	}
	return c.JoinedGuildsPerUser
}

// Roles returns the active role limit per guild, including the default role.
func (c ResourceLimitsConfig) Roles() int {
	if c.RolesPerGuild <= 0 {
		return 250
	}
	return c.RolesPerGuild
}

// Channels returns the active channel limit per guild.
func (c ResourceLimitsConfig) Channels() int {
	if c.ChannelsPerGuild <= 0 {
		return 500
	}
	return c.ChannelsPerGuild
}

// ActiveInvites returns the usable invite limit per guild.
func (c ResourceLimitsConfig) ActiveInvites() int {
	if c.ActiveInvitesPerGuild <= 0 {
		return 100
	}
	return c.ActiveInvitesPerGuild
}

// Overwrites returns the permission overwrite limit per channel.
func (c ResourceLimitsConfig) Overwrites() int {
	if c.OverwritesPerChannel <= 0 {
		return 100
	}
	return c.OverwritesPerChannel
}

// IdempotencyConfig controls request-level idempotency retention and key
// validation for resource creation RPCs. Each operation has its own retention
// period so that high-cost creations can outlive short-lived ones.
type IdempotencyConfig struct {
	KeyMaxLength                 int `json:",default=255"`
	CreateGuildTTLSeconds        int `json:",default=86400"`
	CreateGuildRoleTTLSeconds    int `json:",default=86400"`
	CreateGuildChannelTTLSeconds int `json:",default=86400"`
	CreateGuildInviteTTLSeconds  int `json:",default=86400"`
}

// KeyLength returns the maximum accepted idempotency key length in bytes.
func (c IdempotencyConfig) KeyLength() int {
	if c.KeyMaxLength <= 0 {
		return 255
	}
	return c.KeyMaxLength
}

// CreateGuildTTL returns the retention period for CreateGuild idempotency keys.
func (c IdempotencyConfig) CreateGuildTTL() time.Duration {
	return idempotencyTTL(c.CreateGuildTTLSeconds, 24*time.Hour)
}

// CreateGuildRoleTTL returns the retention period for CreateGuildRole
// idempotency keys.
func (c IdempotencyConfig) CreateGuildRoleTTL() time.Duration {
	return idempotencyTTL(c.CreateGuildRoleTTLSeconds, 24*time.Hour)
}

// CreateGuildChannelTTL returns the retention period for CreateGuildChannel
// idempotency keys.
func (c IdempotencyConfig) CreateGuildChannelTTL() time.Duration {
	return idempotencyTTL(c.CreateGuildChannelTTLSeconds, 24*time.Hour)
}

// CreateGuildInviteTTL returns the retention period for CreateGuildInvite
// idempotency keys.
func (c IdempotencyConfig) CreateGuildInviteTTL() time.Duration {
	return idempotencyTTL(c.CreateGuildInviteTTLSeconds, 24*time.Hour)
}

func idempotencyTTL(seconds int, fallback time.Duration) time.Duration {
	if seconds <= 0 {
		return fallback
	}
	return time.Duration(seconds) * time.Second
}

type ServiceConfig struct {
	User  zrpc.RpcClientConf
	Media zrpc.RpcClientConf
}

type KafkaConfig struct {
	Seeds                  []string
	Topic                  string `json:",default=cordis.guild.events.v1"`
	UserTopic              string `json:",default=cordis.user.events.v1"`
	ProfileConsumerGroup   string `json:",default=cordis.guild.user.profiles.v1"`
	RebuildProfilesOnStart bool   `json:",default=true"`
}

// EventTopic returns the guild event topic, falling back to the canonical
// topic when the optional Kafka section is absent so nested defaults do not
// apply.
func (c KafkaConfig) EventTopic() string {
	if c.Topic == "" {
		return "cordis.guild.events.v1"
	}
	return c.Topic
}

// OutboxConfig controls transactional event outbox writes.
type OutboxConfig struct {
	ShardCount int `json:",default=64"`
}

// Shards returns the virtual shard count for guild events.
func (c OutboxConfig) Shards() int {
	if c.ShardCount <= 0 {
		return 64
	}
	return c.ShardCount
}

// VoiceConfig configures LiveKit-compatible SFU token issuance for voice channels.
type VoiceConfig struct {
	SFUURL          string `json:",optional"`
	APIKey          string `json:",optional"`
	APISecret       string `json:",optional"`
	TokenTTLSeconds int    `json:",default=3600"`
}

package config

import (
	"time"

	"github.com/zeromicro/go-zero/zrpc"

	"github.com/soasurs/cordis/pkg/database"
	"github.com/soasurs/cordis/pkg/grpctls"
	"github.com/soasurs/cordis/pkg/kafka"
	"github.com/soasurs/cordis/pkg/kafka/partitionconsumer"
)

type Config struct {
	zrpc.RpcServerConf
	GRPCTLS         grpctls.Config  `json:",optional"`
	ShutdownTimeout time.Duration   `json:",default=20s"`
	Database        database.Config `json:",optional"`
	Kafka           KafkaConfig     `json:",optional"`
	Cursor          CursorConfig
	ReadStates      ReadStatesConfig
	Limits          ResourceLimitsConfig
	Idempotency     IdempotencyConfig
	Outbox          OutboxConfig
	Push            PushConfig `json:",optional"`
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

// ResourceLimitsConfig controls per-message collection limits.
type ResourceLimitsConfig struct {
	AttachmentsPerMessage    int `json:",default=10"`
	MentionsPerMessage       int `json:",default=100"`
	ReactionsPerMessage      int `json:",default=20"`
	PinnedMessagesPerChannel int `json:",default=50"`
}

// Attachments returns the attachment limit per message.
func (c ResourceLimitsConfig) Attachments() int {
	if c.AttachmentsPerMessage <= 0 {
		return 10
	}
	return c.AttachmentsPerMessage
}

// Mentions returns the unique mentioned-user limit per message.
func (c ResourceLimitsConfig) Mentions() int {
	if c.MentionsPerMessage <= 0 {
		return 100
	}
	return c.MentionsPerMessage
}

// Reactions returns the distinct emoji reaction limit per message.
func (c ResourceLimitsConfig) Reactions() int {
	if c.ReactionsPerMessage <= 0 {
		return 20
	}
	return c.ReactionsPerMessage
}

// PinnedMessages returns the pinned message limit per channel.
func (c ResourceLimitsConfig) PinnedMessages() int {
	if c.PinnedMessagesPerChannel <= 0 {
		return 50
	}
	return c.PinnedMessagesPerChannel
}

// ReadStatesConfig controls read-state query batch size and aggregate concurrency.
type ReadStatesConfig struct {
	MaxConcurrentChannels int64 `json:",default=800"`
}

// IdempotencyConfig controls request-level idempotency retention and key
// validation for resource creation RPCs.
type IdempotencyConfig struct {
	KeyMaxLength            int `json:",default=255"`
	CreateMessageTTLSeconds int `json:",default=1800"`
}

// OutboxConfig controls transactional event outbox writes.
type OutboxConfig struct {
	MessageShardCount   int `json:",default=64"`
	ReadStateShardCount int `json:",default=64"`
}

// MessageShards returns the virtual shard count for message events.
func (c OutboxConfig) MessageShards() int {
	if c.MessageShardCount <= 0 {
		return 64
	}
	return c.MessageShardCount
}

// ReadStateShards returns the virtual shard count for read-state events.
func (c OutboxConfig) ReadStateShards() int {
	if c.ReadStateShardCount <= 0 {
		return 64
	}
	return c.ReadStateShardCount
}

// KeyLength returns the maximum accepted idempotency key length in bytes.
func (c IdempotencyConfig) KeyLength() int {
	if c.KeyMaxLength <= 0 {
		return 255
	}
	return c.KeyMaxLength
}

// CreateMessageTTL returns the retention period for CreateMessage idempotency
// keys.
func (c IdempotencyConfig) CreateMessageTTL() time.Duration {
	if c.CreateMessageTTLSeconds <= 0 {
		return 30 * time.Minute
	}
	return time.Duration(c.CreateMessageTTLSeconds) * time.Second
}

type ServiceConfig struct {
	Guild zrpc.RpcClientConf
	User  zrpc.RpcClientConf
	Media zrpc.RpcClientConf
}

// KafkaConfig controls the Kafka producer connection and the event topic
// used by this service. The whole section is optional.
type KafkaConfig struct {
	// Seeds is a list of bootstrap brokers, e.g. ["127.0.0.1:9092"].
	// Required when the Kafka section is present.
	Seeds []string

	// Topic is the Kafka topic for message events.
	Topic string `json:",default=cordis.message.events.v1"`

	// MentionsConsumerGroup is the consumer group of the mention expansion
	// worker, which consumes the message event topic.
	MentionsConsumerGroup string `json:",default=cordis.message.mentions.v1"`

	// PublishTimeoutMs bounds best-effort transient event publishes (e.g. typing).
	PublishTimeoutMs int `json:",default=2000"`
}

// ProducerConfig returns the Kafka producer config for best-effort transient events.
func (c KafkaConfig) ProducerConfig() kafka.ProducerConfig {
	return kafka.ProducerConfig{
		Seeds:           c.Seeds,
		DeliveryTimeout: c.PublishTimeout(),
	}
}

// PublishTimeout returns the timeout for best-effort transient event publishes.
func (c KafkaConfig) PublishTimeout() time.Duration {
	if c.PublishTimeoutMs <= 0 {
		return 2 * time.Second
	}
	return time.Duration(c.PublishTimeoutMs) * time.Millisecond
}

// EventTopic returns the message event topic, falling back to the canonical
// topic when the optional Kafka section is absent so nested defaults do not
// apply.
func (c KafkaConfig) EventTopic() string {
	if c.Topic == "" {
		return "cordis.message.events.v1"
	}
	return c.Topic
}

// PushConfig controls offline push notification delivery and device token limits.
// Presence is placed here rather than in ServiceConfig so optional push deployments
// do not alter required Compose client checks.
type PushConfig struct {
	Enabled           bool                `json:",optional"`
	ConsumerGroup     string              `json:",default=cordis.message.push.v1"`
	MaxDevicesPerUser int                 `json:",default=25"`
	Presence          *zrpc.RpcClientConf `json:",optional"`
	APNS              PushAPNSConfig      `json:",optional"`
	FCM               PushFCMConfig       `json:",optional"`
	WebPush           PushWebPushConfig   `json:",optional"`
}

// PushConsumerGroup returns the Kafka consumer group for the offline push worker.
func (c PushConfig) PushConsumerGroup() string {
	if c.ConsumerGroup == "" {
		return "cordis.message.push.v1"
	}
	return c.ConsumerGroup
}

// MaxDevices returns the maximum number of push registrations allowed per user.
func (c PushConfig) MaxDevices() int {
	if c.MaxDevicesPerUser <= 0 {
		return 25
	}
	return c.MaxDevicesPerUser
}

// PushAPNSConfig configures Apple Push Notification service credentials.
type PushAPNSConfig struct {
	Enabled        bool   `json:",optional"`
	TeamID         string `json:",optional"`
	KeyID          string `json:",optional"`
	BundleID       string `json:",optional"`
	PrivateKeyPEM  string `json:",optional"`
	PrivateKeyPath string `json:",optional"`
	Sandbox        bool   `json:",optional"`
	BaseURL        string `json:",optional"`
}

// PushFCMConfig configures Firebase Cloud Messaging HTTP v1 credentials.
type PushFCMConfig struct {
	Enabled         bool   `json:",optional"`
	ProjectID       string `json:",optional"`
	ClientEmail     string `json:",optional"`
	PrivateKeyPEM   string `json:",optional"`
	CredentialsFile string `json:",optional"`
	BaseURL         string `json:",optional"`
	TokenURL        string `json:",optional"`
}

// PushWebPushConfig configures RFC 8292 VAPID Web Push credentials.
type PushWebPushConfig struct {
	Enabled        bool   `json:",optional"`
	Subject        string `json:",optional"`
	PrivateKey     string `json:",optional"`
	PrivateKeyPEM  string `json:",optional"`
	PrivateKeyPath string `json:",optional"`
	TTLSeconds     int    `json:",default=86400"`
}

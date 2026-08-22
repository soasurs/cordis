package config

import (
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"

	"github.com/soasurs/cordis/pkg/kafka/partitionconsumer"
	"github.com/soasurs/cordis/pkg/probe"
	"github.com/soasurs/cordis/pkg/sessionregistry"
)

type Config struct {
	Name            string
	ProbeServer     probe.HTTPConfig
	Log             logx.LogConf
	Telemetry       trace.Config  `json:",optional"`
	ShutdownTimeout time.Duration `json:",default=20s"`
	Kafka           KafkaConfig
	Redis           redis.RedisConf
	SessionRegistry sessionregistry.Config
	Dispatcher      DispatcherConfig
	Services        ServiceConfig
}

// ShutdownDuration is the process shutdown budget, including the shared
// consumers' final worker stop and offset commits.
func (c Config) ShutdownDuration() time.Duration {
	if c.ShutdownTimeout <= 0 {
		return partitionconsumer.DefaultShutdownTimeout
	}
	return c.ShutdownTimeout
}

// ServiceConfig wires audience lookups used for realtime fan-out.
type ServiceConfig struct {
	User    zrpc.RpcClientConf
	Guild   zrpc.RpcClientConf
	Message zrpc.RpcClientConf
}

type KafkaConfig struct {
	Seeds                 []string
	GuildTopic            string `json:",default=cordis.guild.events.v1"`
	MessageTopic          string `json:",default=cordis.message.events.v1"`
	UserTopic             string `json:",default=cordis.user.events.v1"`
	PresenceTopic         string `json:",default=cordis.presence.events.v1"`
	GuildConsumerGroup    string `json:",default=cordis.dispatcher.guild.v1"`
	MessageConsumerGroup  string `json:",default=cordis.dispatcher.message.v1"`
	UserConsumerGroup     string `json:",default=cordis.dispatcher.user.v1"`
	PresenceConsumerGroup string `json:",default=cordis.dispatcher.presence.v1"`
}

const (
	// Dispatcher currently uses this budget for both outbound dispatch RPCs and
	// Kafka commits. Keep the default aligned with the shared commit timeout,
	// while retaining an independent constant for future changes.
	DefaultDispatchTimeoutSeconds     = 5
	DefaultDispatchConcurrency        = 16
	DefaultRetryMinMilliseconds       = int(partitionconsumer.DefaultRetryMin / time.Millisecond)
	DefaultRetryMaxSeconds            = int(partitionconsumer.DefaultRetryMax / time.Second)
	DefaultMaxPollRecords             = partitionconsumer.DefaultMaxPollRecords
	DefaultPartitionQueueSize         = partitionconsumer.DefaultQueueSize
	DefaultCommitIntervalMilliseconds = int(partitionconsumer.DefaultCommitInterval / time.Millisecond)
	DefaultRevokeTimeoutSeconds       = int(partitionconsumer.DefaultRevokeTimeout / time.Second)
	DefaultMaxUncommittedRecords      = partitionconsumer.DefaultMaxUncommittedRecords
)

type DispatcherConfig struct {
	DispatchTimeoutSeconds     int `json:",default=5"`
	DispatchConcurrency        int `json:",default=16"`
	RevokeTimeoutSeconds       int `json:",default=10"`
	RetryMinMilliseconds       int `json:",default=100"`
	RetryMaxSeconds            int `json:",default=5"`
	MaxPollRecords             int `json:",default=32"`
	PartitionQueueSize         int `json:",default=16"`
	CommitIntervalMilliseconds int `json:",default=100"`
	MaxUncommittedRecords      int `json:",default=128"`
}

func (c DispatcherConfig) WithDefaults() DispatcherConfig {
	if c.DispatchTimeoutSeconds <= 0 {
		c.DispatchTimeoutSeconds = DefaultDispatchTimeoutSeconds
	}
	if c.DispatchConcurrency <= 0 {
		c.DispatchConcurrency = DefaultDispatchConcurrency
	}
	if c.RevokeTimeoutSeconds <= 0 {
		c.RevokeTimeoutSeconds = DefaultRevokeTimeoutSeconds
	}
	if c.RetryMinMilliseconds <= 0 {
		c.RetryMinMilliseconds = DefaultRetryMinMilliseconds
	}
	if c.RetryMaxSeconds <= 0 {
		c.RetryMaxSeconds = DefaultRetryMaxSeconds
	}
	if c.MaxPollRecords <= 0 {
		c.MaxPollRecords = DefaultMaxPollRecords
	}
	if c.PartitionQueueSize <= 0 {
		c.PartitionQueueSize = DefaultPartitionQueueSize
	}
	if c.CommitIntervalMilliseconds <= 0 {
		c.CommitIntervalMilliseconds = DefaultCommitIntervalMilliseconds
	}
	if c.MaxUncommittedRecords <= 0 {
		c.MaxUncommittedRecords = DefaultMaxUncommittedRecords
	}
	return c
}

package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	goredis "github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"

	"github.com/soasurs/cordis/pkg/kafka"
)

const (
	defaultShardCount    = 16
	defaultMaxStreamLen  = int64(100000)
	defaultConsumerGroup = "presence-relay"
	defaultBatchSize     = int64(100)
	defaultMaxAttempts   = 16
	defaultPollInterval  = 500 * time.Millisecond
	defaultClaimIdle     = 5 * time.Second
	maxDeadLetterErrLen  = 2048
)

// BatchPublisher publishes a batch of Kafka records and returns results in
// input order. *kafka.Publisher implements this interface.
type BatchPublisher interface {
	PublishBatchWithResults(ctx context.Context, batch []kafka.Record) []kafka.PublishResult
}

// Config configures the sharded Redis Streams outbox and relay for Presence.
type Config struct {
	Redis         *redis.Redis
	Publisher     BatchPublisher
	ShardCount    int
	MaxStreamLen  int64
	ConsumerGroup string
	ConsumerName  string
	BatchSize     int64
	MaxAttempts   int
	PollInterval  time.Duration
	ClaimIdle     time.Duration
}

// Outbox buffers Presence events in Redis Streams (hash-tagged per shard for
// Redis Cluster compatibility) and relays them to Kafka with retries and DLQ.
type Outbox struct {
	cfg    Config
	wakeCh chan struct{}
}

// New validates cfg and creates a Presence Outbox.
func New(cfg Config) (*Outbox, error) {
	if cfg.Redis == nil {
		return nil, errors.New("presence outbox: redis is required")
	}
	if cfg.Publisher == nil || (reflect.ValueOf(cfg.Publisher).Kind() == reflect.Pointer && reflect.ValueOf(cfg.Publisher).IsNil()) {
		return nil, errors.New("presence outbox: publisher is required")
	}
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = defaultShardCount
	}
	if cfg.MaxStreamLen <= 0 {
		cfg.MaxStreamLen = defaultMaxStreamLen
	}
	if strings.TrimSpace(cfg.ConsumerGroup) == "" {
		cfg.ConsumerGroup = defaultConsumerGroup
	}
	if strings.TrimSpace(cfg.ConsumerName) == "" {
		cfg.ConsumerName = defaultConsumerName()
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}
	if cfg.MaxAttempts < 0 {
		return nil, errors.New("presence outbox: max attempts must not be negative")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = defaultMaxAttempts
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.ClaimIdle <= 0 {
		cfg.ClaimIdle = defaultClaimIdle
	}
	return &Outbox{
		cfg:    cfg,
		wakeCh: make(chan struct{}, 1),
	}, nil
}

// Enqueue appends one Presence event to the user's shard stream.
func (o *Outbox) Enqueue(ctx context.Context, userID int64, key, payload []byte) error {
	shard := shardForUser(userID, o.cfg.ShardCount)
	traceBytes := kafka.MarshalTraceContext(ctx)
	createdAt := time.Now().UnixMilli()
	err := o.cfg.Redis.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
		pipe.XAdd(ctx, &goredis.XAddArgs{
			Stream: streamKey(shard),
			MaxLen: o.cfg.MaxStreamLen,
			Approx: true,
			Values: map[string]any{
				"key":        string(key),
				"payload":    string(payload),
				"trace":      string(traceBytes),
				"created_at": strconv.FormatInt(createdAt, 10),
			},
		})
		return nil
	})
	if err != nil {
		presenceOutboxEventsTotal.WithLabelValues("enqueue_error").Inc()
		return err
	}
	presenceOutboxEventsTotal.WithLabelValues("enqueued").Inc()
	o.signalWake()
	return nil
}

// Run drains all shards on enqueue wakeups or the configured poll interval
// until ctx is canceled.
func (o *Outbox) Run(ctx context.Context) error {
	ticker := time.NewTicker(o.cfg.PollInterval)
	defer ticker.Stop()
	for {
		if err := o.DrainOnce(ctx); err != nil && ctx.Err() == nil {
			logx.WithContext(ctx).Errorw("presence outbox drain failed", logx.Field("error", err))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-o.wakeCh:
		case <-ticker.C:
		}
	}
}

// DrainOnce processes pending and new entries across every shard once.
func (o *Outbox) DrainOnce(ctx context.Context) error {
	var errs []error
	for shard := range o.cfg.ShardCount {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := o.processShard(ctx, shard); err != nil && ctx.Err() == nil {
			errs = append(errs, fmt.Errorf("shard %d: %w", shard, err))
		}
	}
	return errors.Join(errs...)
}

func (o *Outbox) processShard(ctx context.Context, shard int) error {
	stream := streamKey(shard)
	if err := o.ensureGroup(ctx, stream); err != nil {
		return err
	}
	if err := o.drainAutoClaim(ctx, shard, stream); err != nil {
		return err
	}
	return o.drainNew(ctx, shard, stream)
}

func (o *Outbox) ensureGroup(ctx context.Context, stream string) error {
	var cmd *goredis.StatusCmd
	err := o.cfg.Redis.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
		cmd = pipe.XGroupCreateMkStream(ctx, stream, o.cfg.ConsumerGroup, "0")
		return nil
	})
	if err != nil && !isBusyGroupError(err) {
		return err
	}
	if cmd != nil && cmd.Err() != nil && !isBusyGroupError(cmd.Err()) {
		return cmd.Err()
	}
	return nil
}

func (o *Outbox) drainAutoClaim(ctx context.Context, shard int, stream string) error {
	start := "0-0"
	for {
		var claimCmd *goredis.XAutoClaimCmd
		err := o.cfg.Redis.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
			claimCmd = pipe.XAutoClaim(ctx, &goredis.XAutoClaimArgs{
				Stream:   stream,
				Group:    o.cfg.ConsumerGroup,
				Consumer: o.cfg.ConsumerName,
				MinIdle:  o.cfg.ClaimIdle,
				Start:    start,
				Count:    o.cfg.BatchSize,
			})
			return nil
		})
		if err != nil {
			return err
		}
		messages, nextStart, err := claimCmd.Result()
		if err != nil {
			return err
		}
		if len(messages) > 0 {
			if err := o.handleMessages(ctx, shard, stream, messages); err != nil {
				return err
			}
		}
		if nextStart == "0-0" || len(messages) == 0 {
			return nil
		}
		start = nextStart
	}
}

func (o *Outbox) drainNew(ctx context.Context, shard int, stream string) error {
	for {
		var readCmd *goredis.XStreamSliceCmd
		err := o.cfg.Redis.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
			readCmd = pipe.XReadGroup(ctx, &goredis.XReadGroupArgs{
				Group:    o.cfg.ConsumerGroup,
				Consumer: o.cfg.ConsumerName,
				Streams:  []string{stream, ">"},
				Count:    o.cfg.BatchSize,
				Block:    -1,
			})
			return nil
		})
		if err != nil && !errors.Is(err, goredis.Nil) {
			return err
		}
		streams, err := readCmd.Result()
		if errors.Is(err, goredis.Nil) {
			return nil
		}
		if err != nil {
			return err
		}
		var messages []goredis.XMessage
		for _, item := range streams {
			messages = append(messages, item.Messages...)
		}
		if len(messages) == 0 {
			return nil
		}
		if err := o.handleMessages(ctx, shard, stream, messages); err != nil {
			return err
		}
		if int64(len(messages)) < o.cfg.BatchSize {
			return nil
		}
	}
}

func (o *Outbox) handleMessages(ctx context.Context, shard int, stream string, messages []goredis.XMessage) error {
	records := make([]kafka.Record, len(messages))
	for i, msg := range messages {
		records[i] = kafka.Record{
			ID:           int64(i + 1),
			Key:          []byte(stringValue(msg.Values["key"])),
			Payload:      []byte(stringValue(msg.Values["payload"])),
			TraceContext: []byte(stringValue(msg.Values["trace"])),
		}
	}
	results := o.cfg.Publisher.PublishBatchWithResults(ctx, records)

	attemptsHash := attemptsKey(shard)
	dlq := dlqKey(shard)
	var ackIDs []string
	var failIndices []int
	var failCmds []*goredis.IntCmd

	for i, result := range results {
		if result.Err == nil {
			ackIDs = append(ackIDs, messages[i].ID)
			continue
		}
		failIndices = append(failIndices, i)
	}

	if len(failIndices) > 0 {
		failCmds = make([]*goredis.IntCmd, len(failIndices))
		if err := o.cfg.Redis.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
			for j, idx := range failIndices {
				failCmds[j] = pipe.HIncrBy(ctx, attemptsHash, messages[idx].ID, 1)
			}
			return nil
		}); err != nil {
			return err
		}
	}

	now := time.Now().UnixMilli()
	var deadLetters []struct {
		msg      goredis.XMessage
		attempts int64
		lastErr  string
	}
	for j, idx := range failIndices {
		attempts, err := failCmds[j].Result()
		if err != nil {
			return err
		}
		if o.cfg.MaxAttempts > 0 && attempts >= int64(o.cfg.MaxAttempts) {
			deadLetters = append(deadLetters, struct {
				msg      goredis.XMessage
				attempts int64
				lastErr  string
			}{
				msg:      messages[idx],
				attempts: attempts,
				lastErr:  truncateString(results[idx].Err.Error(), maxDeadLetterErrLen),
			})
			ackIDs = append(ackIDs, messages[idx].ID)
			continue
		}
		presenceOutboxEventsTotal.WithLabelValues("failed").Inc()
	}

	if len(ackIDs) == 0 && len(deadLetters) == 0 {
		return nil
	}
	err := o.cfg.Redis.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
		for _, dl := range deadLetters {
			pipe.XAdd(ctx, &goredis.XAddArgs{
				Stream: dlq,
				MaxLen: o.cfg.MaxStreamLen,
				Approx: true,
				Values: map[string]any{
					"stream_id":        dl.msg.ID,
					"key":              stringValue(dl.msg.Values["key"]),
					"payload":          stringValue(dl.msg.Values["payload"]),
					"trace":            stringValue(dl.msg.Values["trace"]),
					"created_at":       stringValue(dl.msg.Values["created_at"]),
					"attempts":         strconv.FormatInt(dl.attempts, 10),
					"last_error":       dl.lastErr,
					"dead_lettered_at": strconv.FormatInt(now, 10),
				},
			})
		}
		if len(ackIDs) > 0 {
			pipe.XAck(ctx, stream, o.cfg.ConsumerGroup, ackIDs...)
			pipe.XDel(ctx, stream, ackIDs...)
			pipe.HDel(ctx, attemptsHash, ackIDs...)
		}
		return nil
	})
	if err != nil {
		return err
	}
	published := len(ackIDs) - len(deadLetters)
	if published > 0 {
		presenceOutboxEventsTotal.WithLabelValues("published").Add(float64(published))
	}
	if len(deadLetters) > 0 {
		presenceOutboxEventsTotal.WithLabelValues("dead_lettered").Add(float64(len(deadLetters)))
		presenceOutboxDeadLetteredTotal.Add(float64(len(deadLetters)))
		for _, dl := range deadLetters {
			logx.WithContext(ctx).Errorw("presence outbox record quarantined to dead-letter stream",
				logx.Field("stream", stream),
				logx.Field("stream_id", dl.msg.ID),
				logx.Field("attempts", dl.attempts),
				logx.Field("error", dl.lastErr),
			)
		}
	}
	return nil
}

// ListDeadLetters returns recent dead-letter entries for one shard.
func (o *Outbox) ListDeadLetters(ctx context.Context, shard int, count int64) ([]goredis.XMessage, error) {
	if count <= 0 {
		count = 100
	}
	var cmd *goredis.XMessageSliceCmd
	err := o.cfg.Redis.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
		cmd = pipe.XRevRangeN(ctx, dlqKey(shard), "+", "-", count)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return cmd.Result()
}

func (o *Outbox) signalWake() {
	select {
	case o.wakeCh <- struct{}{}:
	default:
	}
}

func shardForUser(userID int64, shardCount int) int {
	v := uint64(userID)
	if userID < 0 {
		v = uint64(-userID)
	}
	return int(v % uint64(shardCount))
}

func streamKey(shard int) string {
	return fmt.Sprintf("presence:outbox:{%d}", shard)
}

func dlqKey(shard int) string {
	return fmt.Sprintf("presence:outbox:{%d}:dlq", shard)
}

func attemptsKey(shard int) string {
	return fmt.Sprintf("presence:outbox:{%d}:attempts", shard)
}

func isBusyGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

func stringValue(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return ""
}

func truncateString(msg string, maxBytes int) string {
	if maxBytes <= 0 || len(msg) <= maxBytes {
		return msg
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}

func defaultConsumerName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "presence"
	}
	var raw [4]byte
	_, _ = rand.Read(raw[:])
	return fmt.Sprintf("%s-%s", host, hex.EncodeToString(raw[:]))
}

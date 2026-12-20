//go:build integration

package outbox

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/stores/redis"

	"github.com/soasurs/cordis/internal/testkit"
	"github.com/soasurs/cordis/pkg/kafka"
)

type fakeBatchPublisher struct {
	mu      sync.Mutex
	fail    bool
	failKey string
	sent    []string
}

func (p *fakeBatchPublisher) PublishBatchWithResults(_ context.Context, batch []kafka.Record) []kafka.PublishResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	results := make([]kafka.PublishResult, len(batch))
	for i, rec := range batch {
		if p.fail || (p.failKey != "" && string(rec.Key) == p.failKey) {
			results[i] = kafka.PublishResult{ID: rec.ID, Err: errors.New("kafka unavailable")}
			continue
		}
		p.sent = append(p.sent, string(rec.Payload))
		results[i] = kafka.PublishResult{ID: rec.ID, Offset: int64(i + 1)}
	}
	return results
}

func TestRedisOutboxRecoveryAndDLQ(t *testing.T) {
	addr := testkit.StartRedis(t).Address
	rds, err := redis.NewRedis(redis.RedisConf{Host: addr, Type: redis.NodeType})
	require.NoError(t, err)

	pub := &fakeBatchPublisher{fail: true}
	ob, err := New(Config{
		Redis:        rds,
		Publisher:    pub,
		ShardCount:   2,
		MaxAttempts:  2,
		BatchSize:    10,
		PollInterval: 20 * time.Millisecond,
		ClaimIdle:    1 * time.Millisecond,
	})
	require.NoError(t, err)

	require.NoError(t, ob.Enqueue(t.Context(), 10, []byte("10"), []byte(`{"v":1}`)))
	require.NoError(t, ob.DrainOnce(t.Context()))
	pub.mu.Lock()
	require.Empty(t, pub.sent)
	pub.mu.Unlock()

	// Recover Kafka before MaxAttempts: message is reclaimed and published.
	time.Sleep(10 * time.Millisecond)
	pub.mu.Lock()
	pub.fail = false
	pub.mu.Unlock()
	require.NoError(t, ob.DrainOnce(t.Context()))
	pub.mu.Lock()
	require.Equal(t, []string{`{"v":1}`}, pub.sent)
	pub.mu.Unlock()

	// Poison key fails twice and is quarantined to the DLQ stream.
	pub.mu.Lock()
	pub.failKey = "poison"
	pub.mu.Unlock()
	require.NoError(t, ob.Enqueue(t.Context(), 11, []byte("poison"), []byte(`{"bad":true}`)))
	require.NoError(t, ob.DrainOnce(t.Context()))
	time.Sleep(10 * time.Millisecond)
	require.NoError(t, ob.DrainOnce(t.Context()))

	dlq, err := ob.ListDeadLetters(t.Context(), shardForUser(11, 2), 10)
	require.NoError(t, err)
	require.Len(t, dlq, 1)
	require.Equal(t, "poison", stringValue(dlq[0].Values["key"]))
	require.Equal(t, "2", stringValue(dlq[0].Values["attempts"]))
}

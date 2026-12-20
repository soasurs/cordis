//go:build integration

package relay

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/internal/testkit"
	"github.com/soasurs/cordis/pkg/database"
	"github.com/soasurs/cordis/pkg/kafka"
	"github.com/soasurs/cordis/pkg/outbox"
)

type selectivePublisher struct {
	mu         sync.Mutex
	failID     int64
	failErr    error
	delivered  []int64
	publishCnt int
}

func (p *selectivePublisher) PublishBatchWithResults(_ context.Context, batch []kafka.Record) []kafka.PublishResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	results := make([]kafka.PublishResult, len(batch))
	for i, rec := range batch {
		p.publishCnt++
		if rec.ID == p.failID {
			results[i] = kafka.PublishResult{ID: rec.ID, Err: p.failErr}
			continue
		}
		p.delivered = append(p.delivered, rec.ID)
		results[i] = kafka.PublishResult{ID: rec.ID, Partition: 0, Offset: int64(p.publishCnt)}
	}
	return results
}

func TestRelayQuarantinesPoisonEventAndUnblocksStream(t *testing.T) {
	pg := testkit.StartPostgres(t)
	pool, err := database.NewPostgresPool(t.Context(), database.Config{DataSource: pg.DSN})
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	tables := outbox.Tables{
		Streams:     "relay_dlq_streams",
		Events:      "relay_dlq_events",
		DeadLetters: "relay_dlq_dead_letters",
	}
	_, err = pool.Exec(t.Context(), `
CREATE TABLE relay_dlq_streams (
    stream_key     TEXT PRIMARY KEY,
    relay_shard_id INT NOT NULL CHECK (relay_shard_id >= 0),
    last_sequence  BIGINT NOT NULL DEFAULT 0 CHECK (last_sequence >= 0)
);
CREATE TABLE relay_dlq_events (
    outbox_id        BIGINT PRIMARY KEY CHECK (outbox_id > 0),
    event_id         BIGINT NOT NULL CHECK (event_id > 0),
    delivery_index   INT NOT NULL DEFAULT 0 CHECK (delivery_index >= 0),
    stream_key       TEXT NOT NULL,
    relay_shard_id   INT NOT NULL CHECK (relay_shard_id >= 0),
    stream_sequence  BIGINT NOT NULL CHECK (stream_sequence > 0),
    topic            TEXT NOT NULL CHECK (topic <> ''),
    event_type       TEXT NOT NULL CHECK (event_type <> ''),
    key              BYTEA NOT NULL,
    payload          BYTEA NOT NULL,
    trace_context    BYTEA NOT NULL DEFAULT ''::BYTEA,
    attempts         INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at  BIGINT NOT NULL DEFAULT 0 CHECK (next_attempt_at >= 0),
    created_at       BIGINT NOT NULL CHECK (created_at > 0),
    UNIQUE (stream_key, stream_sequence),
    UNIQUE (event_id, delivery_index)
);
CREATE TABLE relay_dlq_dead_letters (
    outbox_id        BIGINT PRIMARY KEY CHECK (outbox_id > 0),
    event_id         BIGINT NOT NULL CHECK (event_id > 0),
    delivery_index   INT NOT NULL DEFAULT 0 CHECK (delivery_index >= 0),
    stream_key       TEXT NOT NULL,
    relay_shard_id   INT NOT NULL CHECK (relay_shard_id >= 0),
    stream_sequence  BIGINT NOT NULL CHECK (stream_sequence > 0),
    topic            TEXT NOT NULL CHECK (topic <> ''),
    event_type       TEXT NOT NULL CHECK (event_type <> ''),
    key              BYTEA NOT NULL,
    payload          BYTEA NOT NULL,
    trace_context    BYTEA NOT NULL DEFAULT ''::BYTEA,
    attempts         INT NOT NULL CHECK (attempts > 0),
    last_error       TEXT NOT NULL DEFAULT '',
    created_at       BIGINT NOT NULL CHECK (created_at > 0),
    dead_lettered_at BIGINT NOT NULL CHECK (dead_lettered_at > 0)
);
`)
	require.NoError(t, err)

	now := time.Now().UnixMilli()
	require.NoError(t, outbox.EnsureStream(t.Context(), pool, tables.Streams, "s1", 0))
	rng, err := outbox.ReserveSequences(t.Context(), pool, tables.Streams, "s1", 2)
	require.NoError(t, err)
	require.NoError(t, outbox.InsertBatch(t.Context(), pool, tables.Events, []outbox.Record{
		{
			OutboxID: 11, EventID: 110, StreamKey: "s1", RelayShardID: rng.ShardID,
			StreamSequence: rng.FirstSequence, Topic: "t", EventType: "poison",
			Key: []byte("k"), Payload: []byte(`{}`), CreatedAt: now,
		},
		{
			OutboxID: 12, EventID: 120, StreamKey: "s1", RelayShardID: rng.ShardID,
			StreamSequence: rng.LastSequence, Topic: "t", EventType: "healthy",
			Key: []byte("k"), Payload: []byte(`{}`), CreatedAt: now + 1,
		},
	}))

	pub := &selectivePublisher{failID: 11, failErr: errors.New("broker rejected poison record")}
	r, err := New(Config{
		DB:           pool,
		Tables:       tables,
		Publisher:    pub,
		Namespace:    "cordis.test.dlq",
		Workers:      1,
		BatchSize:    10,
		MaxAttempts:  2,
		PollInterval: 10 * time.Millisecond,
		TimeSlice:    50 * time.Millisecond,
		BackoffMin:   5 * time.Millisecond,
		BackoffMax:   10 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Run(ctx)
	}()

	require.Eventually(t, func() bool {
		return r.Metrics().DeadLettered.Load() == 1 && r.Metrics().Published.Load() == 1
	}, 4*time.Second, 20*time.Millisecond)
	cancel()
	<-done

	dlq, err := outbox.ListDeadLetters(t.Context(), pool, tables.DeadLetters, 10)
	require.NoError(t, err)
	require.Len(t, dlq, 1)
	require.Equal(t, int64(11), dlq[0].OutboxID)
	require.Equal(t, 2, dlq[0].Attempts)
	require.Contains(t, dlq[0].LastError, "broker rejected poison record")

	pub.mu.Lock()
	delivered := append([]int64(nil), pub.delivered...)
	pub.mu.Unlock()
	require.Equal(t, []int64{12}, delivered)
}

//go:build integration

package outbox

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/internal/testkit"
	"github.com/soasurs/cordis/pkg/database"
)

func TestDeadLetterMoveListAndReplayWithPostgres(t *testing.T) {
	pg := testkit.StartPostgres(t)
	pool, err := database.NewPostgresPool(t.Context(), database.Config{DataSource: pg.DSN})
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	const (
		streamsTable     = "dlq_test_streams"
		eventsTable      = "dlq_test_events"
		deadLettersTable = "dlq_test_dead_letters"
	)
	_, err = pool.Exec(t.Context(), `
CREATE TABLE dlq_test_streams (
    stream_key     TEXT PRIMARY KEY,
    relay_shard_id INT NOT NULL CHECK (relay_shard_id >= 0),
    last_sequence  BIGINT NOT NULL DEFAULT 0 CHECK (last_sequence >= 0)
);
CREATE TABLE dlq_test_events (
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
CREATE TABLE dlq_test_dead_letters (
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
	require.NoError(t, EnsureStream(t.Context(), pool, streamsTable, "stream-1", 0))
	rng, err := ReserveSequences(t.Context(), pool, streamsTable, "stream-1", 2)
	require.NoError(t, err)
	require.NoError(t, InsertBatch(t.Context(), pool, eventsTable, []Record{
		{
			OutboxID: 1, EventID: 101, StreamKey: "stream-1", RelayShardID: rng.ShardID,
			StreamSequence: rng.FirstSequence, Topic: "t", EventType: "e.1",
			Key: []byte("k1"), Payload: []byte(`{"n":1}`), CreatedAt: now,
		},
		{
			OutboxID: 2, EventID: 102, StreamKey: "stream-1", RelayShardID: rng.ShardID,
			StreamSequence: rng.LastSequence, Topic: "t", EventType: "e.2",
			Key: []byte("k1"), Payload: []byte(`{"n":2}`), CreatedAt: now + 1,
		},
	}))

	longErr := strings.Repeat("x", maxDeadLetterErrorBytes+256)
	require.NoError(t, MoveToDeadLetters(t.Context(), pool, eventsTable, deadLettersTable, []DeadLetterMove{
		{OutboxID: 1, Attempts: 3, LastError: longErr, DeadLetteredAt: now + 10},
	}))

	// Moving head row 1 unblocks row 2 immediately.
	heads, err := SelectHeads(t.Context(), pool, eventsTable, 0, now+20, 10)
	require.NoError(t, err)
	require.Len(t, heads, 1)
	require.Equal(t, int64(2), heads[0].OutboxID)

	dlq, err := ListDeadLetters(t.Context(), pool, deadLettersTable, 10)
	require.NoError(t, err)
	require.Len(t, dlq, 1)
	require.Equal(t, int64(1), dlq[0].OutboxID)
	require.Equal(t, 3, dlq[0].Attempts)
	require.Len(t, dlq[0].LastError, maxDeadLetterErrorBytes)

	replayed, err := ReplayDeadLetters(t.Context(), pool, eventsTable, deadLettersTable, []int64{1}, now+30)
	require.NoError(t, err)
	require.Equal(t, int64(1), replayed)

	dlq, err = ListDeadLetters(t.Context(), pool, deadLettersTable, 10)
	require.NoError(t, err)
	require.Empty(t, dlq)

	heads, err = SelectHeads(t.Context(), pool, eventsTable, 0, now+30, 10)
	require.NoError(t, err)
	require.Len(t, heads, 1)
	require.Equal(t, int64(1), heads[0].OutboxID)
	require.Equal(t, 0, heads[0].Attempts)
}

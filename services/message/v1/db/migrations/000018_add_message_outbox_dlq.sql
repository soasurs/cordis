CREATE TABLE IF NOT EXISTS message_outbox_dead_letters (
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

CREATE INDEX IF NOT EXISTS idx_message_outbox_dead_letters_dead_lettered_at
    ON message_outbox_dead_letters (dead_lettered_at DESC, outbox_id DESC);

CREATE TABLE IF NOT EXISTS read_state_outbox_dead_letters (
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

CREATE INDEX IF NOT EXISTS idx_read_state_outbox_dead_letters_dead_lettered_at
    ON read_state_outbox_dead_letters (dead_lettered_at DESC, outbox_id DESC);

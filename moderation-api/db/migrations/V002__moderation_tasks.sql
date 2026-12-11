CREATE TABLE moderation_results (
    id SERIAL PRIMARY KEY,
    item_id INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'completed', 'failed')),
    is_violation BOOLEAN,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ,
    CHECK (
        (status = 'pending' AND is_violation IS NULL AND error_message IS NULL AND processed_at IS NULL)
        OR (status = 'completed' AND is_violation IS NOT NULL AND error_message IS NULL AND processed_at IS NOT NULL)
        OR (status = 'failed' AND is_violation IS NULL AND error_message IS NOT NULL AND processed_at IS NOT NULL)
    )
);

CREATE INDEX moderation_results_status_created_idx
    ON moderation_results (status, created_at);
CREATE INDEX moderation_results_status_processed_idx
    ON moderation_results (status, processed_at);

CREATE TABLE outbox (
    event_id UUID PRIMARY KEY,
    topic TEXT NOT NULL,
    key TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_unpublished_idx ON outbox (created_at)
    WHERE published_at IS NULL;

CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

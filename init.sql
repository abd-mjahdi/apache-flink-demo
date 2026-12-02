CREATE TABLE IF NOT EXISTS word_counts (
    id           BIGSERIAL PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    word         TEXT        NOT NULL,
    word_count   BIGINT      NOT NULL
);

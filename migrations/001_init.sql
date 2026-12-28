CREATE TABLE IF NOT EXISTS metrics_history (
    id BIGSERIAL PRIMARY KEY,
    host TEXT NOT NULL,
    collected_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL,
    cpu_usage DOUBLE PRECISION NOT NULL,
    cpu_count BIGINT NOT NULL DEFAULT 0,
    memory_usage DOUBLE PRECISION NOT NULL,
    memory_total BIGINT NOT NULL,
    memory_used BIGINT NOT NULL,
    uptime BIGINT NOT NULL,
    load_avg DOUBLE PRECISION[] NOT NULL,
    max_temp DOUBLE PRECISION NOT NULL,
    temperatures JSONB NOT NULL DEFAULT '{}'::jsonb,
    reason TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_metrics_history_host_time
    ON metrics_history (host, collected_at DESC);

CREATE TABLE IF NOT EXISTS incidents (
    id BIGSERIAL PRIMARY KEY,
    host TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    opened_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_incidents_host_open
    ON incidents (host, opened_at DESC)
    WHERE resolved_at IS NULL;

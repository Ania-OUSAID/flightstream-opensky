CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.aggregates (
    aggregate_id TEXT NOT NULL,
    window_type TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    origin_country TEXT NOT NULL,
    flights_count BIGINT NOT NULL,
    avg_altitude_m DOUBLE PRECISION,
    avg_speed_kmh DOUBLE PRECISION,
    on_ground_count BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_aggregates_created_at ON gold.aggregates(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_aggregates_country_window ON gold.aggregates(origin_country, window_start DESC);

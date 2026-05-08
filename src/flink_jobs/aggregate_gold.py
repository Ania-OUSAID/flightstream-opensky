"""Job Flink Gold : silver_events -> gold_output + PostgreSQL.

Deux fenêtres sont calculées :
- Tumbling Window de 1 minute ;
- Sliding Window de 5 minutes, recalculée toutes les 1 minute.
"""

from __future__ import annotations

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

from common_sql import gold_kafka_ddl, gold_postgres_ddl, silver_events_ddl

TUMBLING_QUERY = """
SELECT
    CONCAT('tumbling_', origin_country, '_', CAST(TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS STRING)) AS aggregate_id,
    'TUMBLING_1_MIN' AS window_type,
    TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window_start,
    TUMBLE_END(event_time, INTERVAL '1' MINUTE) AS window_end,
    origin_country,
    COUNT(*) AS flights_count,
    ROUND(AVG(altitude_m), 2) AS avg_altitude_m,
    ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh,
    SUM(CASE WHEN on_ground THEN 1 ELSE 0 END) AS on_ground_count,
    CURRENT_TIMESTAMP AS created_at
FROM silver_events
WHERE is_valid = TRUE
GROUP BY origin_country, TUMBLE(event_time, INTERVAL '1' MINUTE)
"""

SLIDING_QUERY = """
SELECT
    CONCAT('sliding_', origin_country, '_', CAST(HOP_START(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS STRING)) AS aggregate_id,
    'SLIDING_5_MIN_EVERY_1_MIN' AS window_type,
    HOP_START(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS window_start,
    HOP_END(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS window_end,
    origin_country,
    COUNT(*) AS flights_count,
    ROUND(AVG(altitude_m), 2) AS avg_altitude_m,
    ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh,
    SUM(CASE WHEN on_ground THEN 1 ELSE 0 END) AS on_ground_count,
    CURRENT_TIMESTAMP AS created_at
FROM silver_events
WHERE is_valid = TRUE
GROUP BY origin_country, HOP(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE)
"""
TUMBLING_PG_QUERY = """
SELECT
    CONCAT('tumbling_', origin_country, '_', CAST(TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS STRING)) AS aggregate_id,
    'TUMBLING_1_MIN' AS window_type,
    CAST(TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS STRING) AS window_start,
    CAST(TUMBLE_END(event_time, INTERVAL '1' MINUTE) AS STRING) AS window_end,
    origin_country,
    COUNT(*) AS flights_count,
    ROUND(AVG(altitude_m), 2) AS avg_altitude_m,
    ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh,
    SUM(CASE WHEN on_ground THEN 1 ELSE 0 END) AS on_ground_count
FROM silver_events
WHERE is_valid = TRUE
GROUP BY origin_country, TUMBLE(event_time, INTERVAL '1' MINUTE)
"""

SLIDING_PG_QUERY = """
SELECT
    CONCAT('sliding_', origin_country, '_', CAST(HOP_START(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS STRING)) AS aggregate_id,
    'SLIDING_5_MIN_EVERY_1_MIN' AS window_type,
    CAST(HOP_START(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS STRING) AS window_start,
    CAST(HOP_END(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS STRING) AS window_end,
    origin_country,
    COUNT(*) AS flights_count,
    ROUND(AVG(altitude_m), 2) AS avg_altitude_m,
    ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh,
    SUM(CASE WHEN on_ground THEN 1 ELSE 0 END) AS on_ground_count
FROM silver_events
WHERE is_valid = TRUE
GROUP BY origin_country, HOP(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE)
"""

def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    env.enable_checkpointing(30_000)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    table_env = StreamTableEnvironment.create(env, environment_settings=settings)

    table_env.get_config().set("pipeline.name", "flightstream-aggregate-gold")
    table_env.get_config().set("table.exec.source.idle-timeout", "30s")
    table_env.get_config().set("table.local-time-zone", "UTC")

    table_env.execute_sql(silver_events_ddl())
    table_env.execute_sql(gold_kafka_ddl())
    table_env.execute_sql(gold_postgres_ddl())

    statement_set = table_env.create_statement_set()
    statement_set.add_insert_sql(f"INSERT INTO gold_output {TUMBLING_QUERY}")
    statement_set.add_insert_sql(f"INSERT INTO gold_aggregates_pg {TUMBLING_PG_QUERY}")
    statement_set.add_insert_sql(f"INSERT INTO gold_output {SLIDING_QUERY}")
    statement_set.add_insert_sql(f"INSERT INTO gold_aggregates_pg {SLIDING_PG_QUERY}")
    statement_set.execute().wait()


if __name__ == "__main__":
    main()

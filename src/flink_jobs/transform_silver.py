"""Job Flink Silver : raw_events -> silver_events.

Rôles :
- consommer le topic Bronze raw_events ;
- appliquer l'event time + watermark ;
- filtrer les positions invalides ;
- normaliser les champs utiles ;
- publier dans le topic Silver silver_events.
"""

from __future__ import annotations

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

from common_sql import raw_events_ddl, silver_events_ddl


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    env.enable_checkpointing(30_000)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    table_env = StreamTableEnvironment.create(env, environment_settings=settings)

    table_env.get_config().set("pipeline.name", "flightstream-transform-silver")
    table_env.get_config().set("table.exec.source.idle-timeout", "30s")
    table_env.get_config().set("table.local-time-zone", "UTC")

    table_env.execute_sql(raw_events_ddl())
    table_env.execute_sql(silver_events_ddl())

    table_env.execute_sql(
        """
        INSERT INTO silver_events
        SELECT
            event_id,
            event_time_ms,
            source,
            icao24,
            UPPER(TRIM(COALESCE(callsign, 'UNKNOWN'))) AS callsign,
            COALESCE(origin_country, 'UNKNOWN') AS origin_country,
            longitude,
            latitude,
            COALESCE(baro_altitude, geo_altitude, 0.0) AS altitude_m,
            COALESCE(on_ground, FALSE) AS on_ground,
            COALESCE(velocity, 0.0) AS speed_mps,
            ROUND(COALESCE(velocity, 0.0) * 3.6, 2) AS speed_kmh,
            COALESCE(true_track, 0.0) AS heading_deg,
            COALESCE(vertical_rate, 0.0) AS vertical_rate_mps,
            COALESCE(geo_altitude, baro_altitude, 0.0) AS geo_altitude_m,
            COALESCE(position_source, -1) AS position_source,
            TRUE AS is_valid
        FROM raw_events
        WHERE
            event_id IS NOT NULL
            AND event_time_ms IS NOT NULL
            AND icao24 IS NOT NULL
            AND latitude BETWEEN -90.0 AND 90.0
            AND longitude BETWEEN -180.0 AND 180.0
        """
    ).wait()


if __name__ == "__main__":
    main()

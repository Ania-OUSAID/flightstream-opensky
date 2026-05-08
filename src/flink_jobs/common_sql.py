"""Fragments SQL communs aux jobs Flink."""

from __future__ import annotations

import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "raw_events")
SILVER_TOPIC = os.getenv("SILVER_TOPIC", "silver_events")
GOLD_TOPIC = os.getenv("GOLD_TOPIC", "gold_output")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "flightstream")
POSTGRES_USER = os.getenv("POSTGRES_USER", "flightstream")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "flightstream")
POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def raw_events_ddl() -> str:
    return f"""
    CREATE TABLE raw_events (
        event_id STRING,
        `timestamp` STRING,
        event_time_ms BIGINT,
        ingestion_time STRING,
        source STRING,
        icao24 STRING,
        callsign STRING,
        origin_country STRING,
        time_position BIGINT,
        last_contact BIGINT,
        longitude DOUBLE,
        latitude DOUBLE,
        baro_altitude DOUBLE,
        on_ground BOOLEAN,
        velocity DOUBLE,
        true_track DOUBLE,
        vertical_rate DOUBLE,
        geo_altitude DOUBLE,
        squawk STRING,
        spi BOOLEAN,
        position_source INT,
        category INT,
        payload MAP<STRING, STRING>,
        event_time AS TO_TIMESTAMP_LTZ(event_time_ms, 3),
        WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{RAW_TOPIC}',
        'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
        'properties.group.id' = 'flightstream-flink-raw',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true',
        'json.fail-on-missing-field' = 'false'
    )
    """


def silver_events_ddl(connector: str = "kafka") -> str:
    return f"""
    CREATE TABLE silver_events (
        event_id STRING,
        event_time_ms BIGINT,
        event_time AS TO_TIMESTAMP_LTZ(event_time_ms, 3),
        source STRING,
        icao24 STRING,
        callsign STRING,
        origin_country STRING,
        longitude DOUBLE,
        latitude DOUBLE,
        altitude_m DOUBLE,
        on_ground BOOLEAN,
        speed_mps DOUBLE,
        speed_kmh DOUBLE,
        heading_deg DOUBLE,
        vertical_rate_mps DOUBLE,
        geo_altitude_m DOUBLE,
        position_source INT,
        is_valid BOOLEAN,
        processed_at AS PROCTIME(),
        WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
    ) WITH (
        'connector' = '{connector}',
        'topic' = '{SILVER_TOPIC}',
        'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
        'properties.group.id' = 'flightstream-flink-silver',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true',
        'json.fail-on-missing-field' = 'false'
    )
    """


def gold_kafka_ddl() -> str:
    return f"""
    CREATE TABLE gold_output (
        aggregate_id STRING,
        window_type STRING,
        window_start TIMESTAMP_LTZ(3),
        window_end TIMESTAMP_LTZ(3),
        origin_country STRING,
        flights_count BIGINT,
        avg_altitude_m DOUBLE,
        avg_speed_kmh DOUBLE,
        on_ground_count BIGINT,
        created_at TIMESTAMP_LTZ(3)
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{GOLD_TOPIC}',
        'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
        'format' = 'json',
        'json.timestamp-format.standard' = 'ISO-8601'
    )
    """


def gold_postgres_ddl() -> str:
    return f"""
    CREATE TABLE gold_aggregates_pg (
        aggregate_id STRING,
        window_type STRING,
        window_start STRING,
        window_end STRING,
        origin_country STRING,
        flights_count BIGINT,
        avg_altitude_m DOUBLE,
        avg_speed_kmh DOUBLE,
        on_ground_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{POSTGRES_URL}',
        'table-name' = 'gold.aggregates',
        'username' = '{POSTGRES_USER}',
        'password' = '{POSTGRES_PASSWORD}',
        'driver' = 'org.postgresql.Driver',
        'sink.buffer-flush.max-rows' = '1',
        'sink.buffer-flush.interval' = '1s'
    )
    """
"""Kafka Producer OpenSky -> raw_events.

Le producer récupère les state vectors OpenSky et publie un événement JSON par avion.
L'event time vient de time_position, puis last_contact, puis du timestamp global OpenSky.
"""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
LOGGER = logging.getLogger("opensky-producer")
STOP = False


def _stop_handler(signum: int, frame: Any) -> None:  # pragma: no cover
    global STOP
    STOP = True
    LOGGER.info("Signal %s reçu, arrêt propre du producer...", signum)


signal.signal(signal.SIGTERM, _stop_handler)
signal.signal(signal.SIGINT, _stop_handler)


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    raw_topic: str = os.getenv("RAW_TOPIC", "raw_events")
    opensky_base_url: str = os.getenv("OPENSKY_BASE_URL", "https://opensky-network.org/api/states/all")
    opensky_username: str | None = os.getenv("OPENSKY_USERNAME") or None
    opensky_password: str | None = os.getenv("OPENSKY_PASSWORD") or None
    poll_seconds: int = int(os.getenv("OPENSKY_POLL_SECONDS", "20"))
    limit: int = int(os.getenv("OPENSKY_LIMIT", "100"))
    synthetic_fallback: bool = os.getenv("ENABLE_SYNTHETIC_FALLBACK", "true").lower() == "true"
    request_timeout_seconds: int = int(os.getenv("OPENSKY_TIMEOUT_SECONDS", "15"))


def utc_iso_from_epoch_seconds(epoch_seconds: int | float | None) -> str:
    if not epoch_seconds:
        epoch_seconds = time.time()
    return datetime.fromtimestamp(float(epoch_seconds), tz=timezone.utc).isoformat(timespec="milliseconds")


def event_time_ms_from_seconds(epoch_seconds: int | float | None) -> int:
    if not epoch_seconds:
        epoch_seconds = time.time()
    return int(float(epoch_seconds) * 1000)


def state_to_event(state: list[Any], response_time: int | float | None) -> dict[str, Any] | None:
    """Transforme une ligne OpenSky en événement JSON stable.

    State vector OpenSky :
    [icao24, callsign, origin_country, time_position, last_contact, longitude, latitude,
     baro_altitude, on_ground, velocity, true_track, vertical_rate, sensors, geo_altitude,
     squawk, spi, position_source, category]
    """
    if not state or len(state) < 17:
        return None

    icao24 = state[0]
    if not icao24:
        return None

    time_position = state[3]
    last_contact = state[4]
    event_epoch = time_position or last_contact or response_time

    payload = {
        "icao24": icao24,
        "callsign": (state[1] or "").strip() or None,
        "origin_country": state[2] or "UNKNOWN",
        "time_position": time_position,
        "last_contact": last_contact,
        "longitude": state[5],
        "latitude": state[6],
        "baro_altitude": state[7],
        "on_ground": bool(state[8]) if state[8] is not None else False,
        "velocity": state[9],
        "true_track": state[10],
        "vertical_rate": state[11],
        "geo_altitude": state[13] if len(state) > 13 else None,
        "squawk": state[14] if len(state) > 14 else None,
        "spi": bool(state[15]) if len(state) > 15 and state[15] is not None else False,
        "position_source": state[16] if len(state) > 16 else None,
        "category": state[17] if len(state) > 17 else None,
    }

    # Champs top-level dupliqués volontairement pour simplifier Flink SQL.
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": utc_iso_from_epoch_seconds(event_epoch),
        "event_time_ms": event_time_ms_from_seconds(event_epoch),
        "ingestion_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "source": "opensky_network",
        **payload,
        "payload": payload,
    }


def fetch_opensky_states(settings: Settings) -> Iterable[dict[str, Any]]:
    auth = None
    if settings.opensky_username and settings.opensky_password:
        auth = (settings.opensky_username, settings.opensky_password)

    LOGGER.info("Appel OpenSky: %s", settings.opensky_base_url)
    response = requests.get(settings.opensky_base_url, timeout=settings.request_timeout_seconds, auth=auth)
    response.raise_for_status()
    data = response.json()

    response_time = data.get("time")
    states = data.get("states") or []
    random.shuffle(states)

    count = 0
    for state in states:
        if count >= settings.limit:
            break
        event = state_to_event(state, response_time)
        if event and event.get("latitude") is not None and event.get("longitude") is not None:
            count += 1
            yield event


def synthetic_events(limit: int) -> Iterable[dict[str, Any]]:
    """Fallback de démo si l'API OpenSky est temporairement indisponible."""
    countries = ["France", "Germany", "Spain", "Italy", "United Kingdom", "Netherlands"]
    now_seconds = time.time()
    for i in range(limit):
        icao24 = f"demo{i:06x}"[-6:]
        lat = random.uniform(41.0, 55.0)
        lon = random.uniform(-5.0, 12.0)
        altitude = random.uniform(8000, 12000)
        speed = random.uniform(180, 260)
        state = [
            icao24,
            f"FS{i:03d}",
            random.choice(countries),
            int(now_seconds),
            int(now_seconds),
            lon,
            lat,
            altitude,
            False,
            speed,
            random.uniform(0, 360),
            random.uniform(-5, 5),
            None,
            altitude + random.uniform(-100, 100),
            None,
            False,
            0,
            0,
        ]
        event = state_to_event(state, now_seconds)
        if event:
            event["source"] = "opensky_synthetic_fallback"
            yield event


def build_producer(settings: Settings) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        linger_ms=50,
        retries=5,
        acks="all",
        max_in_flight_requests_per_connection=1,
    )


def main() -> int:
    settings = Settings()
    producer = build_producer(settings)
    LOGGER.info("Producer démarré. Topic=%s Kafka=%s", settings.raw_topic, settings.kafka_bootstrap_servers)

    while not STOP:
        published = 0
        try:
            events = list(fetch_opensky_states(settings))
        except requests.HTTPError as exc:
            LOGGER.warning("Erreur HTTP OpenSky: %s", exc)
            if not settings.synthetic_fallback:
                events = []
            else:
                LOGGER.warning("Fallback synthétique activé.")
                events = list(synthetic_events(settings.limit))
        except (requests.RequestException, ValueError) as exc:
            LOGGER.warning("OpenSky indisponible ou réponse invalide: %s", exc)
            if not settings.synthetic_fallback:
                events = []
            else:
                LOGGER.warning("Fallback synthétique activé.")
                events = list(synthetic_events(settings.limit))

        for event in events:
            try:
                producer.send(settings.raw_topic, key=event["icao24"], value=event)
                published += 1
            except KafkaError:
                LOGGER.exception("Impossible de publier l'événement %s", event.get("event_id"))

        producer.flush(timeout=10)
        LOGGER.info("%s événements publiés dans %s", published, settings.raw_topic)

        for _ in range(settings.poll_seconds):
            if STOP:
                break
            time.sleep(1)

    producer.flush(timeout=10)
    producer.close(timeout=10)
    LOGGER.info("Producer arrêté.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

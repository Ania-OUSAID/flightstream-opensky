"""Création idempotente des topics Kafka du projet."""

from __future__ import annotations

import logging
import os
import socket
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s - %(message)s")
LOGGER = logging.getLogger("create-topics")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
PARTITIONS = int(os.getenv("KAFKA_TOPIC_PARTITIONS", "3"))
REPLICATION = int(os.getenv("KAFKA_TOPIC_REPLICATION_FACTOR", "1"))
RETENTION_MS = os.getenv("KAFKA_RETENTION_MS", "604800000")
TOPICS = [
    os.getenv("RAW_TOPIC", "raw_events"),
    os.getenv("SILVER_TOPIC", "silver_events"),
    os.getenv("GOLD_TOPIC", "gold_output"),
]


def wait_for_socket(host: str, port: int, timeout_seconds: int = 60) -> None:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=3):
                return
        except OSError:
            time.sleep(2)
    raise TimeoutError(f"Kafka non joignable sur {host}:{port}")


def main() -> None:
    host, port = BOOTSTRAP.split(",")[0].split(":")
    wait_for_socket(host, int(port))

    for attempt in range(10):
        try:
            admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="flightstream-topic-admin")
            break
        except NoBrokersAvailable:
            if attempt == 9:
                raise
            time.sleep(3)
    else:
        raise RuntimeError("Kafka non disponible")

    existing = set(admin.list_topics())
    topics_to_create = []
    for topic in TOPICS:
        if topic not in existing:
            topics_to_create.append(
                NewTopic(
                    name=topic,
                    num_partitions=PARTITIONS,
                    replication_factor=REPLICATION,
                    topic_configs={"retention.ms": RETENTION_MS},
                )
            )

    if not topics_to_create:
        LOGGER.info("Tous les topics existent déjà: %s", ", ".join(TOPICS))
        admin.close()
        return

    try:
        admin.create_topics(new_topics=topics_to_create, validate_only=False)
        LOGGER.info("Topics créés: %s", ", ".join(t.name for t in topics_to_create))
    except TopicAlreadyExistsError:
        LOGGER.info("Un ou plusieurs topics existaient déjà.")
    finally:
        admin.close()


if __name__ == "__main__":
    main()

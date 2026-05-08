"""DAG Airflow pour piloter le pipeline FlightStream OpenSky."""

from __future__ import annotations

import os
import socket
import subprocess
import time
from datetime import datetime, timedelta

import psycopg2
import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_DIR = "/opt/airflow/project"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "flightstream")
POSTGRES_USER = os.getenv("POSTGRES_USER", "flightstream")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "flightstream")
FLINK_REST_URL = os.getenv("FLINK_REST_URL", "http://jobmanager:8081")


def _wait_socket(host: str, port: int, name: str, timeout_seconds: int = 60) -> None:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=3):
                return
        except OSError:
            time.sleep(2)
    raise RuntimeError(f"{name} non disponible sur {host}:{port}")


def check_health() -> None:
    kafka_host, kafka_port = KAFKA_BOOTSTRAP.split(",")[0].split(":")
    _wait_socket(kafka_host, int(kafka_port), "Kafka")
    _wait_socket("jobmanager", 8081, "Flink JobManager")
    _wait_socket(POSTGRES_HOST, POSTGRES_PORT, "PostgreSQL")

    response = requests.get(f"{FLINK_REST_URL}/overview", timeout=10)
    response.raise_for_status()

    with psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            cursor.fetchone()


def monitor_flink_jobs() -> None:
    response = requests.get(f"{FLINK_REST_URL}/jobs/overview", timeout=10)
    response.raise_for_status()
    jobs = response.json().get("jobs", [])
    running = [job for job in jobs if job.get("state") == "RUNNING"]
    if not running:
        raise RuntimeError("Aucun job Flink RUNNING trouvé")
    print(f"Jobs Flink RUNNING: {[job.get('name') for job in running]}")


def stop_existing_local_producer() -> None:
    """Évite d'empiler plusieurs producers lors des relances du DAG."""
    subprocess.run("pkill -f opensky_producer.py || true", shell=True, check=False)


with DAG(
    dag_id="flightstream_opensky_pipeline",
    description="Pipeline streaming OpenSky",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["kafka", "flink", "opensky", "streaming"],
) as dag:
    check_health_task = PythonOperator(
        task_id="check_health",
        python_callable=check_health,
    )

    create_topics = BashOperator(
        task_id="create_topics",
        bash_command=f"python {PROJECT_DIR}/src/utils/create_topics.py",
    )

    stop_old_producer = PythonOperator(
        task_id="stop_existing_local_producer",
        python_callable=stop_existing_local_producer,
    )

    start_producer = BashOperator(
        task_id="start_producer",
        bash_command=r"""
        set -e
        mkdir -p /opt/airflow/logs/flightstream

        if pgrep -f "[o]pensky_producer.py" > /dev/null; then
            echo "Producer OpenSky déjà lancé"
            exit 0
        fi

        nohup setsid python /opt/airflow/project/src/producer/opensky_producer.py \
            > /opt/airflow/logs/flightstream/producer.log 2>&1 < /dev/null &

        echo $! > /opt/airflow/logs/flightstream/producer.pid
        sleep 3

        if pgrep -f "[o]pensky_producer.py" > /dev/null; then
            echo "Producer OpenSky lancé correctement"
            exit 0
        else
            echo "Erreur : le producer ne s'est pas lancé"
            tail -50 /opt/airflow/logs/flightstream/producer.log || true
            exit 1
        fi
        """,    
    )

    start_flink_transform = BashOperator(
        task_id="start_flink_transform",
        bash_command=r"""
        set -e
        echo "Vérification du job Flink Silver..."

        if /opt/flink/bin/flink list -m jobmanager:8081 | grep -q "flightstream-transform-silver"; then
          echo "Job Silver déjà en cours d'exécution"
          exit 0
        fi

        echo "Lancement du job Silver..."
        /opt/flink/bin/flink run -d -m jobmanager:8081 \
          -py /opt/airflow/project/src/flink_jobs/transform_silver.py

        echo "Job Silver soumis à Flink"
        exit 0
        """,
    )

    start_flink_aggregate = BashOperator(

        task_id="start_flink_aggregate",
        bash_command=r"""
        set -e
        echo "Vérification du job Flink Gold..."

        if /opt/flink/bin/flink list -m jobmanager:8081 | grep -q "flightstream-aggregate-gold"; then
          echo "Job Gold déjà en cours d'exécution"
          exit 0
        fi

        echo "Lancement du job Gold..."
        /opt/flink/bin/flink run -d -m jobmanager:8081 \
          -py /opt/airflow/project/src/flink_jobs/aggregate_gold.py

        echo "Job Gold soumis à Flink"
        exit 0
        """,
    )

    monitor_jobs = BashOperator(
    
        task_id="monitor_jobs",
        bash_command=r"""
        set -e
        echo "Vérification des jobs Flink RUNNING..."

        /opt/flink/bin/flink list -m jobmanager:8081

        /opt/flink/bin/flink list -m jobmanager:8081 | grep -q "flightstream-transform-silver"
        /opt/flink/bin/flink list -m jobmanager:8081 | grep -q "flightstream-aggregate-gold"

        echo "Les deux jobs Flink sont bien en cours d'exécution"
        exit 0
        """,
    )

    (
        check_health_task
        >> create_topics
        >> stop_old_producer
        >> start_producer
        >> start_flink_transform
        >> start_flink_aggregate
        >> monitor_jobs
    )

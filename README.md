# FlightStream OpenSky — Pipeline Streaming Temps Réel

Projet BAC+5 Data Engineering : pipeline streaming **sans météo** basé sur l'API publique **OpenSky Network**.

## Objectif

Ingestion en continu des positions de vols, transformation temps réel avec Apache Flink, agrégation Gold en fenêtres temporelles, orchestration avec Apache Airflow et stockage final en double sink :

- Kafka topic `gold_output`
- PostgreSQL table `gold.aggregates`

## Architecture

```text
OpenSky REST API
      |
      v
Kafka Producer Python
      |
      v
Kafka topic raw_events        [Bronze]
      |
      v
Flink SQL Transform
      |
      v
Kafka topic silver_events     [Silver]
      |
      v
Flink SQL Aggregate
      |-----------------------> Kafka topic gold_output
      |
      +-----------------------> PostgreSQL gold.aggregates
                                |
                                v
                           Streamlit Dashboard
```

## Technologies

- Apache Kafka : bus de messages
- Apache Flink / PyFlink SQL : moteur streaming
- Apache Airflow : orchestration et monitoring des jobs
- PostgreSQL : stockage historique Gold
- Streamlit : dashboard simple
- Docker Compose : environnement complet

## Topics Kafka

| Topic | Couche | Contenu | Partitions |
|---|---|---|---:|
| `raw_events` | Bronze | événements bruts OpenSky | 3 |
| `silver_events` | Silver | événements nettoyés et normalisés | 3 |
| `gold_output` | Gold | agrégats temps réel | 3 |

## Prérequis

- Docker
- Docker Compose v2
- 6 à 8 Go de RAM disponibles conseillés

## Lancement rapide

```bash
cp .env.example .env

docker compose up -d --build
```

Les services principaux :

- Airflow : <http://localhost:8080>
- Flink UI : <http://localhost:8081>
- Dashboard : <http://localhost:8501>
- PostgreSQL : `localhost:5432`
- Kafka externe : `localhost:29092`

## Démarrage via Airflow

1. Ouvrir <http://localhost:8080>
2. Activer le DAG `flightstream_opensky_pipeline`
3. Lancer le DAG manuellement

Le DAG réalise :

1. `check_health` : vérifie Kafka, Flink et PostgreSQL
2. `create_topics` : crée les topics Kafka si besoin
3. `start_producer` : lance le producer OpenSky en arrière-plan
4. `start_flink_transform` : soumet le job Silver
5. `start_flink_aggregate` : soumet le job Gold
6. `monitor_jobs` : vérifie les jobs RUNNING via l'API REST Flink

## Démarrage manuel sans Airflow

Créer les topics :

```bash
docker compose exec airflow python /opt/airflow/project/src/utils/create_topics.py
```

Lancer le producer :

```bash
docker compose exec airflow python /opt/airflow/project/src/producer/opensky_producer.py
```

Dans deux autres terminaux, lancer les jobs Flink :

```bash
docker compose exec airflow /opt/flink/bin/flink run -d -m jobmanager:8081 -py /opt/airflow/project/src/flink_jobs/transform_silver.py

docker compose exec airflow /opt/flink/bin/flink run -d -m jobmanager:8081 -py /opt/airflow/project/src/flink_jobs/aggregate_gold.py
```

## Démo attendue

Vérifier que les messages arrivent dans Kafka :

```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic raw_events --from-beginning --max-messages 5

docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic gold_output --from-beginning --max-messages 5
```

Vérifier PostgreSQL :

```bash
docker compose exec postgres psql -U flightstream -d flightstream -c "select * from gold.aggregates order by created_at desc limit 10;"
```

Ouvrir le dashboard :

```text
http://localhost:8501
```

## Source OpenSky

Le producer consomme :

```text
https://opensky-network.org/api/states/all
```

Sans identifiants, l'API peut être limitée. Si tu as un compte OpenSky, ajoute dans `.env` :

```env
OPENSKY_USERNAME=ton_user
OPENSKY_PASSWORD=ton_password
```

Sinon le producer utilise un fallback synthétique configurable si l'API est indisponible ou rate-limitée.

## Structure du projet

```text
.
├── airflow/dags/flightstream_dag.py
├── dashboard/app.py
├── docker/airflow/Dockerfile
├── docker/flink/Dockerfile
├── sql/init.sql
├── src/flink_jobs/transform_silver.py
├── src/flink_jobs/aggregate_gold.py
├── src/producer/opensky_producer.py
├── src/utils/create_topics.py
├── docker-compose.yml
├── .env.example
└── README.md
```

## Points importants pour la soutenance

- L'horodatage métier vient de l'événement OpenSky (`time_position` ou `last_contact`) et non de l'heure d'ingestion.
- Le job Silver déclare une stratégie de watermark avec 10 secondes de tolérance.
- Deux types de fenêtres sont implémentés : Tumbling Window et Sliding Window.
- Le Gold est écrit en double sink Kafka + PostgreSQL.
- Les secrets sont placés dans `.env` et ne doivent pas être commités.

## Arrêt

```bash
docker compose down -v
```

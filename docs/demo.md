# Procédure de démonstration

1. Démarrer la stack :

```bash
cp .env.example .env
docker compose up -d --build
```

2. Ouvrir Airflow : <http://localhost:8080>

3. Lancer le DAG `flightstream_opensky_pipeline`.

4. Ouvrir Flink UI : <http://localhost:8081>

Vérifier que les jobs sont en `RUNNING` :

- `flightstream-transform-silver`
- `flightstream-aggregate-gold`

5. Vérifier Kafka :

```bash
./scripts/consume_raw.sh
./scripts/consume_gold.sh
```

6. Vérifier PostgreSQL :

```bash
./scripts/check_postgres.sh
```

7. Ouvrir le dashboard : <http://localhost:8501>

## Explication orale rapide

- `raw_events` stocke les événements bruts issus d'OpenSky.
- Le job Silver filtre les positions invalides, normalise les champs et applique les watermarks.
- Le job Gold calcule deux fenêtres : tumbling 1 minute et sliding 5 minutes.
- Les résultats Gold sont envoyés à Kafka pour consommation aval et à PostgreSQL pour dashboard/historique.

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f --tail=200

topics:
	docker compose exec airflow python /opt/airflow/project/src/utils/create_topics.py

producer:
	docker compose exec airflow python /opt/airflow/project/src/producer/opensky_producer.py

flink-transform:
	docker compose exec airflow /opt/flink/bin/flink run -d -m jobmanager:8081 -py /opt/airflow/project/src/flink_jobs/transform_silver.py

flink-aggregate:
	docker compose exec airflow /opt/flink/bin/flink run -d -m jobmanager:8081 -py /opt/airflow/project/src/flink_jobs/aggregate_gold.py

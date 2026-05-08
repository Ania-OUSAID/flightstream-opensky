FROM apache/airflow:2.9.3-python3.10

USER root

RUN apt-get update \
  && apt-get install -y --no-install-recommends curl wget netcat-openbsd openjdk-17-jre-headless procps \
  && rm -rf /var/lib/apt/lists/*

ENV FLINK_VERSION=1.18.1
ENV FLINK_HOME=/opt/flink
ENV PATH=$FLINK_HOME/bin:$PATH

RUN wget -qO /tmp/flink.tgz https://archive.apache.org/dist/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_2.12.tgz \
  && tar -xzf /tmp/flink.tgz -C /opt \
  && mv /opt/flink-${FLINK_VERSION} /opt/flink \
  && rm /tmp/flink.tgz \
  && curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
  https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar \
  && curl -fsSL -o /opt/flink/lib/flink-connector-jdbc-3.1.2-1.18.jar \
  https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar \
  && curl -fsSL -o /opt/flink/lib/postgresql-42.7.3.jar \
  https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar \
  && chown -R airflow:0 /opt/flink

USER airflow

RUN pip install --no-cache-dir \
  apache-flink==1.18.1 \
  kafka-python==2.0.2 \
  requests==2.32.3 \
  psycopg2-binary==2.9.9

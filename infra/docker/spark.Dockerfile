# Spark image: app code + python deps + connector jars (no runtime downloads)
FROM apache/spark:3.5.1-python3
USER root
RUN pip install --no-cache-dir pyyaml clickhouse-connect boto3

# Bake connector JARs into /opt/spark/jars so jobs start offline & reliably
ARG MAVEN_BASE=https://repo1.maven.org/maven2
RUN set -eu; \
    cd /opt/spark/jars; \
    for url in \
      "${MAVEN_BASE}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar" \
      "${MAVEN_BASE}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar" \
      "${MAVEN_BASE}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar" \
      "${MAVEN_BASE}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
      "${MAVEN_BASE}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar" \
      "${MAVEN_BASE}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
      "${MAVEN_BASE}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
      "${MAVEN_BASE}/com/clickhouse/clickhouse-jdbc/0.6.0-patch5/clickhouse-jdbc-0.6.0-patch5-all.jar"; \
    do \
      curl -fSL -O "$url"; \
    done

# apache/spark:3.5.1-python3 ships Python 3.8; pin clickhouse-connect<0.8 for Py3.8 compatibility
RUN pip install --no-cache-dir "clickhouse-connect==0.7.19" && \
    python3 -c "import clickhouse_connect, boto3, yaml; print('spark-python-deps-ok')"

COPY config /opt/app/config
COPY common /opt/app/common
COPY streaming /opt/app/streaming
COPY batch /opt/app/batch
COPY storage /opt/app/storage
COPY chaos /opt/app/chaos
COPY tests /opt/app/tests
ENV PYTHONPATH=/opt/app
USER spark

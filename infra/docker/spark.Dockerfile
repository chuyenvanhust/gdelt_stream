# Spark image: app code + python deps + connector jars (no runtime downloads)
FROM apache/spark:3.5.1-python3          # TODO(impl): verify tag
USER root
RUN pip install --no-cache-dir pyyaml clickhouse-connect boto3
# TODO(impl): download jars into /opt/spark/jars: spark-sql-kafka-0-10, kafka-clients, commons-pool2, spark-token-provider-kafka,
#             iceberg-spark-runtime-3.5_2.12, hadoop-aws + aws-java-sdk-bundle, clickhouse-jdbc (all classifier)
COPY common /opt/app/common
COPY streaming /opt/app/streaming
COPY batch /opt/app/batch
COPY storage /opt/app/storage
COPY chaos /opt/app/chaos
ENV PYTHONPATH=/opt/app
USER spark

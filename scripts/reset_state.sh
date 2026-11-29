#!/usr/bin/env bash
# Clean slate between experiment runs: stop jobs, wipe checkpoints/tables, recreate Kafka topic + CH tables.
set -euo pipefail
kubectl -n gdelt delete sparkapplication --all --ignore-not-found
# TODO(impl): mc rm --recursive --force minio/gdelt/checkpoints minio/gdelt/warehouse
# TODO(impl): kubectl -n gdelt delete kafkatopic gdelt.events.raw && kubectl apply -f infra/k8s/kafka/topics.yaml
# TODO(impl): clickhouse-client -q "TRUNCATE TABLE gdelt.gold_event_windows" (keep ops_* tables!)
python -m storage.init_iceberg   # TODO(impl): run inside cluster (spark image) not locally

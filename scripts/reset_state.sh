#!/usr/bin/env bash
# Clean slate between experiment runs: stop jobs, wipe checkpoints/tables, recreate Kafka topic + CH data tables.
# Preserves immutable raw/ files, warehouse/baseline/ Iceberg tables in MinIO, and ops_*/baseline_slot in ClickHouse.
set -euo pipefail
export MSYS_NO_PATHCONV=1
NS=${NS:-gdelt}
PYTHON=${PYTHON:-$(command -v python3 || command -v python)}
# Only source .env when caller has not already exported host-side overrides (e.g. 127.0.0.1 port-forwards)
if [[ -f .env && -z "${CLICKHOUSE_HOST:-}" && -z "${S3_ENDPOINT:-}" ]]; then
  set -a; source <(tr -d '\r' < .env); set +a
fi

kubectl -n "$NS" delete sparkapplication --all --ignore-not-found
kubectl -n "$NS" wait --for=delete pod -l spark-role=driver --timeout=120s 2>/dev/null || true

# Wipe MinIO checkpoints & mutable Iceberg layers (NEVER touches raw/ or warehouse/baseline/)
"$PYTHON" -m storage.reset_storage --prefixes checkpoints/ warehouse/bronze/ warehouse/silver/ warehouse/gold/

# Recreate Kafka topic cleanly via Strimzi TopicOperator and wait until Ready
kubectl -n "$NS" delete kafkatopic gdelt.events.raw --ignore-not-found
sleep 5
kubectl apply -f infra/k8s/kafka/topics.yaml
kubectl -n "$NS" wait kafkatopic/gdelt.events.raw --for=condition=Ready --timeout=60s 2>/dev/null || sleep 10

# Truncate ClickHouse serving tables (keep ops_* and baseline_slot)
"$PYTHON" -c "
from common.clickhouse import client
ch = client()
for tbl in ('gold_event_windows', 'bursts'):
    ch.command(f'TRUNCATE TABLE IF EXISTS gdelt.{tbl}')
print('Truncated ClickHouse serving tables')
"

# Re-create Iceberg tables (use K8s job if INIT_IN_CLUSTER=1, otherwise local python)
if [[ "${INIT_IN_CLUSTER:-0}" == "1" ]]; then
  kubectl -n "$NS" run gdelt-init-iceberg --rm -i --restart=Never \
    --image="${SPARK_IMAGE:-gdelt/spark:dev}" \
    --overrides='{"spec":{"serviceAccountName":"spark","containers":[{"name":"gdelt-init-iceberg","image":"'"${SPARK_IMAGE:-gdelt/spark:dev}"'","command":["/opt/spark/bin/spark-submit","/opt/app/storage/init_iceberg.py"],"env":[{"name":"PYTHONPATH","value":"/opt/app"}],"envFrom":[{"secretRef":{"name":"gdelt-secrets"}}]}]}}'
else
  "$PYTHON" -m storage.init_iceberg
fi

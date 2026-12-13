#!/usr/bin/env bash
# One-time cluster bootstrap (Docker Desktop K8s / kind / minikube / k3s / cloud). Order matters.
set -euo pipefail

ENV_CLEAN=""
cleanup() { [[ -n "$ENV_CLEAN" && -f "$ENV_CLEAN" ]] && rm -f "$ENV_CLEAN"; }
trap cleanup EXIT

if [[ -f .env ]]; then
  ENV_CLEAN=$(mktemp)
  tr -d '\r' < .env > "$ENV_CLEAN"
  set -a; source "$ENV_CLEAN"; set +a
fi

CH_USER="${CLICKHOUSE_USER:-default}"
CH_PASS="${CLICKHOUSE_PASSWORD:-gdelt_ch_pass}"

kubectl apply -f infra/k8s/00-namespace.yaml
kubectl -n gdelt create secret generic gdelt-secrets --from-env-file="${ENV_CLEAN:-.env}" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n gdelt create secret generic gdelt-minio-secret \
  --from-literal=rootUser="${S3_ACCESS_KEY:-minioadmin}" \
  --from-literal=rootPassword="${S3_SECRET_KEY:-minioadmin123}" \
  --dry-run=client -o yaml | kubectl apply -f -

helm repo add strimzi https://strimzi.io/charts/
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update

# Strimzi 1.3.1 natively supports Kubernetes 1.32-1.37 (uses kafka.strimzi.io/v1 CRDs)
helm upgrade --install strimzi strimzi/strimzi-kafka-operator -n gdelt --version 1.3.1
kubectl wait --for=condition=Established \
  crd/kafkas.kafka.strimzi.io \
  crd/kafkanodepools.kafka.strimzi.io \
  crd/kafkatopics.kafka.strimzi.io \
  --timeout=120s
kubectl apply -f infra/k8s/kafka/

# MinIO standalone (public Chainguard image; avoids quay.io 401 & post-install hook timeouts)
kubectl apply -f infra/k8s/minio/standalone.yaml

# Kubeflow Spark Operator (latest 2.x compatible with K8s 1.35/1.36)
# --wait ensures the webhook pod is Ready on :9443 before applying ScheduledSparkApplication
helm upgrade --install spark-operator spark-operator/spark-operator -n gdelt -f infra/k8s/spark/operator-values.yaml --wait --timeout 5m
kubectl apply -f infra/k8s/spark/rbac.yaml
kubectl apply -f infra/k8s/spark/maintenance-cronjob.yaml

# ClickHouse standalone (official clickhouse/clickhouse-server; avoids Bitnami legacy registry issues)
kubectl apply -f infra/k8s/clickhouse/standalone.yaml

helm upgrade --install monitoring prometheus-community/kube-prometheus-stack -n monitoring --create-namespace \
  -f infra/k8s/monitoring/values.yaml \
  --set "grafana.additionalDataSources[0].jsonData.username=$CH_USER" \
  --set "grafana.additionalDataSources[0].secureJsonData.password=$CH_PASS"

kubectl apply -f infra/k8s/serving/api.yaml
echo "next: make init-clickhouse ; make init-iceberg ; make deploy-streaming"

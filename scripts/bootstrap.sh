#!/usr/bin/env bash
# One-time cluster bootstrap (kind/minikube/k3s/cloud). Order matters.
set -euo pipefail
if [[ -f .env ]]; then
  set -a; source .env; set +a
fi

kubectl apply -f infra/k8s/00-namespace.yaml
kubectl -n gdelt create secret generic gdelt-secrets --from-env-file=.env --dry-run=client -o yaml | kubectl apply -f -
kubectl -n gdelt create secret generic gdelt-minio-secret \
  --from-literal=rootUser="${S3_ACCESS_KEY:-minioadmin}" \
  --from-literal=rootPassword="${S3_SECRET_KEY:-minioadmin123}" \
  --dry-run=client -o yaml | kubectl apply -f -

helm repo add strimzi https://strimzi.io/charts/ ; helm repo add minio https://charts.min.io/
helm repo add spark-operator https://kubeflow.github.io/spark-operator ; helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts ; helm repo update

helm upgrade --install strimzi strimzi/strimzi-kafka-operator -n gdelt --version 0.42.0
kubectl apply -f infra/k8s/kafka/
helm upgrade --install minio minio/minio -n gdelt --version 5.2.0 -f infra/k8s/minio/values.yaml
helm upgrade --install spark-operator spark-operator/spark-operator -n gdelt --version 2.0.2 -f infra/k8s/spark/operator-values.yaml
kubectl apply -f infra/k8s/spark/rbac.yaml
helm upgrade --install clickhouse bitnami/clickhouse -n gdelt --version 6.2.15 -f infra/k8s/clickhouse/values.yaml
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack -n monitoring --create-namespace --version 61.3.2 -f infra/k8s/monitoring/values.yaml
kubectl apply -f infra/k8s/serving/api.yaml
echo "next: make init-clickhouse ; make init-iceberg ; make deploy-streaming"

#!/usr/bin/env bash
# One-time cluster bootstrap (kind/minikube/k3s/cloud). Order matters.
set -euo pipefail
kubectl apply -f infra/k8s/00-namespace.yaml
kubectl -n gdelt create secret generic gdelt-secrets --from-env-file=.env --dry-run=client -o yaml | kubectl apply -f -

helm repo add strimzi https://strimzi.io/charts/ ; helm repo add minio https://charts.min.io/
helm repo add spark-operator https://kubeflow.github.io/spark-operator ; helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts ; helm repo update

helm upgrade --install strimzi strimzi/strimzi-kafka-operator -n gdelt                       # TODO(impl): pin chart versions
kubectl apply -f infra/k8s/kafka/
helm upgrade --install minio minio/minio -n gdelt -f infra/k8s/minio/values.yaml
helm upgrade --install spark-operator spark-operator/spark-operator -n gdelt -f infra/k8s/spark/operator-values.yaml
kubectl apply -f infra/k8s/spark/rbac.yaml
helm upgrade --install clickhouse bitnami/clickhouse -n gdelt -f infra/k8s/clickhouse/values.yaml
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack -n monitoring --create-namespace -f infra/k8s/monitoring/values.yaml
echo "next: make init-clickhouse ; make init-iceberg ; make deploy-streaming"

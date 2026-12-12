#!/usr/bin/env bash
set -euo pipefail
NS=${NS:-gdelt}; ID=${1:-0}; PYTHON=${PYTHON:-python3}
POD=$(kubectl -n "$NS" get pod "gdelt-kafka-broker-$ID" -o name 2>/dev/null || true)
if [[ -z "$POD" ]]; then
  echo "Kafka broker pod gdelt-kafka-broker-$ID not found in namespace=$NS" >&2
  exit 1
fi
"$PYTHON" -m chaos.log_event kill_kafka "broker-$ID"
kubectl -n "$NS" delete "$POD" --grace-period=0 --force   # TODO(decision): pod name depends on Strimzi nodepool

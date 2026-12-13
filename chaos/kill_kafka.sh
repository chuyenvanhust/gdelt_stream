#!/usr/bin/env bash
set -euo pipefail
NS=${NS:-gdelt}; ID=${1:-0}; PYTHON=${PYTHON:-$(command -v python3 || command -v python)}
# Discover Strimzi Kafka broker pod by name first, then fall back to Strimzi label selector.
POD=$(kubectl -n "$NS" get pod "gdelt-kafka-broker-$ID" -o name 2>/dev/null || true)
if [[ -z "$POD" ]]; then
  POD=$(kubectl -n "$NS" get pods -l strimzi.io/cluster=gdelt-kafka,strimzi.io/kind=Kafka \
    -o jsonpath="{.items[$ID].metadata.name}" 2>/dev/null || true)
  [[ -n "$POD" ]] && POD="pod/$POD"
fi
if [[ -z "$POD" ]]; then
  echo "Kafka broker pod (index=$ID) not found in namespace=$NS" >&2
  exit 1
fi
"$PYTHON" -m chaos.log_event kill_kafka "${POD#pod/}"
kubectl -n "$NS" delete "$POD" --grace-period=0 --force

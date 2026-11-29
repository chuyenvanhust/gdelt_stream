#!/usr/bin/env bash
set -euo pipefail
NS=${NS:-gdelt}; ID=${1:-0}
python -m chaos.log_event kill_kafka "broker-$ID"
kubectl -n "$NS" delete pod "gdelt-kafka-broker-$ID" --grace-period=0 --force   # TODO(decision): pod name depends on Strimzi nodepool

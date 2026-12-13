#!/usr/bin/env bash
set -euo pipefail
NS=${NS:-gdelt}; PYTHON=${PYTHON:-$(command -v python3 || command -v python)}
POD=$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=clickhouse -o jsonpath='{.items[0].metadata.name}')
if [[ -z "$POD" ]]; then
  echo "No ClickHouse pod found in namespace=$NS" >&2
  exit 1
fi
"$PYTHON" -m chaos.log_event kill_clickhouse "pod/$POD"
kubectl -n "$NS" delete pod "$POD" --grace-period=0 --force

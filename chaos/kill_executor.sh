#!/usr/bin/env bash
# usage: chaos/kill_executor.sh <job: silver|gold_15m|...>   -> force-delete one executor pod, log timestamp
set -euo pipefail
JOB=${1:?job}; NS=${NS:-gdelt}; PYTHON=${PYTHON:-$(command -v python3 || command -v python)}
POD=$(kubectl -n "$NS" get pods -l "spark-role=executor,sparkoperator.k8s.io/app-name=gdelt-${JOB//_/-}" -o name | shuf -n1)
if [[ -z "$POD" ]]; then
  echo "No executor pod found for job=$JOB in namespace=$NS" >&2
  exit 1
fi
"$PYTHON" -m chaos.log_event kill_executor "$JOB:$POD"
kubectl -n "$NS" delete "$POD" --grace-period=0 --force

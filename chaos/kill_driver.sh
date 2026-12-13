#!/usr/bin/env bash
# Driver kill => SparkApplication restartPolicy restarts it => restore from checkpoint (offsets + state)
set -euo pipefail
JOB=${1:?job}; NS=${NS:-gdelt}; PYTHON=${PYTHON:-$(command -v python3 || command -v python)}
POD=$(kubectl -n "$NS" get pods -l "spark-role=driver,sparkoperator.k8s.io/app-name=gdelt-${JOB//_/-}" -o jsonpath='{.items[0].metadata.name}')
if [[ -z "$POD" ]]; then
  echo "No driver pod found for job=$JOB in namespace=$NS" >&2
  exit 1
fi
"$PYTHON" -m chaos.log_event kill_driver "$JOB:pod/$POD"
kubectl -n "$NS" delete pod "$POD" --grace-period=0 --force

#!/usr/bin/env bash
# Driver kill => SparkApplication restartPolicy restarts it => restore from checkpoint (offsets + state)
set -euo pipefail
JOB=${1:?job}; NS=${NS:-gdelt}
POD=$(kubectl -n "$NS" get pods -l "spark-role=driver,sparkoperator.k8s.io/app-name=gdelt-${JOB//_/-}" -o name | head -1)
python -m chaos.log_event kill_driver "$JOB:$POD"
kubectl -n "$NS" delete "$POD" --grace-period=0 --force

#!/usr/bin/env bash
set -euo pipefail
NS=${NS:-gdelt}
python -m chaos.log_event kill_clickhouse "0"
kubectl -n "$NS" delete pod -l app.kubernetes.io/name=clickhouse --grace-period=0 --force

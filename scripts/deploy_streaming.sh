#!/usr/bin/env bash
# Deploy all streaming jobs from PROFILE_FILE (default: config/resource_profiles/$PROFILE.yaml)
set -euo pipefail
PF=${PROFILE_FILE:-config/resource_profiles/${PROFILE:-small}.yaml}
JOBS=${JOBS:-"bronze silver gold_15m gold_1h gold_24h"}
for j in $JOBS; do
  kubectl -n gdelt delete sparkapplication "gdelt-${j//_/-}" --ignore-not-found
  python scripts/render_spark_app.py "$j" "$PF" | kubectl apply -f -
done
# TODO(impl): wait until each driver is Running and first micro-batch committed (poll ops_stream_progress)

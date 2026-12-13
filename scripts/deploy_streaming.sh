#!/usr/bin/env bash
# Deploy all streaming jobs from PROFILE_FILE (default: config/resource_profiles/$PROFILE.yaml)
set -euo pipefail
NS=${NS:-gdelt}
PYTHON=${PYTHON:-$(command -v python3 || command -v python)}
PF=${PROFILE_FILE:-config/resource_profiles/${PROFILE:-small}.yaml}
JOBS=${JOBS:-"bronze silver gold_15m gold_1h gold_24h"}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}

for j in $JOBS; do
  kubectl -n "$NS" delete sparkapplication "gdelt-${j//_/-}" --ignore-not-found
  "$PYTHON" scripts/render_spark_app.py "$j" "$PF" | kubectl apply -f -
done

echo "Waiting for SparkApplication drivers to reach Running state (timeout=${WAIT_TIMEOUT}s)..."
deadline=$((SECONDS + WAIT_TIMEOUT))
for j in $JOBS; do
  app="gdelt-${j//_/-}"
  while true; do
    state=$(kubectl -n "$NS" get sparkapplication "$app" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
    if [[ "$state" == "RUNNING" ]]; then
      echo "  [ready] $app"
      break
    fi
    if [[ "$state" == "FAILED" || "$state" == "SUBMISSION_FAILED" ]]; then
      echo "  [error] $app entered state $state" >&2
      exit 1
    fi
    if (( SECONDS >= deadline )); then
      echo "  [timeout] $app state=${state:-PENDING}" >&2
      exit 1
    fi
    sleep 5
  done
done
echo "Waiting for Spark executors to become Ready..."
kubectl -n "$NS" wait --for=condition=Ready pod -l spark-role=executor --timeout=90s 2>/dev/null || sleep 10

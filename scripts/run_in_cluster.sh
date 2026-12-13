#!/usr/bin/env bash
# Run one-off Spark or Python pipeline tasks inside Kubernetes (namespace: gdelt)
# with clean live logs (no stdin hang in Windows Git Bash / Mintty).
# Usage:
#   bash scripts/run_in_cluster.sh init-iceberg
#   bash scripts/run_in_cluster.sh download 2025-01-01 2025-01-03
#   bash scripts/run_in_cluster.sh backfill 2025-01-01 2025-01-03
#   bash scripts/run_in_cluster.sh baseline
#   bash scripts/run_in_cluster.sh replay [speedup] [start] [end]
#   bash scripts/run_in_cluster.sh burst [country] [event_code] [n]
#   bash scripts/run_in_cluster.sh probe [interval] [duration]
#   bash scripts/run_in_cluster.sh verify-consistency
#   bash scripts/run_in_cluster.sh verify-batch [15m|1h|24h]
set -euo pipefail
export MSYS_NO_PATHCONV=1

NS=${NS:-gdelt}
SPARK_IMAGE=${SPARK_IMAGE:-gdelt/spark:dev}
PYTHON_IMAGE=${PYTHON_IMAGE:-gdelt/python:dev}
TASK=${1:-}
shift || true

run_pod() {
  local name="$1" image="$2" sa="$3" cpu="$4" mem="$5" pypath="$6" cmd_json="$7"
  kubectl -n "$NS" delete pod "$name" --ignore-not-found --wait=true >/dev/null 2>&1 || true

  local sa_field=""
  if [[ -n "$sa" ]]; then
    sa_field="\"serviceAccountName\":\"${sa}\","
  fi

  local overrides="{\"spec\":{${sa_field}\"restartPolicy\":\"Never\",\"containers\":[{\"name\":\"${name}\",\"image\":\"${image}\",\"imagePullPolicy\":\"IfNotPresent\",\"command\":${cmd_json},\"env\":[{\"name\":\"PYTHONPATH\",\"value\":\"${pypath}\"}],\"envFrom\":[{\"secretRef\":{\"name\":\"gdelt-secrets\"}}],\"resources\":{\"requests\":{\"cpu\":\"${cpu}\",\"memory\":\"${mem}\"}}}]}}"

  echo "[cluster] Starting pod/${name} (${image})..."
  kubectl -n "$NS" run "$name" --restart=Never --image="$image" --overrides="$overrides"

  # Wait until container starts (or terminates quickly)
  for _ in $(seq 1 90); do
    local phase
    phase=$(kubectl -n "$NS" get pod "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    if [[ "$phase" == "Running" || "$phase" == "Succeeded" || "$phase" == "Failed" ]]; then
      break
    fi
    sleep 2
  done

  kubectl -n "$NS" logs -f "$name" || true

  # Wait briefly for final status
  local phase=""
  for _ in $(seq 1 30); do
    phase=$(kubectl -n "$NS" get pod "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    if [[ "$phase" == "Succeeded" || "$phase" == "Failed" ]]; then
      break
    fi
    sleep 1
  done

  kubectl -n "$NS" delete pod "$name" --ignore-not-found >/dev/null 2>&1 || true
  if [[ "$phase" != "Succeeded" ]]; then
    echo "[cluster] ERROR: pod/${name} finished with phase=${phase:-Unknown}" >&2
    exit 1
  fi
  echo "[cluster] OK: ${name} succeeded."
}

case "$TASK" in
  init-iceberg)
    run_pod "gdelt-init-iceberg" "$SPARK_IMAGE" "spark" "250m" "768Mi" "/opt/app" \
      '["/opt/spark/bin/spark-submit","--driver-memory","512m","/opt/app/storage/init_iceberg.py"]'
    ;;
  download)
    START=${1:-2025-01-01}; END=${2:-2025-01-03}
    run_pod "gdelt-download" "$PYTHON_IMAGE" "" "250m" "512Mi" "/app" \
      "[\"python\",\"-u\",\"-m\",\"ingestion.gdelt_downloader\",\"--start\",\"${START}\",\"--end\",\"${END}\"]"
    ;;
  backfill)
    START=${1:-2025-01-01}; END=${2:-2025-01-03}
    run_pod "gdelt-backfill" "$SPARK_IMAGE" "spark" "500m" "1536Mi" "/opt/app" \
      "[\"/opt/spark/bin/spark-submit\",\"--driver-memory\",\"1g\",\"/opt/app/batch/backfill_job.py\",\"--start\",\"${START}\",\"--end\",\"${END}\"]"
    ;;
  baseline)
    run_pod "gdelt-baseline" "$SPARK_IMAGE" "spark" "500m" "1536Mi" "/opt/app" \
      '["/opt/spark/bin/spark-submit","--driver-memory","1g","/opt/app/batch/baseline_job.py"]'
    ;;
  replay)
    SPEEDUP=${1:-900}; START=${2:-2025-01-01T00:00:00Z}; END=${3:-2025-01-03T00:00:00Z}
    run_pod "gdelt-replay" "$PYTHON_IMAGE" "" "250m" "512Mi" "/app" \
      "[\"python\",\"-u\",\"-m\",\"ingestion.replay_producer\",\"--speedup\",\"${SPEEDUP}\",\"--max-rate\",\"0\",\"--start\",\"${START}\",\"--end\",\"${END}\"]"
    ;;
  burst)
    COUNTRY=${1:-UP}; CODE=${2:-190}; N=${3:-800}
    run_pod "gdelt-burst" "$PYTHON_IMAGE" "" "150m" "256Mi" "/app" \
      "[\"python\",\"-u\",\"-m\",\"ingestion.inject_burst\",\"--country\",\"${COUNTRY}\",\"--event-code\",\"${CODE}\",\"--n\",\"${N}\",\"--follow-replay\"]"
    ;;
  probe)
    INTERVAL=${1:-30}; DURATION=${2:-300}
    run_pod "gdelt-probe" "$PYTHON_IMAGE" "" "150m" "256Mi" "/app" \
      "[\"python\",\"-u\",\"-m\",\"observability.latency_probe\",\"--interval\",\"${INTERVAL}\",\"--duration\",\"${DURATION}\"]"
    ;;
  verify-consistency)
    run_pod "gdelt-verify-consistency" "$SPARK_IMAGE" "spark" "500m" "1536Mi" "/opt/app" \
      '["/opt/spark/bin/spark-submit","--driver-memory","1g","/opt/app/chaos/verify_consistency.py"]'
    ;;
  verify-batch)
    WIN=${1:-15m}
    run_pod "gdelt-verify-batch-${WIN}" "$SPARK_IMAGE" "spark" "500m" "1536Mi" "/opt/app" \
      "[\"/opt/spark/bin/spark-submit\",\"--driver-memory\",\"1g\",\"/opt/app/tests/correctness/verify_stream_vs_batch.py\",\"--window\",\"${WIN}\"]"
    ;;
  *)
    echo "Usage: bash scripts/run_in_cluster.sh {init-iceberg|download|backfill|baseline|replay|burst|probe|verify-consistency|verify-batch} [args...]" >&2
    exit 2
    ;;
esac

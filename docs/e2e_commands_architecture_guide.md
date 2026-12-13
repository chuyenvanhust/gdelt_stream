# Tài liệu Tập lệnh Toàn trình End-to-End & Bản đồ Tác động Kiến trúc — Mã nguồn

> Tài liệu hệ thống hóa **toàn bộ câu lệnh chuẩn (Windows PowerShell)** để dựng cụm, nạp dữ liệu, chạy Live Demo và thực hiện trọn bộ thí nghiệm (`Exp 1` → `Exp 4`). Với mỗi lệnh, tài liệu giải thích rõ: **(1) Lệnh làm gì**, **(2) Tác động vào tầng nào của kiến trúc Pipeline**, và **(3) Đi qua file/hàm nào trong mã nguồn**.

---

## Sơ đồ ánh xạ 8 Giai đoạn lệnh ↔ Kiến trúc Pipeline

```mermaid
flowchart TB
  S1[Giai đoạn 1: Build Images & .env] --> S2[Giai đoạn 2: Bootstrap K8s + ClickHouse Schema + Port-Forward]
  S2 --> S3[Giai đoạn 3: Download GDELT + Measure + Init Iceberg + Backfill + Baseline]
  S3 --> S4[Giai đoạn 4: Deploy Spark Streaming + Replay + Burst + Web Console Live]
  S4 --> S5[Giai đoạn 5: Kiểm chứng Correctness & Unit Tests]
  S5 --> S6[Giai đoạn 6: Chạy Exp 1, Exp 2, Exp 3 & Vẽ biểu đồ]
  S6 --> S7[Giai đoạn 7: Chạy Exp 4 Chaos Fault Tolerance]
  S7 --> S8[Giai đoạn 8: Reset State an toàn & Xuất bảng báo cáo]
```

---

## GIAI ĐOẠN 1: Chuẩn bị môi trường, `.env` & Build 2 Docker Images

### Lệnh 1.1 — Chuyển đúng ngữ cảnh Kubernetes & kích hoạt môi trường Python
```powershell
kubectl config use-context docker-desktop
kubectl get nodes
.\.venv\Scripts\Activate.ps1
```
- **Làm gì:** Trỏ `kubectl` về cụm Docker Desktop Kubernetes (`Kubeadm v1.36.1`), xác nhận node `docker-desktop` ở trạng thái `Ready` và kích hoạt virtualenv Python chứa đầy đủ thư viện (`requirements.txt`).
- **Tác động kiến trúc:** Tầng điều phối **Kubernetes Control Plane** (đảm bảo mọi lệnh Helm/kubectl đi đúng cụm, tránh lỗi kết nối `localhost:8080` hay context `kind` cũ).
- **Tác động mã nguồn:** Không sửa code; nạp các phụ thuộc trong [requirements.txt](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/requirements.txt).

### Lệnh 1.2 — Build 2 Docker Images cho cụm Kubernetes
```powershell
docker build -f infra/docker/spark.Dockerfile -t gdelt/spark:dev .
docker build -f infra/docker/python.Dockerfile -t gdelt/python:dev .
```
- **Làm gì:** Đóng gói 2 image nội bộ dùng chung cho toàn bộ pod trong cụm K8s:
  - `gdelt/spark:dev`: dựa trên Apache Spark 3.5.1 (Java 11/17), tải và tích hợp sẵn các JAR (`spark-sql-kafka-0-10`, `iceberg-spark-runtime-3.5`, `hadoop-aws`, `clickhouse-jdbc`) và copy mã nguồn `common/`, `storage/`, `streaming/`, `batch/`, `chaos/`, `tests/`, `config/`.
  - `gdelt/python:dev`: Python 3.11 + `confluent-kafka`, `boto3`, `clickhouse-connect`, `fastapi` để chạy các pod Ingestion, Replay, Burst, Latency Probe và Serving API.
- **Tác động kiến trúc:** Cung cấp runtime cho toàn bộ tầng **Ingestion**, **Spark Structured Streaming**, **Batch** và **FastAPI Serving** bên trong Kubernetes (giải quyết triệt để lỗi Java 23+ `getSubject` trên máy Windows host).
- **Tác động mã nguồn:** [infra/docker/spark.Dockerfile](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/infra/docker/spark.Dockerfile), [infra/docker/python.Dockerfile](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/infra/docker/python.Dockerfile).

---

## GIAI ĐOẠN 2: Triển khai hạ tầng Kubernetes, ClickHouse Schema & Port-Forward

### Lệnh 2.1 — Kiểm định ngân sách CPU/RAM trước khi triển khai
```powershell
python scripts/check_budget.py laptop
```
- **Làm gì:** Cộng tổng CPU và RAM (bao gồm cả JVM `overhead_gb` của Spark executor) của toàn bộ dịch vụ hạ tầng + Spark jobs trong hồ sơ phần cứng, so sánh với `cluster.cpu * (1 - headroom_pct)` và `cluster.mem_gb * (1 - headroom_pct)`.
- **Tác động kiến trúc:** Tầng **Kubernetes Resource Governance** — ngăn ngừa tình trạng deploy vượt quá năng lực node gây treo `Pending` hoặc `OOMKilled`.
- **Tác động mã nguồn:** [scripts/check_budget.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/check_budget.py) đọc [config/resource_profiles/laptop.yaml](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/config/resource_profiles/laptop.yaml).

### Lệnh 2.2 — Cài đặt toàn bộ hạ tầng trên Kubernetes (`bootstrap.sh`)
```powershell
& "C:\Program Files\Git\bin\bash.exe" scripts/bootstrap.sh
kubectl -n gdelt delete scheduledsparkapplication gdelt-maintenance --ignore-not-found
kubectl -n gdelt rollout status deployment/clickhouse
```
- **Làm gì:**
  1. Tạo namespace `gdelt`, `ResourceQuota`, `LimitRange` và 2 Secret (`gdelt-secrets` từ `.env`, `gdelt-minio-secret`).
  2. Cài **Strimzi Kafka Operator 1.3.1** qua Helm và tạo cụm Kafka KRaft (`gdelt-kafka`) + topic `gdelt.events.raw` (6 partitions).
  3. Cài **MinIO** (S3 object storage), **Kubeflow Spark Operator** + RBAC, **ClickHouse 24.8**, **kube-prometheus-stack** (Prometheus + Grafana) và **FastAPI Serving API**.
  4. Trên máy 8 GB RAM, tạm tắt `ScheduledSparkApplication` `gdelt-maintenance` để nhường ~1,5 GB RAM cho Spark Streaming.
- **Tác động kiến trúc:** Khởi dựng toàn bộ **nền tảng lưu trữ, hàng đợi, điều phối và giám sát** trong 2 namespace `gdelt` và `monitoring`.
- **Tác động mã nguồn:** [scripts/bootstrap.sh](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/bootstrap.sh) áp dụng toàn bộ manifest trong `infra/k8s/` (`00-namespace.yaml`, `kafka/`, `minio/`, `spark/`, `clickhouse/`, `monitoring/`, `serving/`).

### Lệnh 2.3 — Khởi tạo Database & toàn bộ bảng OLAP / Telemetry trong ClickHouse
```powershell
Get-Content serving/clickhouse/001_schema.sql -Raw | kubectl -n gdelt exec -i svc/clickhouse -- clickhouse-client --user default --password gdelt_ch_pass --multiquery
```
- **Làm gì:** Thực thi DDL tạo database `gdelt` và 8 bảng: `gold_event_windows` (`ReplacingMergeTree(version)`, `TTL 60 DAY`, cột `slot MATERIALIZED`), `baseline_slot`, `bursts`, `ops_stream_progress`, `ops_latency`, `ops_canary`, `ops_chaos`, `ops_replay_clock`.
- **Tác động kiến trúc:** Tầng **OLAP Serving & Observability Storage** (ClickHouse).
- **Tác động mã nguồn:** [serving/clickhouse/001_schema.sql](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/serving/clickhouse/001_schema.sql).

### Lệnh 2.4 — Mở 5 tunnel Port-Forward từ Windows vào Kubernetes & cấu hình biến môi trường
```powershell
Get-Process kubectl -ErrorAction SilentlyContinue | Stop-Process -Force
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/clickhouse 8123:8123 19000:9000"
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/minio 9000:9000 9001:9001"
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/gdelt-kafka-kafka-bootstrap 9092:9092"
Start-Process kubectl -ArgumentList "-n monitoring port-forward svc/monitoring-kube-prometheus-grafana 3001:80"
Start-Process kubectl -ArgumentList "-n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090"
Start-Sleep -Seconds 3

$env:CLICKHOUSE_HOST = "127.0.0.1"; $env:CLICKHOUSE_PORT = "8123"; $env:CLICKHOUSE_NATIVE_PORT = "19000"
$env:CLICKHOUSE_USER = "default";   $env:CLICKHOUSE_PASSWORD = "gdelt_ch_pass"
$env:S3_ENDPOINT = "http://127.0.0.1:9000"; $env:S3_BUCKET = "gdelt"
$env:S3_ACCESS_KEY = "minioadmin";  $env:S3_SECRET_KEY = "minioadmin123"
$env:PROMETHEUS_URL = "http://127.0.0.1:9090"; $env:RUN_ID = "live-run-01"
```
- **Làm gì:** Ánh xạ các service nội bộ K8s về `127.0.0.1` (cổng native ClickHouse chuyển sang `19000` để không đụng MinIO `9000`) giúp Web Console (`:3000`), script đo dataset và bộ điều phối thí nghiệm trên Windows truy cập trực tiếp ClickHouse, MinIO và Prometheus.
- **Tác động kiến trúc:** Lớp cầu nối mạng giữa máy host Windows và cụm Kubernetes.
- **Tác động mã nguồn:** Các biến môi trường được đọc bởi [common/config.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/common/config.py), [common/clickhouse.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/common/clickhouse.py), [common/s3.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/common/s3.py), [observability/collect.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/observability/collect.py) và [server.ts](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/server.ts).

---

## GIAI ĐOẠN 3: Nạp dữ liệu GDELT 2.0, Đo chất lượng & Tính Baseline 672 slots

### Lệnh 3.1 — Tải dữ liệu lịch sử bất biến vào MinIO `raw/`
```powershell
python -m ingestion.gdelt_downloader --start 2025-01-01 --end 2025-01-08
```
- **Làm gì:** Tải `masterfilelist.txt` từ GDELT 2.0, lọc các file `.export.CSV.zip` trong 7 ngày (`671` file), tải song song đa luồng (`download_workers=8`), kiểm tra mã băm **MD5**, bỏ qua file đã có (idempotent), chạy vòng retry thứ 2 nếu lỗi và ghi `_manifest/<ts>.json` (cùng `_dead_letter/` nếu còn lỗi) lên MinIO.
- **Tác động kiến trúc:** Nạp dữ liệu vào vùng **Raw Immutable Object Storage (`s3://gdelt/raw/events/YYYY/MM/DD/`)**.
- **Tác động mã nguồn:** [ingestion/gdelt_downloader.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/ingestion/gdelt_downloader.py) (`list_files`, `fetch_one`, `main`), [common/s3.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/common/s3.py).

### Lệnh 3.2 — Đo thống kê dung lượng & chất lượng dữ liệu
```powershell
python scripts/measure_dataset.py --sample 50 --out results/dataset_profile.json
```
- **Làm gì:** Quét toàn bộ bucket `raw/events/`, giải nén mẫu 50 file zip trong RAM để tính `rows_per_15m_file` (`953,4`), `avg_tsv_bytes_per_row` (`404 B`), `avg_zip_bytes_per_row` (`64,3 B`), `live_rate_eps` (`1,06`), ước lượng ngày/năm và đếm tỉ lệ dòng lỗi định dạng (`< 58` cột).
- **Tác động kiến trúc:** Đọc chỉ-xem trên **MinIO `raw/`**, sinh báo cáo định lượng cho [docs/capacity_estimate.md](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/docs/capacity_estimate.md).
- **Tác động mã nguồn:** [scripts/measure_dataset.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/measure_dataset.py).

### Lệnh 3.3 — Khởi tạo bảng Iceberg, Backfill Silver & Tính Baseline 672 slots (chạy trong cụm K8s)
```powershell
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh init-iceberg
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh backfill 2025-01-01 2025-01-08
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh baseline
```
- **Làm gì:** Khởi chạy lần lượt 3 pod ngắn hạn dùng `gdelt/spark:dev`:
  1. `init-iceberg`: tạo catalog `gdelt` và 7 bảng Iceberg v2 trên MinIO (`s3a://gdelt/warehouse`).
  2. `backfill`: đọc 671 file zip từ `raw/`, parse 61 cột + validate + khử trùng ghi vào `gdelt.silver.events`.
  3. `baseline`: tổng hợp 3 cửa sổ (`15m`, `1h`, `24h`) theo 672 weekly slots (chia cho `slot_n_obs` chống zero-omission), ghi vào `gdelt.baseline.slot` (Iceberg) và nạp nguyên tử vào ClickHouse `gdelt.baseline_slot` qua `EXCHANGE TABLES`.
- **Tác động kiến trúc:** Khởi tạo toàn bộ **Lakehouse Medallion Schema (Iceberg v2)** và nạp sẵn **Baseline lịch sử** cho cả Iceberg lẫn ClickHouse.
- **Tác động mã nguồn:** [scripts/run_in_cluster.sh](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/run_in_cluster.sh) → [storage/init_iceberg.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/storage/init_iceberg.py), [batch/backfill_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/batch/backfill_job.py), [batch/baseline_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/batch/baseline_job.py), [streaming/transforms.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/transforms.py).

---

## GIAI ĐOẠN 4: Triển khai Spark Structured Streaming & Chạy Live Demo

### Lệnh 4.1 — Triển khai các Spark Streaming Jobs qua Spark Operator
```powershell
$env:PROFILE = "laptop"
$env:JOBS = "silver gold_15m"
& "C:\Program Files\Git\bin\bash.exe" scripts/deploy_streaming.sh
kubectl -n gdelt get sparkapplications
```
- **Làm gì:** Gọi `render_spark_app.py` sinh YAML `SparkApplication` CRD từ `laptop.yaml` (cấp `0.25 CPU / 0.5 GB` cho mỗi driver/executor, `restartPolicy: Always`, gắn `gdelt-secrets`), `kubectl apply` lên cụm, đợi driver vào trạng thái `RUNNING` và đợi các executor pod `Ready`.
- **Tác động kiến trúc:** Khởi chạy tầng **Distributed Stream Processing (Spark Structured Streaming)** kết nối Kafka → Iceberg Silver → Iceberg Gold + ClickHouse.
- **Tác động mã nguồn:** [scripts/deploy_streaming.sh](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/deploy_streaming.sh), [scripts/render_spark_app.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/render_spark_app.py), [streaming/silver_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/silver_job.py), [streaming/gold_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/gold_job.py), [streaming/listener.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/listener.py).

### Lệnh 4.2 — Chạy Replay dữ liệu, Tiêm Burst, Đo Canary & Mở Web Console Live
```powershell
# Tab 1: Phát luồng Replay 900x (1 file 15m / giây) trong cụm K8s
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh replay 900 2025-01-01T00:00:00Z 2025-01-08T00:00:00Z

# Tab 2: Khởi chạy Web Console Dashboard -> http://localhost:3000 (bật chế độ Live)
npm run dev

# Tab 3: Tiêm 800 sự kiện Burst (Ukraine / CAMEO 190) đồng bộ event-time & đo E2E canary
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh burst UP 190 800
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh probe 30 300
```
- **Làm gì:**
  - `replay`: stream từng dòng TSV vào Kafka (`key=GLOBALEVENTID`, `acks=all`, `idempotence=true`) và cập nhật mốc thời gian vào `gdelt.ops_replay_clock`.
  - `burst`: đọc `ops_replay_clock` (`--follow-replay`) rồi bơm 800 sự kiện `UP / 190` với dải `GLOBALEVENTID` tổng hợp (`9.000e17+`) không trùng dữ liệu thật để kích hoạt cảnh báo Burst (`Z-score >= 3.0`).
  - `probe`: bắn sự kiện canary (`ZZ / 010`, dải `9.000e16+`) mỗi 30s và poll ClickHouse để đo độ trễ E2E thực tế ghi vào `gdelt.ops_canary`.
  - `npm run dev`: chạy Express + Vite React Web Console truy vấn trực tiếp ClickHouse qua `127.0.0.1:8123`.
- **Tác động kiến trúc:** Kích hoạt toàn tuyến **End-to-End Live Data Flow** (`MinIO → Kafka → Silver → Gold 15m → ClickHouse → Web Console / Grafana`).
- **Tác động mã nguồn:** [ingestion/replay_producer.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/ingestion/replay_producer.py), [ingestion/inject_burst.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/ingestion/inject_burst.py), [observability/latency_probe.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/observability/latency_probe.py), [server.ts](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/server.ts), [src/lib/pipelineTopology.ts](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/src/lib/pipelineTopology.ts).

---

## GIAI ĐOẠN 5: Kiểm chứng Tính đúng đắn (Correctness & Unit Tests)

### Lệnh 5.1 — Kiểm toán không mất/không trùng & đối chiếu `Stream == Batch`
```powershell
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-consistency
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-batch 15m
```
- **Làm gì:**
  - `verify-consistency`: kiểm tra khoảng trống offset Kafka (`offset_gaps`), trùng `GLOBALEVENTID` ở Silver (`silver_dup_ids`), trùng khóa cửa sổ ở Gold (`gold_dup_keys`), và đối chiếu tổng dòng/tổng sự kiện giữa Iceberg Gold và ClickHouse `FINAL`.
  - `verify-batch 15m`: đọc toàn bộ `gdelt.silver.events`, tính lại bảng Gold `15m` bằng **Batch** (dùng chung `window_agg()`), rồi `FULL OUTER JOIN` với bảng Gold sinh từ **Streaming** (chỉ xét các cửa sổ đã đóng trước watermark) để xác nhận `mismatched == 0`.
- **Tác động kiến trúc:** Kiểm toán đọc chéo trên **Iceberg (Bronze/Silver/Gold)** và **ClickHouse (`gold_event_windows`)**.
- **Tác động mã nguồn:** [chaos/verify_consistency.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/verify_consistency.py), [tests/correctness/verify_stream_vs_batch.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/tests/correctness/verify_stream_vs_batch.py).

### Lệnh 5.2 — Chạy bộ Unit Tests tự động (32/32 tests)
```powershell
python -m unittest -v tests/unit/test_core_logic.py
npm run lint
npm run test:ts
```
- **Làm gì:** Kiểm tra 23 bất biến kiến trúc Python (schema 61/16 cột, đồng nhất `slot` Spark==ClickHouse, SQL `FINAL` & trung bình có trọng số, `reset_state.sh` không xóa baseline, ngân sách `exp3`, chuẩn LF shell) + kiểm tra kiểu TypeScript và 9 unit tests của Web Console.
- **Tác động kiến trúc:** Đảm bảo chất lượng mã nguồn (offline, không chạm cụm K8s).
- **Tác động mã nguồn:** [tests/unit/test_core_logic.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/tests/unit/test_core_logic.py), [src/lib/analytics.test.ts](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/src/lib/analytics.test.ts), [src/lib/pipelineTopology.test.ts](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/src/lib/pipelineTopology.test.ts).

---

## GIAI ĐOẠN 6: Chạy toàn trình Thí nghiệm Hiệu năng (`Exp 1` – `Exp 3`) & Vẽ biểu đồ

### Lệnh 6.1 — Exp 1: Throughput & Điểm bão hòa (Knee Point)
```powershell
python -m experiments.run_experiment experiments/specs/exp1_throughput.yaml
python -m experiments.analysis.plot_results results/exp1_throughput/summary.csv
```
- **Làm gì:** Lặp qua 5 mức tốc độ phát `[200, 500, 1000, 2000, 4000]` eps. Ở mỗi mức: gọi `reset_state.sh` → kiểm tra ngân sách → deploy `silver + gold_15m` → khởi chạy pod `gdelt-exp-replay` & `gdelt-exp-probe` → chờ warmup `45s` → đo steady-state `120s` → dừng pod tải → gọi `observability/collect.py` truy vấn ClickHouse (`ops_stream_progress`, `ops_canary`, `ops_latency`) + Prometheus (`CPU`, `RAM`) → xuất `<run_id>.json`, `summary.csv` và vẽ `summary.png`.
- **Tác động kiến trúc:** Gây tải tăng dần toàn tuyến **Kafka → Silver → Gold 15m → Iceberg + ClickHouse** và ghi telemetry vào `ops_*` + Prometheus.
- **Tác động mã nguồn:** [experiments/run_experiment.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/run_experiment.py), [experiments/specs/exp1_throughput.yaml](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/specs/exp1_throughput.yaml), [observability/collect.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/observability/collect.py), [experiments/analysis/plot_results.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/analysis/plot_results.py).

### Lệnh 6.2 — Exp 2: Đánh đổi Kích thước Cửa sổ (`15m` / `1h` / `24h`)
```powershell
python -m experiments.run_experiment experiments/specs/exp2_window_size.yaml
python -m experiments.analysis.plot_results results/exp2_window_size/summary.csv
```
- **Làm gì:** Giữ cố định tốc độ `500 eps`, chạy tuần tự 3 cấu hình `silver + gold_15m`, `silver + gold_1h`, `silver + gold_24h` (mỗi cấu hình reset sạch state) để đo chính xác `state_rows`, `state_bytes` (RocksDB), `trigger_ms_p95`, `CPU` và `RAM`.
- **Tác động kiến trúc:** So sánh trực tiếp áp lực bộ nhớ **RocksDB State Store** và độ trễ **Iceberg MERGE / ClickHouse upsert** giữa 3 cửa sổ trượt.
- **Tác động mã nguồn:** [experiments/specs/exp2_window_size.yaml](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/specs/exp2_window_size.yaml), [streaming/gold_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/gold_job.py).

### Lệnh 6.3 — Exp 3: Mở rộng ngang Scale-out (`1 → 2 → 4` Executors — dành cho cụm `medium`)
```powershell
# Chỉ chạy trên cụm có >= 26 CPU / 90 GB RAM sau khi nâng ResourceQuota trong infra/k8s/00-namespace.yaml
kubectl apply -f infra/k8s/00-namespace.yaml
python -m experiments.run_experiment experiments/specs/exp3_scaleout.yaml
python -m experiments.analysis.plot_results results/exp3_scaleout/summary.csv
```
- **Làm gì:** Tự động sửa số `executor.instances` của `silver` và `gold_15m` qua `1 → 2 → 4` trên profile `medium`, giữ tải cao cố định (`20.000 eps`) và tự tính `speedup` và `efficiency` (Định luật Amdahl) trong `summary.csv`.
- **Tác động kiến trúc:** Tăng song song tầng **Spark Executors** để kiểm định giới hạn 6 partition Kafka và nút thắt sink.
- **Tác động mã nguồn:** [experiments/specs/exp3_scaleout.yaml](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/specs/exp3_scaleout.yaml), `patch_profile()` trong [experiments/run_experiment.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/run_experiment.py).

---

## GIAI ĐOẠN 7: Chạy toàn trình Thí nghiệm Chịu lỗi Chaos (`Exp 4`)

### Lệnh 7.1 — Chạy 4 kịch bản tiêm lỗi thực tế
```powershell
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_gold15
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_driver_silver
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_clickhouse
```
- **Làm gì:** Ở mỗi kịch bản:
  1. `reset_state.sh` → deploy `silver + gold_15m` → chạy pod `gdelt-chaos-replay` ở tốc độ `500 eps`.
  2. Tại giây thứ `60` (`inject_at_s`), ghi sự kiện vào `gdelt.ops_chaos` và thực thi **`kubectl delete pod ... --grace-period=0 --force`** lên đúng pod mục tiêu (`silver` executor, `gold_15m` executor, `silver` driver, hoặc `clickhouse`).
  3. Để hệ thống tự phục hồi tới giây `180` (`measure_s`) → dừng replay. (Riêng `kill_clickhouse` tự đợi `rollout status deployment/clickhouse` và mở tunnel tạm `18123:8123`).
  4. Đo `recovery_time` lọc đúng job bị ảnh hưởng → chạy tự động `verify-consistency` và `verify-batch 15m` → lưu báo cáo JSON vào `results/exp4_failure/<run_id>.json`.
- **Tác động kiến trúc:** Tiêm lỗi trực tiếp vào **Spark Executor**, **Spark Driver (S3A Checkpoint restore)** và **ClickHouse Serving Sink**, kiểm chứng toàn diện chuỗi **Effectively-Once 4 tầng**.
- **Tác động mã nguồn:** [chaos/run_scenario.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/run_scenario.py), `chaos/kill_{executor,driver,clickhouse,kafka}.sh`, [chaos/log_event.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/log_event.py), [chaos/recovery_time.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/recovery_time.py), [chaos/verify_consistency.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/verify_consistency.py).

---

## GIAI ĐOẠN 8: Reset trạng thái an toàn & Lệnh in bảng kết quả nhanh

### Lệnh 8.1 — Reset sạch trạng thái động (bảo toàn tuyệt đối `raw/` & `baseline`)
```powershell
$env:INIT_IN_CLUSTER = "1"
& "C:\Program Files\Git\bin\bash.exe" scripts/reset_state.sh
```
- **Làm gì:** Dừng mọi `SparkApplication` → xóa `checkpoints/` và `warehouse/{bronze,silver,gold}/` trên MinIO (tuyệt đối **không** xóa `raw/` hay `warehouse/baseline/`) → xóa & tái tạo `KafkaTopic gdelt.events.raw` (chờ đến khi `Ready`) → `TRUNCATE` bảng `gold_event_windows` và `bursts` (giữ nguyên `baseline_slot` và `ops_*`) → gọi `init_iceberg.py` trong cụm K8s.
- **Tác động kiến trúc:** Đưa **Kafka**, **Spark Checkpoints**, **Iceberg Bronze/Silver/Gold** và **ClickHouse Serving** về trạng thái sạch giữa các thí nghiệm mà không mất dữ liệu gốc hay baseline.
- **Tác động mã nguồn:** [scripts/reset_state.sh](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/reset_state.sh), [storage/reset_storage.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/storage/reset_storage.py).

### Lệnh 8.2 — In nhanh toàn bộ bảng kết quả thực nghiệm (để kiểm tra hoặc chụp ảnh báo cáo)
```powershell
Get-Content results/dataset_profile.json
Import-Csv results/exp1_throughput/summary.csv | Select-Object value, input_rps, processed_rps, kafka_lag_max, trigger_ms_p95, state_bytes, cpu_cores, mem_gb | Format-Table -AutoSize
Import-Csv results/exp2_window_size/summary.csv | Select-Object value, input_rps, processed_rps, state_rows, state_bytes, trigger_ms_p95, cpu_cores, mem_gb | Format-Table -AutoSize
Get-ChildItem results/exp4_failure/*.json | ForEach-Object {
  $j = Get-Content $_ -Raw | ConvertFrom-Json
  [PSCustomObject]@{
    Scenario=$j.scenario.id; Recovery_s=if($j.recovery.time_to_first_batch_s){[math]::Round($j.recovery.time_to_first_batch_s,2)}else{"<1 batch"};
    Loss=$j.verify.'offset_gaps(loss)'; SilverDup=$j.verify.silver_dup_ids; GoldDup=$j.verify.gold_dup_keys;
    CH_15m=$j.verify.clickhouse_cross_check.'15m'.clickhouse_rows; Diff=$j.verify.clickhouse_cross_check.'15m'.row_diff;
    StreamVsBatch=if($j.stream_vs_batch_15m.exit_code -eq 0){"PASS"}else{"FAIL"}
  }
} | Format-Table -AutoSize
```
- **Làm gì:** Đọc trực tiếp các file kết quả JSON/CSV thật trong `results/` và trình bày dạng bảng gọn đẹp trên terminal.
- **Tác động kiến trúc & mã nguồn:** Chỉ đọc các artifact đầu ra trong `results/` (`dataset_profile.json`, `exp1_throughput/summary.csv`, `exp2_window_size/summary.csv`, `exp4_failure/*.json`).

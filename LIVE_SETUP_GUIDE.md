# Hướng dẫn chạy GDELT Streaming Analytics ở chế độ LIVE trên máy thật

Tài liệu này hướng dẫn từng bước triển khai toàn bộ pipeline **Kafka + MinIO + Spark Structured Streaming (Iceberg) + ClickHouse + Prometheus/Grafana** trên máy thật (hoặc cụm Kubernetes) và kết nối **Web Console Dashboard** ở chế độ **`Live`**.

---

## 1. Yêu cầu phần cứng & công cụ

### Tài nguyên tối thiểu
- **Profile `small`** (`config/resource_profiles/small.yaml`): khuyến nghị máy/cụm **>= 20 vCPU, >= 48 GiB RAM, >= 80 GiB ổ trống** (tổng PVC mặc định: MinIO `40Gi` + Kafka `20Gi` + ClickHouse `20Gi` = `80Gi`).
- Nếu chỉ có 1 laptop/PC nhỏ hơn (ví dụ 8–12 vCPU, 16–24 GiB RAM): tạo một bản copy của `config/resource_profiles/small.yaml` rồi giảm `executor.instances` / `mem_gb` cho phù hợp và chạy `make check-budget`.

### Công cụ cần cài đặt trên máy thật
1. **Docker** (Docker Engine hoặc Docker Desktop)
2. **Kubernetes local hoặc cloud**: `kind`, `minikube`, `k3s` hoặc cụm K8s có sẵn
3. **CLI quản trị**:
   - `kubectl`
   - `helm` (>= 3.12)
   - `clickhouse-client` (hoặc dùng `kubectl exec` vào pod ClickHouse)
4. **Python 3.11+** & **Node.js 20+** (`npm`)

Kiểm tra nhanh công cụ:
```bash
docker --version && kubectl version --client && helm version --short && python3 --version && node -v
```

---

## 2. Chuẩn bị môi trường Python, Node và file `.env`

### 2.1. Cài dependencies Python & Node
```bash
# Python virtualenv cho ingestion / scripts / experiments
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Node dependencies cho Web Console Dashboard
npm install
```

### 2.2. Tạo file `.env`
Sao chép từ `.env.example`:
```bash
cp .env.example .env
```

Điền cấu hình mẫu cho cụm Kubernetes (namespace `gdelt`):
```dotenv
# Dùng khi chạy các job bên trong Kubernetes
CLICKHOUSE_HOST=clickhouse.gdelt.svc.cluster.local
CLICKHOUSE_PORT=8123
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=gdelt_ch_pass

S3_ENDPOINT=http://minio.gdelt.svc.cluster.local:9000
S3_BUCKET=gdelt
S3_ACCESS_KEY=minioadmin
S3_SECRET_KEY=minioadmin123

PROMETHEUS_URL=http://monitoring-kube-prometheus-prometheus.monitoring.svc.cluster.local:9090
RUN_ID=live-run-01
```

> **Lưu ý quan trọng về địa chỉ host**:
> - Các pod Spark chạy **trong cụm K8s** sẽ dùng tên DNS nội bộ (`clickhouse.gdelt.svc.cluster.local`, `minio.gdelt.svc.cluster.local`).
> - Các script Python và **Web Console Dashboard** chạy **ngoài máy host** cần `kubectl port-forward` và trỏ `CLICKHOUSE_HOST=127.0.0.1`, `S3_ENDPOINT=http://127.0.0.1:9000` (xem Mục 5).

---

## 3. Build & nạp Docker Images

Pipeline cần 2 image chính: `gdelt/spark:dev` (đã tích hợp sẵn toàn bộ JAR Kafka, Iceberg, Hadoop-AWS, ClickHouse JDBC) và `gdelt/python:dev`:

```bash
# Build Spark image (mất vài phút lần đầu để tải sẵn JARs vào /opt/spark/jars)
docker build -f infra/docker/spark.Dockerfile -t gdelt/spark:dev .

# Build Python image (ingestion / replay / serving API)
docker build -f infra/docker/python.Dockerfile -t gdelt/python:dev .
```

Nếu dùng **kind** hoặc **minikube**, nạp image vào node cụm để Kubernetes không phải pull từ Internet:
```bash
# Nếu dùng kind (thay tên cluster nếu khác)
kind load docker-image gdelt/spark:dev gdelt/python:dev

# Nếu dùng minikube
minikube image load gdelt/spark:dev
minikube image load gdelt/python:dev
```
*(Nếu dùng cụm K8s nhiều node/cloud, push 2 image lên container registry của bạn và export `SPARK_IMAGE=<registry>/gdelt-spark:dev`.)*

---

## 4. Triển khai cụm hạ tầng & khởi tạo Schema

### Bước 4.1. Kiểm tra ngân sách CPU/RAM
```bash
make check-budget PROFILE=small
```

### Bước 4.2. Cài đặt Kafka, MinIO, Spark Operator, ClickHouse, Prometheus/Grafana
```bash
make bootstrap
```
Chờ toàn bộ pod ở trạng thái `Running` / `Ready`:
```bash
kubectl -n gdelt get pods -w
```

### Bước 4.3. Khởi tạo schema ClickHouse & bảng Iceberg
```bash
# Tạo database gdelt và các bảng gold_event_windows, baseline_slot, bursts, ops_* (bao gồm ops_replay_clock)
kubectl -n gdelt exec -i svc/clickhouse -- clickhouse-client \
  --user "${CLICKHOUSE_USER:-default}" --password "${CLICKHOUSE_PASSWORD:-gdelt_ch_pass}" \
  --multiquery < serving/clickhouse/001_schema.sql

# Tạo bucket 'gdelt' trên MinIO nếu chưa có, sau đó khởi tạo Iceberg tables
# (gdelt.bronze.events_raw, gdelt.silver.events, gdelt.silver.events_dlq,
#  gdelt.gold.event_windows_{15m,1h,24h}, gdelt.baseline.slot)
make init-iceberg
```

---

## 5. Mở kết nối (Port-Forward) từ máy thật vào cụm K8s

Mở một terminal riêng để giữ các tunnel cho máy host (phục vụ Web Console `Live`, producer và Grafana):

```bash
# ClickHouse HTTP (8123) + Native TCP (19000 -> 9000, tránh đụng cổng 9000 của MinIO trên localhost)
kubectl -n gdelt port-forward svc/clickhouse 8123:8123 19000:9000 &

# MinIO S3 API (9000) & MinIO Console (9001)
kubectl -n gdelt port-forward svc/minio 9000:9000 9001:9001 &

# Kafka Bootstrap (9092) -> replay_producer / live_poller / inject_burst chạy từ host
kubectl -n gdelt port-forward svc/gdelt-kafka-kafka-bootstrap 9092:9092 &

# Grafana (3001) -> xem 2 dashboard news_attention.json & stream_ops.json
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-grafana 3001:80 &
```

Kiểm tra nhanh ClickHouse đã phản hồi chưa (kèm header xác thực trùng với `.env`):
```bash
curl -s -H "X-ClickHouse-User: ${CLICKHOUSE_USER:-default}" \
        -H "X-ClickHouse-Key: ${CLICKHOUSE_PASSWORD:-gdelt_ch_pass}" \
        "http://127.0.0.1:8123/?query=SELECT%201"
# Kết quả mong đợi: 1
```

---

## 6. Nạp dữ liệu, tính Baseline & chạy Streaming Pipeline

Bạn có thể chạy bằng lệnh terminal bên dưới **hoặc bấm trực tiếp các nút trong tab `Pipeline Runner` ở chế độ `Live`** trên Web Console.

### Bước 6.1. Tải dữ liệu GDELT raw & tính Baseline lịch sử (7 ngày)
```bash
# Export biến trỏ về localhost (qua port-forward) cho các lệnh chạy ở host
export CLICKHOUSE_HOST=127.0.0.1
export CLICKHOUSE_PORT=8123
export CLICKHOUSE_NATIVE_PORT=19000  # dùng khi chạy make init-clickhouse từ máy host (cổng 9000 thuộc MinIO)
export S3_ENDPOINT=http://127.0.0.1:9000
export S3_BUCKET=gdelt
export S3_ACCESS_KEY=minioadmin
export S3_SECRET_KEY=minioadmin123
export PIPELINE__kafka__bootstrap=127.0.0.1:9092

# 1) Tải file zip GDELT 2.0 vào MinIO raw/
make download START=2025-01-01 END=2025-01-08

# 2) Backfill batch vào Iceberg Silver và tính baseline theo 672 khung giờ tuần
make backfill START=2025-01-01 END=2025-01-08
make baseline
```

### Bước 6.2. Triển khai 5 Spark Structured Streaming Jobs
```bash
make deploy-streaming PROFILE=small
```
Kiểm tra 5 job (`gdelt-bronze`, `gdelt-silver`, `gdelt-gold-15m`, `gdelt-gold-1h`, `gdelt-gold-24h`):
```bash
kubectl -n gdelt get sparkapplications
```

### Bước 6.3. Đẩy luồng dữ liệu vào Kafka (chọn 1 trong 2 cách)
- **Cách A — Replay dữ liệu lịch sử (khuyên dùng cho demo & đo benchmark)**:
  ```bash
  make replay SPEEDUP=900 RATE=0
  ```
  Trong lúc replay đang chạy, mở terminal khác để bắn sự kiện burst giả lập hoặc đo độ trễ canary:
  ```bash
  make burst    # Bơm 800 sự kiện cho UP / CAMEO 190 theo event-time của replay
  make probe    # Đo độ trễ E2E canary và ghi vào ClickHouse gdelt.ops_canary
  ```
- **Cách B — Thu thập GDELT thời gian thực (1 file / 15 phút)**:
  ```bash
  python3 -m ingestion.live_poller
  ```

---

## 7. Chạy Web Console Dashboard ở chế độ `Live`

### Bước 7.1. Khởi chạy Dashboard với biến môi trường Live
```bash
# Đảm bảo đã activate virtualenv và export biến trỏ về port-forward
source .venv/bin/activate
export CLICKHOUSE_HOST=127.0.0.1
export CLICKHOUSE_PORT=8123
export CLICKHOUSE_NATIVE_PORT=19000  # dùng khi chạy make init-clickhouse từ máy host (cổng 9000 thuộc MinIO)
export CLICKHOUSE_USER=default
export CLICKHOUSE_PASSWORD=gdelt_ch_pass
export S3_ENDPOINT=http://127.0.0.1:9000
export S3_BUCKET=gdelt
export S3_ACCESS_KEY=minioadmin
export S3_SECRET_KEY=minioadmin123
export PIPELINE__kafka__bootstrap=127.0.0.1:9092

npm run dev
```
Mở trình duyệt tại **`http://localhost:3000`**.

### Bước 7.2. Chuyển sang chế độ `Live` trên giao diện
1. Ở góc trên bên phải thanh header, bấm chuyển từ **`Mock`** sang **`Live`**.
2. Vào tab **`Pipeline Runner`** và bấm nút **`Check`** để xác nhận:
   - `ClickHouse: 127.0.0.1:8123` (màu xanh)
   - `python3: ready`, `kubectl: ready`
3. Lúc này:
   - **`News Attention`** & **`Country Drilldown`** truy vấn trực tiếp `gdelt.gold_event_windows FINAL`, `gdelt.baseline_slot` và `gdelt.bursts` từ ClickHouse.
   - **`Pipeline Flow`** lấy thông số `input_rps`, `kafka_lag`, `state_rows`, `e2e_p95_ms` trực tiếp từ `gdelt.ops_stream_progress` và `gdelt.ops_latency`.
   - **`Pipeline Runner`** thực thi trực tiếp các lệnh thật trên máy/cụm và in log `stdout/stderr` trực tiếp lên màn hình.
   - Nút **`Inject burst`** gọi `python3 -m ingestion.inject_burst ... --follow-replay` bắn thẳng vào Kafka.

---

## 8. Kiểm định chất lượng, Chaos & Dọn dẹp

```bash
# Kiểm tra mất/trùng bản ghi (Bronze vs Silver) và đối chiếu Streaming Gold vs Batch Gold
make verify

# Chạy thí nghiệm thông lượng (Exp 1) hoặc thí nghiệm chịu lỗi (Exp 4)
make exp1
make exp4 SCENARIO=kill_executor_silver

# Dừng các Spark streaming jobs (không xóa dữ liệu raw/)
make stop-streaming

# Reset state checkpoint + Iceberg (bronze/silver/gold) + ClickHouse serving để chạy lại từ đầu
# (luôn giữ nguyên MinIO raw/, warehouse/baseline/ và ClickHouse baseline_slot / ops_*)
bash scripts/reset_state.sh
```

---

## 9. Xử lý lỗi thường gặp khi chạy `Live`

| Triệu chứng | Nguyên nhân & Cách xử lý |
|---|---|
| Banner `Live ClickHouse unavailable: Unable to reach ClickHouse at ...` | Chưa bật `kubectl port-forward svc/clickhouse 8123:8123` hoặc chưa export `CLICKHOUSE_HOST=127.0.0.1` trước khi chạy `npm run dev`. |
| `Executable "kubectl" is not installed` trong `Pipeline Runner` | Công cụ chưa có trong `PATH` của shell chạy `npm run dev`. Cài đặt hoặc thêm vào `PATH` rồi khởi động lại server. |
| `SparkApplication` báo `ImagePullBackOff` | Chưa nạp image `gdelt/spark:dev` vào `kind`/`minikube` (xem Mục 3). |
| Replay chạy nhưng không thấy dữ liệu mới trên `Gold` | Kiểm tra lại xem bạn có dùng `--follow-replay` khi chạy `inject_burst` / `latency_probe` không; nếu bắn mốc thời gian hiện tại (wall-clock) vào giữa lúc replay lịch sử, watermark sẽ đẩy lên và loại bỏ các sự kiện lịch sử. |
| Độ trễ E2E trên cụm thật cao hơn 5 giây (~15–30s) | Cấu hình mặc định `config/pipeline.yaml` đang đặt `silver.trigger: 10s`, `gold.trigger: 15s`. Giảm xuống `2s–3s` (hoặc đặt `PIPELINE__spark__silver__trigger="2 seconds"`) và cân nhắc `iceberg_merge: false` cho nhánh `gold_15m` nếu cần độ trễ thấp nhất. |

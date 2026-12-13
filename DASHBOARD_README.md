# GDELT Streaming Analytics — Dashboard Guide

Tài liệu này mô tả đầy đủ các giao diện dashboard trong repository **GDELT Streaming Analytics Platform (BDSP Topic 2)**, gồm **Web Console Dashboard** (React + Express chạy trực tiếp trên cổng `3000`) và **2 Grafana Dashboards** dùng cho cụm Kubernetes + ClickHouse + Prometheus.

> **Bảo toàn pipeline gốc:** Web Console Dashboard chạy song song và độc lập với toàn bộ mã nguồn Python/PySpark/Kafka/Iceberg/ClickHouse/Kubernetes (`ingestion/`, `streaming/`, `batch/`, `storage/`, `serving/`, `chaos/`, `experiments/`, `infra/`).

---

## 1. Web Console Dashboard (Port 3000)

### Khởi chạy
```bash
npm install
npm run dev      # Dev server Express + Vite tại http://localhost:3000
# Hoặc production build:
npm run build
NODE_ENV=production npm start
```

### Chế độ hoạt động: `Mock` vs `Live`

Trên thanh điều hướng trên cùng (góc phải) có nút chuyển chế độ **`Mock` | `Live`**:

| Tiêu chí | Chế độ `Mock` (mặc định) | Chế độ `Live` |
|---|---|---|
| **Nguồn dữ liệu Analytics** | Dữ liệu mô phỏng trong bộ nhớ (`src/lib/seedData.ts`), có thể `Inject burst` & `Reset demo` tức thì | Truy vấn trực tiếp **ClickHouse** (`gdelt.gold_event_windows FINAL`, `gdelt.baseline_slot`, `gdelt.bursts`) qua HTTP |
| **Telemetry sơ đồ Pipeline Flow** | Tự động mô phỏng thông lượng, Kafka lag, số bản ghi trong từng khối theo trạng thái nút bấm | Truy vấn trực tiếp `gdelt.ops_stream_progress`, `gdelt.ops_latency`, `gdelt.gold_event_windows` từ ClickHouse |
| **Nút lệnh trong Pipeline Runner** | Giả lập toàn trình từng giai đoạn pipeline, in log đầu ra và cập nhật trạng thái sơ đồ + analytics | Thực thi trực tiếp các lệnh `Makefile` / Python / Bash / `kubectl` / `spark-submit` nằm trong **allow-list an toàn** trên máy chủ |
| **Khi không có cụm/ClickHouse** | Hoạt động 100% offline không cần hạ tầng ngoài | Hiển thị cảnh báo rõ ràng lý do chưa kết nối và nút quay lại `Mock` |

#### Cấu hình môi trường cho chế độ `Live`
Sao chép `.env.example` sang `.env` và điền biến môi trường trước khi chạy server:
```bash
cp .env.example .env
```
Các biến quan trọng:
- `CLICKHOUSE_HOST` — địa chỉ host ClickHouse HTTP (ví dụ `127.0.0.1` sau khi `kubectl port-forward`)
- `CLICKHOUSE_PORT` — cổng HTTP ClickHouse (mặc định `8123`)
- `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` — thông tin xác thực ClickHouse (chỉ đọc ở phía server, không bao giờ gửi xuống trình duyệt)
- `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `PROMETHEUS_URL`, `RUN_ID` — phục vụ các job Python/Spark khi chạy lệnh `Live`

---

### Các màn hình trong Web Console

#### 1) `News Attention`
- Bộ lọc cửa sổ trượt **`15m` / `1h` / `24h`** đồng bộ toàn bộ KPI, biểu đồ và bảng.
- **KPI cards**: Tổng sự kiện (`Total events`), số cụm bùng phát (`Active bursts`, `Z >= 3.0`), chỉ số tập trung địa lý (`Geo HHI`), và chủ đề tăng mạnh nhất (`Top rising`).
- **Rolling Volume Chart**: Biểu đồ chuỗi thời gian theo cửa sổ đã chọn.
- **Top Rising Topics Table**: Hiển thị `Country`, `CAMEO`, `Events`, `Baseline`, `Ratio`, `Z-score`, `Tone`, click vào quốc gia để chuyển thẳng sang `Country Drilldown`.
- **Geographic Concentration**: Top quốc gia chiếm tỷ trọng cao nhất theo HHI.
- Nút **`Inject burst`** trên header cho phép bơm sự kiện đột biến (mô phỏng ở `Mock`, hoặc chạy `ingestion.inject_burst --follow-replay` ở `Live`).

#### 2) `Pipeline Flow` (Sơ đồ khối & Theo dõi Lag bản tin)
- **Sơ đồ khối Medallion 6 phân vùng**:
  1. **Ingestion**: `GDELT 2.0 Feed` → `Downloader / Poller` → `MinIO Raw Zone` → `Replay Producer`
  2. **Event Bus**: `Kafka Bus (gdelt.events.raw, 12 partitions)`
  3. **Bronze & Silver**: `Spark Bronze Job` và `Spark Silver Job (parse · validate · dedup)`
  4. **Iceberg Store**: `Iceberg Bronze`, `Iceberg Silver`, `Silver DLQ`
  5. **Gold Windows**: `Gold Job (15m)`, `Gold Job (1h)`, `Gold Job (24h)`
  6. **Serving**: `Iceberg Gold`, `ClickHouse Serving`, `API · Grafana · UI`
- **Hover thông số trực tiếp**:
  - **Rê chuột vào đường ống (pipe)**: hiển thị thông lượng (`rec/s`), băng thông (`MB/s`), độ trễ chặng (`ms`), hàng đợi/lag (`recs`), và cơ chế đảm bảo dữ liệu (*delivery semantics*).
  - **Rê chuột vào khối dữ liệu / xử lý (block)**: hiển thị số bản ghi đang nằm trong khối (`records in block`), trạng thái/dung lượng lưu trữ, tài nguyên CPU/RAM, watermark/consumer lag và mô tả vai trò.
- **Chọn & theo dõi lag của từng bản tin trong đường ống**:
  - Các gói tin di chuyển trực tiếp dọc theo luồng `Replay → Kafka → Silver → Iceberg Silver → Gold 15m → ClickHouse → API`.
  - Click trực tiếp vào một gói tin đang di chuyển trên sơ đồ, chọn trong danh sách **`Events in Pipeline`**, hoặc bấm **`Emit & track event`** (chọn `Burst`, `Canary probe`, hoặc `Standard`) để phát bản tin mới.
  - Khung **`Tracking Event`** hiển thị **Cumulative E2E Lag (ms)** theo thời gian thực và bảng phân rã độ trễ từng chặng (6 chặng từ Producer ACK đến khi hiển thị trên ClickHouse/API).
  - Hỗ trợ nút **`Pause` / `Resume`** để dừng khung hình và kiểm tra chi tiết từng chặng.

#### 3) `Pipeline Runner` (Bảng điều khiển toàn trình tương ứng `Makefile`)
Mỗi nút lệnh tương ứng trực tiếp một mục tiêu trong `Makefile`, chia thành 4 giai đoạn:

| Giai đoạn | Nút trên Dashboard | Target `Makefile` | Lệnh thực thi phía backend |
|---|---|---|---|
| **1. Cluster & Schema** | Check Resource Budget | `make check-budget` | `python3 scripts/check_budget.py <profile>` |
| | Bootstrap K8s Stack | `make bootstrap` | `bash scripts/bootstrap.sh` |
| | Init ClickHouse Schema | `make init-clickhouse` | `clickhouse-client --queries-file serving/clickhouse/001_schema.sql` |
| | Init Iceberg Tables | `make init-iceberg` | `python3 -m storage.init_iceberg` |
| **2. Ingestion & Baseline** | Download GDELT Raw | `make download` | `python3 -m ingestion.gdelt_downloader --start ... --end ...` |
| | Batch Silver Backfill | `make backfill` | `python3 -m batch.backfill_job --start ... --end ...` |
| | Compute Slot Baseline | `make baseline` | `python3 -m batch.baseline_job` |
| **3. Streaming & Demo** | Deploy Streaming Jobs | `make deploy-streaming` | `PROFILE=<profile> bash scripts/deploy_streaming.sh` |
| | Start Replay Producer | `make replay` | `python3 -m ingestion.replay_producer --speedup ... --max-rate ...` |
| | Inject Synthetic Burst | `make burst` | `python3 -m ingestion.inject_burst --country ... --event-code ... --n ... --follow-replay` |
| | Stop Streaming Jobs | `make stop-streaming` | `kubectl -n gdelt delete sparkapplication --all` |
| **4. Verify & Experiments** | Run E2E Latency Probe | `make probe` | `python3 -m observability.latency_probe --interval ... --duration ...` |
| | Verify Consistency | `make verify` | `spark-submit chaos/verify_consistency.py` |
| | Run Exp 1 (Throughput) | `make exp1` | `python3 -m experiments.run_experiment experiments/specs/exp1_throughput.yaml` |
| | Run Exp 4 (Chaos) | `make exp4` | `python3 -m chaos.run_scenario experiments/specs/exp4_failure.yaml <scenario>` |

- Khung **Execution Output** hiển thị lệnh đang chạy, trạng thái (`running` / `succeeded` / `failed` / `stopped`), `exitCode`, log `stdout/stderr` trực tiếp và nút **`Stop`** để dừng tiến trình đang chạy.
- Mọi hành động đều được kiểm tra bằng **allow-list cố định** và validate tham số nghiêm ngặt ở phía server (không cho phép chèn lệnh shell tùy ý).

#### 4) `Country Drilldown`
Phân tích chi tiết sự kiện theo từng quốc gia (mã FIPS 2 chữ cái) và nhóm hành động CAMEO trên cửa sổ `15m` / `1h` / `24h`.

#### 5) `Resource Budget`
Đọc trực tiếp `config/resource_profiles/small.yaml` và `medium.yaml` để kiểm tra phân bổ vCPU & RAM giữa Kafka, MinIO, ClickHouse, Monitoring và các Spark Streaming jobs.

#### 6) `Architecture & ADRs`
Đọc trực tiếp `docs/architecture.md`, các bản ghi quyết định kiến trúc `docs/adr/0001..0004`, `serving/clickhouse/queries.sql` và cấu hình `config/pipeline.yaml`.

---

### REST API của Web Console (`server.ts`)
- `GET /api/health` — Kiểm tra tình trạng server
- `GET /api/mode-status` — Kiểm tra kết nối ClickHouse và các công cụ CLI (`python3`, `kubectl`, `spark-submit`, `clickhouse-client`)
- `GET /api/top-rising?window=15m&mode=mock|live`
- `GET /api/bursts?mode=mock|live`
- `GET /api/geo-concentration?window=24h&mode=mock|live`
- `GET /api/rolling?window=15m&mode=mock|live`
- `GET /api/country/:country?window=1h&mode=mock|live`
- `POST /api/inject-burst` — Bơm burst (Mock state hoặc chạy `inject_burst` ở Live)
- `POST /api/reset-demo` — Khôi phục dữ liệu mẫu Mock
- `GET /api/pipeline/telemetry?mode=mock|live` — Thông số khối & đường ống cho sơ đồ `Pipeline Flow`
- `GET /api/pipeline/actions` — Danh mục lệnh và lịch sử các lần chạy
- `POST /api/pipeline/run` — Thực thi 1 action trong allow-list (`{ actionId, mode, params }`)
- `GET /api/pipeline/jobs/:id` & `POST /api/pipeline/jobs/:id/stop` — Theo dõi log / dừng job

---

## 2. Grafana Dashboards (Kubernetes Monitoring Stack)

Hai file dashboard JSON được quản lý sẵn tại `observability/grafana/dashboards/`:

1. **`observability/grafana/dashboards/news_attention.json`** (*GDELT — News Attention*)
   - Nguồn dữ liệu: ClickHouse (`gdelt.gold_event_windows FINAL`, `gdelt.baseline_slot`, `gdelt.bursts`).
   - Biểu đồ chính: Top rising topics (neo theo `max(window_start)` nên tương thích cả chế độ **replay** lẫn **live**), Active bursts, Rolling event volume, Geographic concentration.
2. **`observability/grafana/dashboards/stream_ops.json`** (*GDELT — Stream Ops*)
   - Nguồn dữ liệu: ClickHouse (`gdelt.ops_stream_progress`, `gdelt.ops_latency`, `gdelt.ops_canary`, `gdelt.ops_chaos`) + Prometheus.
   - Biểu đồ chính: Input/processed throughput (`rps`), Trigger & commit duration (`ms`), RocksDB state rows/bytes, Kafka consumer lag, E2E p50/p95/canary latency, và mốc sự kiện chaos.

### Truy cập Grafana trong cụm Kubernetes
```bash
kubectl -n gdelt port-forward svc/monitoring-grafana 3001:80
# Mở http://localhost:3001 và import 2 file JSON trong observability/grafana/dashboards/
```

# Hướng dẫn chạy GDELT Streaming Analytics Platform (Windows & Linux/WSL2)

Tài liệu này hướng dẫn từng bước chạy project theo **2 chế độ**:
- **Phần A — Chế độ `Mock`**: Chạy nhanh Web Console ngay trên Windows PowerShell trong ~1 phút (không cần Docker/Kubernetes).
- **Phần B — Chế độ `Live` (Windows PowerShell)**: Triển khai đầy đủ **Kafka + MinIO + Spark Structured Streaming (Iceberg) + ClickHouse + Prometheus/Grafana + Web Console Live** trên Docker Desktop Kubernetes.
- **Phần C — Chạy Kiểm thử & Thí nghiệm (`exp1`–`exp4`)**.
- **Phần D — Xử lý các lỗi thường gặp trên Windows**.

*(Nếu bạn dùng Linux/macOS hoặc WSL2 có sẵn `make`, có thể xem thêm bản rút gọn ở [LIVE_SETUP_GUIDE.md](./LIVE_SETUP_GUIDE.md).)*

---

## Phần A: Chạy nhanh Web Console ở chế độ `Mock` (Windows PowerShell)

Phù hợp để xem giao diện **News Attention**, **Pipeline Flow**, **Country Drilldown**, **Resource Budget**, **Architecture & ADRs**, và dùng thử **Inject burst** / **Pipeline Runner** mô phỏng mà không cần cài cụm Kubernetes.

Mở **PowerShell** tại thư mục gốc của project (`gdelt_stream`):

```powershell
# 1. Cài dependencies Node.js (chỉ cần chạy lần đầu)
npm install

# 2. (Khuyến nghị) Kiểm tra TypeScript & chạy bộ unit test
npm run lint
npm run test:ts
python -m unittest -v tests/unit/test_core_logic.py

# 3. Khởi chạy Web Console
npm run dev
```

Mở trình duyệt tại **`http://localhost:3000`** (góc trên bên phải mặc định đang ở chế độ **`Mock`**).

---

## Phần B: Chạy Full Pipeline ở chế độ `Live` trên Windows PowerShell

### Bước 1: Cài đặt công cụ cần thiết trên Windows

1. **Docker Desktop for Windows** (đảm bảo đang chạy chế độ **Linux containers**).
2. **Helm** (Docker Desktop chỉ có sẵn `docker` và `kubectl`, **không** cài sẵn `helm`):
   ```powershell
   winget install Helm.Helm
   ```
   > Sau khi cài `helm`, **đóng cửa sổ PowerShell cũ và mở cửa sổ PowerShell mới** để Windows nạp lại `PATH`.
3. **Git for Windows** (đi kèm `C:\Program Files\Git\bin\bash.exe` để chạy 3 script K8s `bootstrap.sh`, `deploy_streaming.sh`, `reset_state.sh`).
4. **Python 3.11+** và **Node.js 20+**.

Kiểm tra nhanh trong PowerShell mới:
```powershell
docker --version; kubectl version --client; helm version --short; python --version; node -v
```

### Bước 2: Bật cụm Kubernetes local trong Docker Desktop

1. Mở **Docker Desktop → Settings → Kubernetes**.
2. Chọn **Cluster type: `Kubeadm`** (1 node local — **không cần** bật `containerd image store`, nhận trực tiếp image local vừa build, không cần `kind load`).
   - *Lưu ý*: Không cần chọn nhiều node trên 1 laptop/PC cá nhân vì sẽ gây phân mảnh RAM/CPU. Nếu muốn dùng tùy chọn **`kind`** trong Docker Desktop thì phải vào *Settings → General* bật **Use containerd for pulling and storing images** trước.
3. Tích **Enable Kubernetes** → bấm **Create / Apply & Restart** → chờ 1–3 phút đến khi biểu tượng Kubernetes chuyển xanh (**Running**).
4. Kiểm tra trong PowerShell:
   ```powershell
   kubectl config get-contexts
   kubectl get nodes
   ```
   Kết quả phải thấy node `docker-desktop` ở trạng thái **`Ready`**.

### Bước 3: Chuẩn bị môi trường Python, Node & file `.env`

```powershell
# Tạo và kích hoạt Python virtualenv
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Cài Node dependencies (nếu chưa cài ở Phần A)
npm install

# Tạo file .env từ mẫu
Copy-Item .env.example .env
```
*(Nếu PowerShell chặn chạy `Activate.ps1`, chạy 1 lần: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.)*

Mở file `.env` và điền cấu hình mặc định cho cụm Kubernetes (namespace `gdelt`):
```dotenv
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

### Bước 4: Build 2 Docker Images

```powershell
# 1. Spark image (đã tích hợp sẵn JAR Kafka, Iceberg, Hadoop-AWS, ClickHouse JDBC)
docker build -f infra/docker/spark.Dockerfile -t gdelt/spark:dev .

# 2. Python image (ingestion, replay, serving API)
docker build -f infra/docker/python.Dockerfile -t gdelt/python:dev .
```
- Nếu dùng **`Kubeadm`** trong Docker Desktop: cụm dùng luôn 2 image này, **không cần load thêm**.
- Nếu dùng **`kind` CLI** (`kind create cluster --name gdelt`): chạy thêm:
  ```powershell
  kind load docker-image gdelt/spark:dev gdelt/python:dev --name gdelt
  ```

### Bước 5: Triển khai cụm hạ tầng & khởi tạo Schema ClickHouse

```powershell
# Kiểm tra ngân sách CPU/RAM theo profile (small hoặc medium)
python scripts/check_budget.py small

# Cài Strimzi Kafka, MinIO, Spark Operator, ClickHouse, Prometheus/Grafana, Serving API
& "C:\Program Files\Git\bin\bash.exe" scripts/bootstrap.sh

# Theo dõi cho đến khi tất cả pod lên Running / Ready (bấm Ctrl+C để thoát watch)
kubectl -n gdelt get pods -w
```

Khởi tạo Database và toàn bộ bảng ClickHouse (bao gồm `gold_event_windows`, `baseline_slot`, `bursts`, `ops_*`, `ops_replay_clock`):
```powershell
Get-Content serving/clickhouse/001_schema.sql -Raw | kubectl -n gdelt exec -i svc/clickhouse -- clickhouse-client --user default --password gdelt_ch_pass --multiquery
```
*(Hoặc sau bước Port-Forward bên dưới, bạn có thể bấm trực tiếp nút **Init ClickHouse Schema** trong Web Console Live — server sẽ chạy DDL trực tiếp qua HTTP cổng `8123`.)*

### Bước 6: Mở Port-Forward từ Windows vào cụm K8s

Chạy 4 lệnh sau để mở tunnel ở các cửa sổ nền (lưu ý cổng native ClickHouse ánh xạ sang **`19000`** để không đụng cổng `9000` của MinIO trên localhost):

```powershell
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/clickhouse 8123:8123 19000:9000"
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/minio 9000:9000 9001:9001"
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/gdelt-kafka-kafka-bootstrap 9092:9092"
Start-Process kubectl -ArgumentList "-n monitoring port-forward svc/monitoring-kube-prometheus-grafana 3001:80"
```

Kiểm tra nhanh ClickHouse đã phản hồi (kết quả mong đợi: `1`):
```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8123/?query=SELECT%201" -Headers @{
  "X-ClickHouse-User" = "default"
  "X-ClickHouse-Key"  = "gdelt_ch_pass"
}
```

### Bước 7: Nạp dữ liệu GDELT, tính Baseline & triển khai 5 Spark Jobs

Trong cửa sổ PowerShell (trỏ biến môi trường về `127.0.0.1` cho các script chạy trên máy Windows):

```powershell
$env:CLICKHOUSE_HOST = "127.0.0.1"
$env:CLICKHOUSE_PORT = "8123"
$env:CLICKHOUSE_NATIVE_PORT = "19000"
$env:CLICKHOUSE_USER = "default"
$env:CLICKHOUSE_PASSWORD = "gdelt_ch_pass"
$env:S3_ENDPOINT = "http://127.0.0.1:9000"
$env:S3_BUCKET = "gdelt"
$env:S3_ACCESS_KEY = "minioadmin"
$env:S3_SECRET_KEY = "minioadmin123"
$env:PIPELINE__kafka__bootstrap = "127.0.0.1:9092"
$env:RUN_ID = "live-run-01"

# 1. Khởi tạo các bảng Iceberg (bronze, silver, silver_dlq, gold_{15m,1h,24h}, baseline.slot)
python -m storage.init_iceberg

# 2. Tải dữ liệu GDELT 2.0 vào MinIO raw/ (7 ngày)
python -m ingestion.gdelt_downloader --start 2025-01-01 --end 2025-01-08

# 3. Backfill batch vào Iceberg Silver và tính Baseline 672 slot tuần
python -m batch.backfill_job --start 2025-01-01 --end 2025-01-08
python -m batch.baseline_job

# 4. Triển khai 5 Spark Structured Streaming jobs (bronze, silver, gold_15m, gold_1h, gold_24h)
$env:PROFILE = "small"
& "C:\Program Files\Git\bin\bash.exe" scripts/deploy_streaming.sh

# Kiểm tra trạng thái 5 SparkApplication
kubectl -n gdelt get sparkapplications
```

### Bước 8: Đẩy luồng dữ liệu, Demo Burst & Mở Web Console ở chế độ `Live`

Mở **Tab PowerShell 1** (đã kích hoạt `.venv` và set `$env:...` như Bước 7) để chạy replay dữ liệu vào Kafka:
```powershell
# Tốc độ 900x = 1 file 15 phút mỗi giây (cập nhật tự động ops_replay_clock)
python -m ingestion.replay_producer --speedup 900 --max-rate 0
```
*(Nếu muốn thu thập dữ liệu GDELT thật mỗi 15 phút thay vì replay, chạy `python -m ingestion.live_poller`.)*

Mở **Tab PowerShell 2** (đã set `$env:...` như Bước 7):
```powershell
# Khởi chạy Web Console Dashboard -> http://localhost:3000
npm run dev
```
Trên trình duyệt `http://localhost:3000`:
1. Bấm chuyển toggle ở góc trên bên phải từ **`Mock`** sang **`Live`**.
2. Vào tab **`Pipeline Runner`** → bấm **`Check`** để xác nhận `ClickHouse: 127.0.0.1:8123` màu xanh.
3. Có thể bấm nút **`Inject burst`** ngay trên giao diện hoặc chạy từ **Tab PowerShell 3**:
   ```powershell
   # Bơm 800 sự kiện burst giả lập đồng bộ với event-time của replay
   python -m ingestion.inject_burst --country UP --event-code 190 --n 800 --follow-replay

   # Đo độ trễ E2E canary và ghi vào ClickHouse gdelt.ops_canary
   python -m observability.latency_probe --interval 30 --duration 600
   ```
4. Xem thêm Grafana tại **`http://localhost:3001`** (import 2 file JSON trong `observability/grafana/dashboards/`).

---

## Phần C: Kiểm chứng chất lượng, Thí nghiệm (`exp1`–`exp4`) & Dọn dẹp

```powershell
# 1. Unit tests
python -m unittest -v tests/unit/test_core_logic.py
npm run test:ts

# 2. Kiểm tra mất/trùng dữ liệu & đối chiếu Streaming Gold vs Batch Gold (15m, 1h, 24h)
spark-submit chaos/verify_consistency.py
spark-submit tests/correctness/verify_stream_vs_batch.py --window 15m
spark-submit tests/correctness/verify_stream_vs_batch.py --window 1h
spark-submit tests/correctness/verify_stream_vs_batch.py --window 24h

# 3. Chạy các thí nghiệm benchmark & fault tolerance
python -m experiments.run_experiment experiments/specs/exp1_throughput.yaml
python -m experiments.run_experiment experiments/specs/exp2_window_size.yaml
python -m experiments.run_experiment experiments/specs/exp3_scaleout.yaml
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver

# Vẽ biểu đồ kết quả thí nghiệm
python -m experiments.analysis.plot_results results/exp1_throughput/summary.csv

# 4. Dừng Spark streaming jobs (không mất dữ liệu)
kubectl -n gdelt delete sparkapplication --all

# 5. Reset sạch checkpoints + bảng động để chạy lại (GIỮ NGUYÊN MinIO raw/ và baseline/)
& "C:\Program Files\Git\bin\bash.exe" scripts/reset_state.sh
```

> **Lưu ý cho `exp3_scaleout` (`profile: medium`)**: Trước khi chạy `exp3_scaleout`, hãy nâng giới hạn `ResourceQuota` trong `infra/k8s/00-namespace.yaml` lên tối thiểu `requests.cpu: "26"` và `requests.memory: 90Gi` rồi `kubectl apply -f infra/k8s/00-namespace.yaml`.

---

## Phần D: Xử lý lỗi thường gặp trên Windows

| Lỗi gặp phải | Nguyên nhân & Cách xử lý |
|---|---|
| `helm : The term 'helm' is not recognized` | Chưa cài Helm hoặc chưa mở lại terminal mới sau khi cài. Chạy `winget install Helm.Helm` rồi mở cửa sổ PowerShell mới. |
| `Get "http://localhost:8080/openapi/v2": connection refused` | Cụm Kubernetes chưa bật hoặc chưa có context. Bật Kubernetes (`Kubeadm`) trong Docker Desktop rồi kiểm tra `kubectl get nodes`. |
| Docker Desktop báo `Kubernetes failed to start` khi chọn `kind` | Chế độ `kind` trong Docker Desktop yêu cầu bật *Settings → General → Use containerd for pulling and storing images*. Cách nhanh hơn: chuyển sang chọn **`Kubeadm` (1 node)** → Create. |
| `set: Illegal option -o pipefail` khi build `spark.Dockerfile` | Đã được sửa về `set -eu;` tương thích `/bin/sh` (`dash`). Pull/dùng bản `spark.Dockerfile` hiện tại và build lại. |
| `Activate.ps1 cannot be loaded because running scripts is disabled` | Chạy `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` trong PowerShell. |
| Lỗi `Authentication failed` khi kết nối ClickHouse | Kiểm tra biến `CLICKHOUSE_USER=default` và `CLICKHOUSE_PASSWORD=gdelt_ch_pass` khớp giữa `.env`, `bootstrap.sh` và terminal đang chạy. |
| Pod bị treo `Pending (Insufficient cpu/memory)` trên laptop | Profile `small` cần ~`14.25 CPU / 32 GB RAM`. Tạo bản sao `config/resource_profiles/small.yaml`, giảm `executor.instances` / `mem_gb` cho khớp máy rồi chạy `python scripts/check_budget.py <profile>`. |
| Lỗi cổng `9000` khi chạy `init-clickhouse` từ máy host | Cổng `9000` trên localhost dành cho MinIO. Dùng `port-forward svc/clickhouse 8123:8123 19000:9000` với `$env:CLICKHOUSE_NATIVE_PORT="19000"`, hoặc chạy `Init ClickHouse Schema` trong Web Console (dùng HTTP `8123`). |

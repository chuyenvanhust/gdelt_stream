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
   > Sau khi cài bằng `winget`, **đóng cửa sổ PowerShell cũ và mở cửa sổ PowerShell mới** để Windows nạp lại `PATH`.
   > Nếu máy không có `winget`, tải trực tiếp bản chính thức `helm.exe` (không cần Admin, dùng được ngay):
   > ```powershell
   > $binDir = "$HOME\bin"; New-Item -ItemType Directory -Force -Path $binDir | Out-Null
   > Invoke-WebRequest -Uri "https://get.helm.sh/helm-v3.17.3-windows-amd64.zip" -OutFile "$env:TEMP\helm.zip"
   > Expand-Archive -Path "$env:TEMP\helm.zip" -DestinationPath "$env:TEMP\helm_extract" -Force
   > Copy-Item "$env:TEMP\helm_extract\windows-amd64\helm.exe" "$binDir\helm.exe" -Force
   > $env:PATH = "$binDir;$env:PATH"
   > [Environment]::SetEnvironmentVariable("Path", "$binDir;" + [Environment]::GetEnvironmentVariable("Path", "User"), "User")
   > ```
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
4. Chuyển đúng context và kiểm tra trong PowerShell:
   ```powershell
   kubectl config get-contexts
   kubectl config use-context docker-desktop
   kubectl get nodes
   ```
   Kết quả phải thấy node `docker-desktop` ở trạng thái **`Ready`**.

   > **Khuyến nghị cho máy chỉ 8 GB RAM:** Tạo file `C:\Users\<TenUser>\.wslconfig` để cấp tối đa 6 GB RAM + 4 GB swap cho WSL2 (rồi chạy `wsl --shutdown` và mở lại Docker Desktop):
   > ```ini
   > [wsl2]
   > memory=6GB
   > swap=4GB
   > ```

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

Mở file `.env` và **bắt buộc điền đầy đủ** cấu hình mặc định cho cụm Kubernetes (nếu để trống như `.env.example`, ClickHouse sẽ khởi động với mật khẩu rỗng và báo `403 Forbidden`):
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
# Kiểm tra ngân sách CPU/RAM theo profile (dùng laptop cho máy 8 GB RAM; small/medium cho cụm lớn)
python scripts/check_budget.py laptop

# Cài Strimzi Kafka, MinIO, Spark Operator, ClickHouse, Prometheus/Grafana, Serving API
& "C:\Program Files\Git\bin\bash.exe" scripts/bootstrap.sh

# (Máy 8 GB RAM) Tạm tắt CronJob compaction định kỳ để nhường ~1.5 GB RAM cho Spark Streaming
kubectl -n gdelt delete scheduledsparkapplication gdelt-maintenance --ignore-not-found

# Chờ pod ClickHouse sẵn sàng (1/1 Running) rồi mới chạy lệnh tạo schema bên dưới
kubectl -n gdelt rollout status deployment/clickhouse
kubectl -n gdelt get pods
```

Khởi tạo Database và toàn bộ bảng ClickHouse (bao gồm `gold_event_windows`, `baseline_slot`, `bursts`, `ops_*`, `ops_replay_clock`):
```powershell
Get-Content serving/clickhouse/001_schema.sql -Raw | kubectl -n gdelt exec -i svc/clickhouse -- clickhouse-client --user default --password gdelt_ch_pass --multiquery
```
*(Hoặc sau bước Port-Forward bên dưới, bạn có thể bấm trực tiếp nút **Init ClickHouse Schema** trong Web Console Live — server sẽ chạy DDL trực tiếp qua HTTP cổng `8123`.)*

### Bước 6: Mở Port-Forward từ Windows vào cụm K8s

Chạy 5 lệnh sau để mở tunnel ở các cửa sổ nền (cổng native ClickHouse ánh xạ sang **`19000`** để không đụng cổng `9000` của MinIO trên localhost; cổng `9090` cho Prometheus để các thí nghiệm tự gom CPU/RAM):

```powershell
# Đóng các port-forward cũ nếu còn kẹt cổng
Get-Process kubectl -ErrorAction SilentlyContinue | Stop-Process -Force

Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/clickhouse 8123:8123 19000:9000"
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/minio 9000:9000 9001:9001"
Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/gdelt-kafka-kafka-bootstrap 9092:9092"
Start-Process kubectl -ArgumentList "-n monitoring port-forward svc/monitoring-kube-prometheus-grafana 3001:80"
Start-Process kubectl -ArgumentList "-n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090"
Start-Sleep -Seconds 3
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
$env:PROMETHEUS_URL = "http://127.0.0.1:9090"
$env:RUN_ID = "live-run-01"

# 1. Tải dữ liệu GDELT 2.0 vào MinIO raw/ (7 ngày) & đo thống kê dataset cho báo cáo
python -m ingestion.gdelt_downloader --start 2025-01-01 --end 2025-01-08
python scripts/measure_dataset.py --sample 50 --out results/dataset_profile.json

# 2. Khởi tạo bảng Iceberg, Backfill Silver và tính Baseline 672 slot tuần
# (Chạy trong cụm K8s bằng image gdelt/spark:dev để có sẵn Java 17 + đủ JAR Iceberg/S3A/ClickHouse)
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh init-iceberg
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh backfill 2025-01-01 2025-01-08
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh baseline

# 3. Triển khai Spark Structured Streaming jobs (cấu hình tối ưu cho máy 8 GB RAM)
# Chạy nhánh cốt lõi (silver + gold_15m) để vừa khít RAM cùng Kafka/MinIO/ClickHouse:
$env:PROFILE = "laptop"
$env:JOBS = "silver gold_15m"
& "C:\Program Files\Git\bin\bash.exe" scripts/deploy_streaming.sh

# (Nếu muốn kiểm tra thêm cửa sổ 1h hoặc 24h trên máy 8 GB, đổi JOBS tương ứng:
#  $env:JOBS = "silver gold_1h"  hoặc  $env:JOBS = "silver gold_24h".
#  Nếu máy có >= 16 GB RAM, bỏ biến JOBS để chạy cả 5 job cùng lúc.)

# Kiểm tra trạng thái SparkApplication (kỳ vọng: RUNNING)
kubectl -n gdelt get sparkapplications
```

### Bước 8: Đẩy luồng dữ liệu, Demo Burst & Mở Web Console ở chế độ `Live`

> **Lưu ý trên Windows:** Strimzi Kafka listener nội bộ quảng bá DNS `*.gdelt.svc:9092` (máy host Windows không phân giải được), nên **hãy chạy `replay`, `burst`, `probe` bên trong cụm K8s** qua `scripts/run_in_cluster.sh` — chạy ổn định 100% và không cần port-forward Kafka.

Mở **Tab PowerShell 1** để chạy replay dữ liệu vào Kafka trong cụm K8s:
```powershell
# Tốc độ 900x = 1 file 15 phút mỗi giây (cập nhật tự động ops_replay_clock)
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh replay 900 2025-01-01T00:00:00Z 2025-01-08T00:00:00Z
```

Mở **Tab PowerShell 2** (chỉ cần biến ClickHouse trỏ về `127.0.0.1:8123`):
```powershell
$env:CLICKHOUSE_HOST = "127.0.0.1"
$env:CLICKHOUSE_PORT = "8123"
$env:CLICKHOUSE_USER = "default"
$env:CLICKHOUSE_PASSWORD = "gdelt_ch_pass"

# Khởi chạy Web Console Dashboard -> http://localhost:3000
npm run dev
```
Trên trình duyệt `http://localhost:3000`:
1. Bấm chuyển toggle ở góc trên bên phải từ **`Mock`** sang **`Live`**.
2. Vào tab **`Pipeline Runner`** → bấm **`Check`** để xác nhận `ClickHouse: 127.0.0.1:8123` màu xanh.
3. Mở **Tab PowerShell 3** để bơm sự kiện Burst giả lập đồng bộ với event-time của replay & đo độ trễ E2E canary:
   ```powershell
   # Bơm 800 sự kiện burst giả lập (Ukraine / CAMEO 190) đồng bộ event-time của replay
   & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh burst UP 190 800

   # Đo độ trễ E2E canary và ghi vào ClickHouse gdelt.ops_canary
   & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh probe 30 300
   ```
4. Xem thêm Grafana tại **`http://localhost:3001`** (import 2 file JSON trong `observability/grafana/dashboards/`).

---

## Phần C: Kiểm chứng chất lượng, Thí nghiệm (`exp1`–`exp4`) & Dọn dẹp

```powershell
# 1. Unit tests
python -m unittest -v tests/unit/test_core_logic.py
npm run test:ts

# 2. Kiểm tra mất/trùng dữ liệu & đối chiếu Streaming Gold vs Batch Gold (15m, 1h, 24h) trong cụm K8s
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-consistency
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-batch 15m
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-batch 1h
& "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-batch 24h

# 3. Chạy các thí nghiệm benchmark & fault tolerance
# (Các file exp1, exp2, exp4 đã cấu hình sẵn profile: laptop cho máy 8 GB RAM;
#  trên Windows, run_experiment.py & run_scenario.py tự dùng Git Bash, bật INIT_IN_CLUSTER=1
#  và tự chạy replay/probe/verify bên trong cụm K8s.)
python -m experiments.run_experiment experiments/specs/exp1_throughput.yaml
python -m experiments.run_experiment experiments/specs/exp2_window_size.yaml
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_gold15
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_driver_silver
python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_clickhouse

# Exp 3 (Scale-out 1 -> 2 -> 4 executors) yêu cầu profile medium (~24 CPU / 84 GB RAM),
# nên chạy trên cụm lab/cloud (hoặc chỉnh values: [1, 2] trên profile laptop nếu máy còn dư RAM):
# python -m experiments.run_experiment experiments/specs/exp3_scaleout.yaml

# Vẽ biểu đồ kết quả thí nghiệm -> results/<exp>/summary.png
python -m experiments.analysis.plot_results results/exp1_throughput/summary.csv
python -m experiments.analysis.plot_results results/exp2_window_size/summary.csv
# python -m experiments.analysis.plot_results results/exp3_scaleout/summary.csv

# 4. Dừng Spark streaming jobs (không mất dữ liệu)
kubectl -n gdelt delete sparkapplication --all

# 5. Reset sạch checkpoints + bảng động để chạy lại (GIỮ NGUYÊN MinIO raw/ và baseline/)
$env:INIT_IN_CLUSTER = "1"
& "C:\Program Files\Git\bin\bash.exe" scripts/reset_state.sh
```

> **Lưu ý cho máy 8 GB RAM vs cụm lớn**:
> - Trên laptop 8 GB RAM, chỉ nên chạy `PROFILE = "laptop"` và `JOBS = "silver gold_15m"` (tắt `gdelt-maintenance` ở Bước 5). Khi chạy `exp2_window_size.yaml`, script tự động chạy tuần tự từng cửa sổ (`15m` → `1h` → `24h`) nên vẫn vừa trên `laptop`.
> - Khi chạy `exp3_scaleout` (`profile: medium`) trên cụm lớn, hãy nâng giới hạn `ResourceQuota` trong `infra/k8s/00-namespace.yaml` lên tối thiểu `requests.cpu: "26"` và `requests.memory: 90Gi` rồi `kubectl apply -f infra/k8s/00-namespace.yaml`.

---

## Phần D: Xử lý lỗi thường gặp trên Windows

| Lỗi gặp phải | Nguyên nhân & Cách xử lý |
|---|---|
| `helm : The term 'helm' is not recognized` hoặc `winget` không có | Tải trực tiếp `helm.exe` vào `$HOME\bin` theo hướng dẫn Bước 1 (không cần `winget`), rồi chạy lại `bootstrap.sh`. |
| `Get "https://127.0.0.1:xxxxx/openapi/v2": connection refused` | `kubectl` đang trỏ nhầm context cũ hoặc Kubernetes chưa bật. Chạy `kubectl config use-context docker-desktop` và kiểm tra `kubectl get nodes`. |
| `Invoke-RestMethod ... (403) Forbidden` khi test ClickHouse | File `.env` bị để trống lúc chạy `bootstrap.sh` nên mật khẩu ClickHouse là rỗng. Điền đủ `.env`, chạy `kubectl -n gdelt create secret generic gdelt-secrets --from-env-file=.env --dry-run=client -o yaml \| kubectl apply -f -`, sau đó `kubectl -n gdelt rollout restart deployment/clickhouse deployment/serving-api` rồi mở lại `port-forward`. |
| `Invoke-RestMethod : Unable to connect to the remote server` | Tiến trình `kubectl port-forward` đã ngắt sau khi pod restart hoặc bị kẹt cổng cũ. Chạy `Get-Process kubectl -ErrorAction SilentlyContinue \| Stop-Process -Force` rồi chạy lại Bước 6. |
| `UnsupportedOperationException: getSubject is supported only if a security manager is allowed` | Máy Windows cài Java 23+ không tương thích với Spark 3.5.1 chạy local. Luôn chạy các job Spark (`init-iceberg`, `backfill`, `baseline`, `verify-*`) qua `scripts/run_in_cluster.sh` (dùng image `gdelt/spark:dev` có sẵn Java 17 và đủ JAR). |
| Docker Desktop báo `Kubernetes failed to start` khi chọn `kind` | Chế độ `kind` trong Docker Desktop yêu cầu bật *Settings → General → Use containerd for pulling and storing images*. Cách nhanh hơn: chuyển sang chọn **`Kubeadm` (1 node)** → Create. |
| `set: Illegal option -o pipefail` khi build `spark.Dockerfile` | Đã được sửa về `set -eu;` tương thích `/bin/sh` (`dash`). Pull/dùng bản `spark.Dockerfile` hiện tại và build lại. |
| `Activate.ps1 cannot be loaded because running scripts is disabled` | Chạy `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` trong PowerShell. |
| Lỗi `Authentication failed` khi kết nối ClickHouse | Kiểm tra biến `CLICKHOUSE_USER=default` và `CLICKHOUSE_PASSWORD=gdelt_ch_pass` khớp giữa `.env`, `bootstrap.sh` và terminal đang chạy. |
| Pod bị treo `Pending` / `SUBMITTED` (`Insufficient cpu/memory`) trên máy 8 GB RAM | Profile `small` cần tới `14.25 CPU / 32 GB RAM`. Hãy xóa các job cũ (`kubectl -n gdelt delete sparkapplication --all`), tắt `gdelt-maintenance`, rồi deploy lại bằng `$env:PROFILE = "laptop"` và `$env:JOBS = "silver gold_15m"`. |
| Lỗi cổng `9000` khi chạy `init-clickhouse` từ máy host | Cổng `9000` trên localhost dành cho MinIO. Dùng `port-forward svc/clickhouse 8123:8123 19000:9000` với `$env:CLICKHOUSE_NATIVE_PORT="19000"`, hoặc chạy `Init ClickHouse Schema` trong Web Console (dùng HTTP `8123`). |

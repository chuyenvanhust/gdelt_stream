# Báo cáo Kiểm định Đề tài 2 (BDSP 2026), Tóm tắt Toàn bộ Mã nguồn, Luồng Hệ thống & Hướng dẫn Chạy Chi tiết

> **Đối chiếu nguồn đề bài:** [BDSP_6_Project_Topics_2026.pdf](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/BDSP_6_Project_Topics_2026.pdf) — **Project 2: Global News Event Stream Analytics with GDELT** (Trọng tâm: *streaming, window processing, latency and processing semantics* — Mức độ: *Advanced*).  
> **Phạm vi kiểm định:** Đọc toàn bộ mã nguồn, cấu hình, manifest Kubernetes, bộ test, kết quả thực nghiệm (`results/`) và tài liệu hiện có trong thư mục `gdelt_stream/`.

---

## Mục lục

1. [Phần 1 — Kiểm định mức độ đáp ứng yêu cầu Đề tài 2](#phần-1--kiểm-định-mức-độ-đáp-ứng-yêu-cầu-đề-tài-2)
   - [1.1. Kết luận tổng quan](#11-kết-luận-tổng-quan)
   - [1.2. Bảng đối chiếu chi tiết theo từng hạng mục đề bài](#12-bảng-đối-chiếu-chi-tiết-theo-từng-hạng-mục-đề-bài)
   - [1.3. Các lỗ hổng & sai lệch cụ thể phát hiện khi đọc mã nguồn & kết quả](#13-các-lỗ-hổng--sai-lệch-cụ-thể-phát-hiện-khi-đọc-mã-nguồn--kết-quả)
   - [1.4. Khuyến nghị ưu tiên cần hoàn thiện trước khi nộp / bảo vệ](#14-khuyến-nghị-ưu-tiên-cần-hoàn-thiện-trước-khi-nộp--bảo-vệ)
2. [Phần 2 — Tóm tắt nội dung chi tiết từng file code theo thư mục](#phần-2--tóm-tắt-nội-dung-chi-tiết-từng-file-code-theo-thư-mục)
   - [2.1. Thư mục gốc (Root)](#21-thư-mục-gốc-root)
   - [2.2. `config/` — Cấu hình Pipeline & Hồ sơ tài nguyên](#22-config--cấu-hình-pipeline--hồ-sơ-tài-nguyên)
   - [2.3. `common/` — Thư viện dùng chung](#23-common--thư-viện-dùng-chung)
   - [2.4. `ingestion/` — Tầng thu thập, Replay & Tiêm Burst](#24-ingestion--tầng-thu-thập-replay--tiêm-burst)
   - [2.5. `storage/` — Quản trị Lakehouse Apache Iceberg](#25-storage--quản-trị-lakehouse-apache-iceberg)
   - [2.6. `streaming/` — Xử lý luồng Spark Structured Streaming](#26-streaming--xử-lý-luồng-spark-structured-streaming)
   - [2.7. `batch/` — Xử lý lô lịch sử & Baseline 672 slots](#27-batch--xử-lý-lô-lịch-sử--baseline-672-slots)
   - [2.8. `serving/` — Tầng phục vụ ClickHouse & FastAPI](#28-serving--tầng-phục-vụ-clickhouse--fastapi)
   - [2.9. `observability/` — Giám sát, Canary & Grafana](#29-observability--giám-sát-canary--grafana)
   - [2.10. `experiments/` — Điều phối Benchmark & Vẽ biểu đồ](#210-experiments--điều-phối-benchmark--vẽ-biểu-đồ)
   - [2.11. `chaos/` — Tiêm lỗi Chaos & Kiểm toán nhất quán](#211-chaos--tiêm-lỗi-chaos--kiểm-toán-nhất-quán)
   - [2.12. `scripts/` — Kịch bản triển khai & vận hành cụm](#212-scripts--kịch-bản-triển-khai--vận-hành-cụm)
   - [2.13. `infra/` — Dockerfiles & Manifests Kubernetes](#213-infra--dockerfiles--manifests-kubernetes)
   - [2.14. `src/` — Giao diện Web Console (React + TypeScript)](#214-src--giao-diện-web-console-react--typescript)
   - [2.15. `tests/` — Kiểm thử đơn vị & Kiểm thử đúng đắn](#215-tests--kiểm-thử-đơn-vị--kiểm-thử-đúng-đắn)
   - [2.16. `results/` và `docs/` — Dữ liệu thực nghiệm & Tài liệu hiện có](#216-results-và-docs--dữ-liệu-thực-nghiệm--tài-liệu-hiện-có)
3. [Phần 3 — Kiến trúc & Luồng hoạt động của dự án](#phần-3--kiến-trúc--luồng-hoạt-động-của-dự-án)
   - [3.1. Sơ đồ luồng dữ liệu End-to-End](#31-sơ-đồ-luồng-dữ-liệu-end-to-end)
   - [3.2. Chi tiết 5 luồng nghiệp vụ & vận hành chính](#32-chi-tiết-5-luồng-nghiệp-vụ--vận-hành-chính)
   - [3.3. Cơ chế đảm bảo Effectively-Once & Bất biến kỹ thuật](#33-cơ-chế-đảm-bảo-effectively-once--bất-biến-kỹ-thuật)
4. [Phần 4 — Hướng dẫn chi tiết Cài đặt Thư viện & Chạy Dự án](#phần-4--hướng-dẫn-chi-tiết-cài-đặt-thư-viện--chạy-dự-án)
   - [4.1. Công cụ hệ thống & Thư viện cần cài đặt (kèm giải thích vai trò)](#41-công-cụ-hệ-thống--thư-viện-cần-cài-đặt-kèm-giải-thích-vai-trò)
   - [4.2. Phân biệt môi trường Shell (PowerShell vs Git Bash vs K8s Pod)](#42-phân-biệt-môi-trường-shell-powershell-vs-git-bash-vs-k8s-pod)
   - [4.3. Luồng A — Chạy nhanh chế độ Mock & Kiểm thử Offline](#43-luồng-a--chạy-nhanh-chế-độ-mock--kiểm-thử-offline)
   - [4.4. Luồng B — Triển khai Full Stack chế độ Live trên Kubernetes](#44-luồng-b--triển-khai-full-stack-chế-độ-live-trên-kubernetes)
   - [4.5. Luồng C — Kiểm chứng tính đúng đắn & Chạy 4 Thí nghiệm (Exp 1–4)](#45-luồng-c--kiểm-chứng-tính-đúng-đắn--chạy-4-thí-nghiệm-exp-14)
   - [4.6. Luồng D — Dừng hệ thống & Reset trạng thái an toàn](#46-luồng-d--dừng-hệ-thống--reset-trạng-thái-an-toàn)

---

## Phần 1 — Kiểm định mức độ đáp ứng yêu cầu Đề tài 2

### 1.1. Kết luận tổng quan

- **Về mặt kiến trúc và mã nguồn (`Code & Infrastructure`): Đạt ~95% yêu cầu Đề tài 2.** Toàn bộ pipeline phân tán trên Kubernetes theo đúng kiến trúc tham chiếu (`GDELT 2.0 → Downloader/Poller/Replay → Kafka → Spark Structured Streaming → Iceberg v2 → ClickHouse → FastAPI / Grafana / Web Console`) đã được cài đặt hoàn chỉnh, bài bản, có 4 ADR giải trình kiến trúc, chia tách rõ Medallion + DLQ + 3 cửa sổ trượt (`15m/1h/24h`), đảm bảo chuỗi *effectively-once* 4 tầng, và vượt qua `23/23` unit test Python (`tests/unit/test_core_logic.py`) cùng kiểm định ngân sách tài nguyên ở cả 3 profile (`laptop`, `small`, `medium`).
- **Về mặt dữ liệu thực nghiệm & bằng chứng chạy thật (`Empirical Results & Deliverables`): Mới đạt ~65–70%, còn một số lỗ hổng quan trọng** do nhóm mới chạy thử nghiệm trên máy laptop 8 GB RAM (`profile: laptop`, 1 node, chỉ chạy 2 job `silver + gold_15m`):
  1. **Thiếu hoàn toàn kết quả Exp 3 (Scale-out)** — không có thư mục `results/exp3_scaleout/`.
  2. **Kết quả Exp 1 và Exp 2 có điểm bị lỗi/rỗng**: Exp 1 bị `0 rps` ở mức `1000` và `2000 eps` (tạo hố sụt trong `summary.png`), chưa thấy `kafka_lag_slope > 0`; Exp 2 bị rỗng toàn bộ cột `e2e_p50/p95/p99_ms` (biểu đồ thứ 3 trong `summary.png` trắng trơn).
  3. **Exp 4 (Chaos) không bật job `bronze`** nên số liệu `offset_gaps(loss)=0` thực chất là đo trên bảng Bronze rỗng; `recovery_time` bị `null` ở 2 kịch bản và `0.40s` (nhiễu batch đang chạy dở) ở `kill_driver_silver`; chưa chạy `kill_kafka_broker` (do Kafka chỉ chạy 1 replica).
  4. **Dữ liệu mới tải 7 ngày (`0.258 GB` TSV, `~640k` dòng)** nên baseline 672 weekly slots chỉ có `n_obs = 1` tuần (`std_events = 0`).

---

### 1.2. Bảng đối chiếu chi tiết theo từng hạng mục đề bài

#### A. Yêu cầu chung cho tất cả đề tài (Trang 2 & Trang 4 PDF)

| Hạng mục đề bài | Mức độ đáp ứng | Bằng chứng trong mã nguồn / kết quả | Ghi chú / Điểm cần lưu ý |
|---|---|---|---|
| Hệ thống Big Data phân tán End-to-End 7 tầng | **ĐẠT** | `ingestion/` → `infra/k8s/kafka/` → `infra/k8s/minio/` → `storage/` (Iceberg) → `streaming/` + `batch/` (Spark) → `serving/` (ClickHouse + FastAPI) → `observability/grafana/` + `src/` | Kiến trúc khớp hoàn toàn sơ đồ tham chiếu. |
| Triển khai trên Kubernetes hoặc Cloud (không chỉ Docker Compose) | **ĐẠT (Code)** / **Cần lưu ý (Run)** | `infra/k8s/*`, `scripts/bootstrap.sh`, `scripts/render_spark_app.py`, Strimzi + Kubeflow Spark Operator | Manifest chuẩn K8s, nhưng các thực nghiệm trong `results/` mới chạy trên 1 node Docker Desktop K8s. |
| Dung lượng khuyến nghị 20–100 GB (hoặc nhỏ hơn nếu velocity/độ phức tạp đủ lớn) | **ĐẠT MỘT PHẦN** | `results/dataset_profile.json`: `671` file (7 ngày) = `41.81 MB` zip / `0.258 GB` TSV / `639,758` dòng | Dùng replay tốc độ cao (`4000 eps`) để biện minh theo *velocity*, nhưng 7 ngày là quá ngắn so với `baseline_lookback_days: 28` trong `pipeline.yaml`. |
| Giải trình quyết định kiến trúc (ADRs) | **ĐẠT TỐT** | `docs/adr/0001..0004.md`, `docs/architecture.md`, `docs/data_model.md` | Có bảng so sánh định lượng giữa các lựa chọn thay thế (Kafka vs Redpanda/Pulsar, Spark vs Flink, Iceberg vs Delta/Hudi, ClickHouse vs Druid/Pinot). |
| Deliverables chung (Repo, K8s config, Diagram, Data quality, Setup guide, Demo, Dashboard, Experiment logs, Report, Slides) | **ĐẠT MỘT PHẦN** | Có đủ mã nguồn, `RUN_GUIDE.md`, `LIVE_SETUP_GUIDE.md`, `docs/BDSP_Project2_GDELT_Report.docx`, `docs/presentation_script_full.md` | File Word report còn placeholder tên SV/MSSV, tham chiếu `docs/diagrams/*.drawio` không có trong repo; `docs/evaluation_checklist.md` chưa tick; thiếu kết quả Exp 3. |

#### B. Yêu cầu tối thiểu của Đề tài 2 (Trang 5 PDF)

| # | Yêu cầu Đề tài 2 | Trạng thái | Tệp thực hiện chính | Đánh giá chi tiết |
|---|---|---|---|---|
| 1 | Tự động tải GDELT 2.0 & đẩy vào Kafka | **ĐẠT ĐẦY ĐỦ** | `ingestion/gdelt_downloader.py`, `ingestion/live_poller.py`, `ingestion/replay_producer.py`, `ingestion/kafka_common.py` | Đủ cả 2 chế độ **Live** (poll 15m) và **Replay** (`--speedup`, `TokenBucket --max-rate`, cập nhật `ops_replay_clock`), kiểm tra MD5, 2 vòng retry + `_dead_letter/`, `acks=all`, `enable.idempotence=true`, `key=GLOBALEVENTID`. |
| 2 | Lưu trữ Raw bất biến + Silver chuẩn hóa + Gold tổng hợp | **ĐẠT ĐẦY ĐỦ** | `storage/init_iceberg.py`, `storage/maintenance.py`, `storage/reset_storage.py`, `streaming/transforms.py` | Raw `.zip` bất biến trên MinIO; Iceberg v2 Bronze (`days(kafka_ts)`), Silver 61 cột dedup + Silver DLQ độc lập (`days(event_ts)`), 3 bảng Gold tách riêng (`event_windows_{15m,1h,24h}`) tránh tranh chấp S3A HadoopCatalog, và Baseline cách ly tại `warehouse/baseline/`. |
| 3 | Xử lý luồng bằng Spark Structured Streaming / Flink với nhiều cửa sổ thời gian | **ĐẠT ĐẦY ĐỦ** | `streaming/bronze_job.py`, `streaming/silver_job.py`, `streaming/gold_job.py`, `common/spark.py` | 5 job tách biệt (Bronze, Silver, Gold `15m/5m`, `1h/15m`, `24h/1h`), RocksDB State Store + changelog checkpointing, `DATEADDED` UTC event-time, watermark 30m, `dropDuplicatesWithinWatermark`, `update` mode + `foreachBatch`. |
| 4 | Lưu trữ phân tích lịch sử & tầng truy vấn cận thời gian thực | **ĐẠT ĐẦY ĐỦ** | `serving/clickhouse/001_schema.sql`, `serving/clickhouse/queries.sql`, `serving/api/main.py`, `batch/backfill_job.py`, `batch/baseline_job.py` | Iceberg lưu lịch sử đầy đủ + compaction định kỳ; ClickHouse `ReplacingMergeTree(version)` + `FINAL` + `TTL 60 ngày` theo `sunk_at` + `EXCHANGE TABLES` cho baseline; FastAPI 6 endpoint REST. |
| 5 | Dashboard Live/Replay, đo độ trễ E2E, kiểm thử chịu lỗi & phục hồi | **CODE ĐẠT / SỐ LIỆU CÒN THIẾU** | `server.ts`, `src/`, `observability/grafana/dashboards/*.json`, `observability/latency_probe.py`, `chaos/*` | Có cả 2 Grafana dashboard và Web Console (`Mock`/`Live`). Tuy nhiên số liệu đo độ trễ canary E2E trong `results/exp1` và `results/exp2` bị rỗng ở nhiều điểm chạy. |

#### C. Phân tích bắt buộc — Mandatory Analytics (Trang 5 PDF)

| Yêu cầu phân tích | Trạng thái | Cách cài đặt | Ghi chú |
|---|---|---|---|
| Đếm sự kiện theo quốc gia/thời gian & phân bố loại sự kiện | **ĐẠT** | `events_by_country_15m`, `category_distribution_1h` (lọc cửa sổ không chồng lấp `toMinute=0`, trung bình trọng số) | Có trong `queries.sql`, FastAPI `/categories`, Grafana Panel 1 & 3, Web Console `/api/categories`. |
| Top chủ đề/thực thể nổi bật & xu hướng chú ý truyền thông | **ĐẠT MỘT PHẦN** | `media_attention_trend` (mentions, articles, tone); chủ đề mô hình hóa qua CAMEO `(country, event_root, event_code)` | **Lưu ý:** Không ingest GKG (themes) và không tổng hợp `Actor1Name`/`Actor2Name` (entities) lên tầng Gold/ClickHouse (chỉ giữ ở Iceberg Silver). Nhóm đã giải trình cắt phạm vi trong `docs/data_model.md`, nhưng giảng viên có thể hỏi sâu về phần **entities**. |
| Mức độ tập trung địa lý & góc nhìn trượt `15m`, `1h`, `24h` | **ĐẠT TỐT** | `geo_concentration` (tỷ trọng + chỉ số **HHI**), `rolling_views` cho `15m`/`1h`/`24h` | Đầy đủ cả ở SQL, FastAPI, Grafana và Web Console. Lưu ý GDELT dùng mã quốc gia **FIPS 10-4** (không phải ISO-3166). |
| Phát hiện bùng nổ (Burst detection) so với baseline lịch sử | **ĐẠT TỐT** | `batch/baseline_job.py` (672 weekly slots, chống zero-omission) + `streaming/burst.py` (`Z = (events - μ) / max(σ, √μ, 1)`, `Z >= 3.0 & events >= 20`) | Công thức thống kê chặt chẽ, xử lý tốt cold-start và zero-omission bias; đồng bộ toán học 3 nơi (Spark, ClickHouse, TypeScript). |
| Hàm bắt buộc: *Chủ đề nào tăng mạnh nhất trong cửa sổ mới nhất so với lịch sử?* | **ĐẠT ĐẦY ĐỦ** | `top_rising_topics` (`serving/clickhouse/queries.sql`), `GET /top-rising` (`serving/api/main.py`), `/api/top-rising` (`server.ts`), bảng chính Web Console & Grafana Panel 2 | Ưu tiên cửa sổ hoàn chỉnh mới nhất (`window_end <= max(window_start)`), trả về `z_score`, `ratio`, `abs_increase`, `baseline_mean`. |

#### D. Thực nghiệm hệ thống — System Experiments (Trang 5 PDF, chiếm 25% điểm)

| Thí nghiệm | Yêu cầu đề bài | Trạng thái Code | Trạng thái Kết quả (`results/`) | Phân tích thực tế |
|---|---|---|---|---|
| **Exp 1: Throughput** | Tăng tốc độ replay; đo records/s, processing rate, Kafka lag, CPU/RAM | **ĐẠT** (`exp1_throughput.yaml`, `run_experiment.py`, `collect.py`) | **CẦN CHẠY LẠI** (`results/exp1_throughput/summary.csv`) | Điểm `1000` và `2000 eps` bị `0.0 rps` & `kafka_lag_max = -1` (hố sụt trong `summary.png`); `kafka_lag_max = 0` ở các điểm còn lại; thiếu `e2e_p50/p95/p99_ms` ở 3/5 mức và `sink_p50/p95_ms` ở 5/5 mức. |
| **Exp 2: Window size** | So sánh cửa sổ ngắn/trung/dài (`15m`, `1h`, `24h`), định lượng trade-off latency/resource | **ĐẠT** (`exp2_window_size.yaml` + `extra_sweep: slide_minutes`) | **CẦN BỔ SUNG** (`results/exp2_window_size/summary.csv`) | Đo được `state_rows`, `state_bytes`, `trigger_ms_p95`, CPU/RAM, **nhưng toàn bộ `e2e_p50/p95/p99_ms` bị rỗng** (cột biểu đồ 3 trong `summary.png` trắng trơn). Khoảng đo 120s ở 500 eps chưa đủ dài để cửa sổ `24h` phủ kín 24h event-time. |
| **Exp 3: Scale-out** | Chạy cùng workload với số lượng worker khác nhau (`1 → 2 → 4`) | **ĐẠT** (`exp3_scaleout.yaml`, tính `speedup` & `efficiency`) | **THIẾU HOÀN TOÀN** (không có `results/exp3_scaleout/`) | Chưa có dữ liệu thực nghiệm nào do spec gắn `profile: medium` (~24 CPU / 84 GB RAM). |
| **Exp 4: Failure / Chaos** | Giết worker/consumer; kiểm tra mất/trùng, khôi phục checkpoint, offsets, thời gian phục hồi, thảo luận semantics | **ĐẠT TỐT** (`exp4_failure.yaml`, `chaos/*`, `verify_stream_vs_batch.py`) | **CÓ LỖI PHƯƠNG PHÁP ĐO** (`results/exp4_failure/*.json`) | Đã chạy 4/5 kịch bản, xác nhận `silver_dup_ids=0`, `gold_dup_keys=0`, `Iceberg==ClickHouse (diff=0)`, `stream_vs_batch_15m=PASS`. **Nhưng:** không bật job `bronze` (nên `offset_gaps=0` đo trên bảng rỗng), `recovery_time` bị `null` ở 2 kịch bản và `0.40s` (nhiễu) ở `kill_driver_silver`, chưa chạy `kill_kafka_broker`. |

---

### 1.3. Các lỗ hổng & sai lệch cụ thể phát hiện khi đọc mã nguồn & kết quả

1. **Thiếu kết quả thực nghiệm Exp 3 (`results/exp3_scaleout/`)**: Đây là điểm trừ lớn nhất đối với tiêu chí *Throughput & Scalability Experiments (15%)*.
2. **Exp 4 không chạy `bronze` (`experiments/specs/exp4_failure.yaml` dòng 4: `jobs: [silver, gold_15m]`)**: Khi `chaos/verify_consistency.py` kiểm toán bảng `gdelt.bronze.events_raw` vốn đang có `0` dòng, các chỉ số `offset_gaps(loss)`, `bronze_dup_offsets`, `true_unaccounted_bronze_offsets` mặc nhiên bằng `0` mà không kiểm tra được mất/trùng offset Kafka.
3. **Đo `recovery_time` trong Exp 4 chưa chính xác**:
   - `kill_driver_silver` trả về `0.40s` vì batch đang chạy trước thời điểm `t_kill` kịp ghi log vào `ops_stream_progress` ngay sau `t_kill`, không phải thời gian restart pod + restore checkpoint S3A thực sự.
   - `kill_executor_gold15` và `kill_clickhouse` trả về `null` (không ghi nhận được mốc batch đầu tiên sau kill trong bảng `ops_stream_progress`).
4. **Dữ liệu Exp 1 và Exp 2 chưa sạch để đưa thẳng vào báo cáo**:
   - `results/exp1_throughput/summary.png` có đoạn đứt gãy về `0` tại `1000` và `2000 eps`.
   - `results/exp2_window_size/summary.png` có panel phải (`E2E latency p95`) trống hoàn toàn do `ops_canary` không ghi kịp mẫu nào trong 120s.
5. **Sai lệch nhỏ giữa mã nguồn và tài liệu / UI**:
   - **Web Console Pipeline Runner thiếu option `laptop`**: `src/lib/pipelineTopology.ts` khai báo `ALLOWED_PROFILES = ['laptop', 'small', 'medium']`, nhưng dropdown của `check-budget` và `deploy-streaming` chỉ hiển thị `small` và `medium`.
   - **Web Console Live Runner trên Windows**: `server.ts:buildAllowListedCommand()` chạy trực tiếp `python -m ...` và `spark-submit` trên máy host (dễ vấp lỗi Java 23+ và không phân giải được DNS Kafka nội bộ `*.gdelt.svc`), thay vì gọi qua `scripts/run_in_cluster.sh`.
   - **`storage/reset_storage.py` dòng 29**: Chỉ chặn cứng tiền tố `raw` (`if norm.startswith("raw"):`), chưa chặn cứng `warehouse/baseline` nếu người dùng truyền thủ công qua `--prefixes` (dù mặc định đã bảo toàn nó).
   - **Mã Canary không đồng nhất**: `observability/latency_probe.py` dùng `CANARY_CODE = "999"`, trong khi `src/components/PipelineFlowView.tsx` và `docs/e2e_commands_architecture_guide.md` ghi `ZZ / 010`.
   - **`infra/docker/spark.Dockerfile`**: Dòng 4 cài `clickhouse-connect` bản mới nhất rồi dòng 24 lại cài đè `clickhouse-connect==0.7.19` (bị thừa 1 lần cài ở dòng 4).
   - **Tài liệu hiện có bị lệch**: `docs/BDSP_Project2_GDELT_Report.docx` còn placeholder tên sinh viên, tham chiếu `docs/diagrams/*.drawio` không tồn tại, và ghi cụm 3 node `kind v1.31.2` khác với kết quả chạy trên 1 node `Docker Desktop Kubeadm v1.36.1`; `docs/e2e_commands_architecture_guide.md` và `docs/presentation_script_full.md` chứa các liên kết tệp trỏ về ổ `C:\Users\trumx\...`.

---

### 1.4. Khuyến nghị ưu tiên cần hoàn thiện trước khi nộp / bảo vệ

1. **Bổ sung Exp 3 (Scale-out)**: Nếu có máy/cloud ≥ 16 GB RAM, chạy `exp3_scaleout.yaml` với ít nhất `[1, 2]` (hoặc `[1, 2, 4]`) executors để có file `results/exp3_scaleout/summary.csv` và `summary.png` thật.
2. **Chạy lại Exp 1 và Exp 2**:
   - Đảm bảo `reset_state.sh` đợi `KafkaTopic` Ready (code đã sửa sẵn) để chạy lại Exp 1 sạch không còn 2 điểm `0 rps` tại `1000`/`2000 eps`, và đẩy mức tải đủ cao để thấy rõ `kafka_lag_slope > 0`.
   - Tăng `measure_s` lên `300s` (hoặc giảm `latency_probe --interval 15`) để Exp 1 và Exp 2 thu được mẫu canary `e2e_p50/p95_ms` đầy đủ trên biểu đồ.
3. **Củng cố Exp 4**:
   - Nếu đủ RAM, thêm `bronze` vào `exp4_failure.yaml` (`jobs: [bronze, silver, gold_15m]`) để kiểm toán `offset_gaps(loss)` thực sự có ý nghĩa.
   - Bỏ qua các batch có timestamp trong vòng ~5s sau `t_kill` hoặc kiểm tra mốc pod mới Ready trước khi đo `time_to_first_batch_s` để tránh số ảo `0.40s` ở `kill_driver_silver`.
4. **Tải đủ 28 ngày dữ liệu GDELT** (`--start 2025-01-01 --end 2025-01-29`, chỉ ~170 MB zip / ~1 GB TSV) để `batch/baseline_job.py` có `n_obs = 4` tuần thật và tính được `std_events > 0`.
5. **Dọn dẹp tài liệu**: Điền tên SV/MSSV vào `docs/BDSP_Project2_GDELT_Report.docx`, bổ sung sơ đồ hoặc sửa tham chiếu `docs/diagrams/*.drawio`, cập nhật `docs/evaluation_checklist.md`.

---

## Phần 2 — Tóm tắt nội dung chi tiết từng file code theo thư mục

### 2.1. Thư mục gốc (Root)

| File | Vai trò & Nội dung chính |
|---|---|
| [Makefile](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/Makefile) | Tập hợp các lệnh tắt chuẩn hóa toàn bộ vòng đời dự án (dùng trên Linux/macOS/WSL2 có `make`): `check-budget`, `bootstrap`, `init-clickhouse`, `init-iceberg`, `deploy-streaming`, `stop-streaming`, `download`, `backfill`, `baseline`, `replay`, `burst`, `probe`, `exp1`–`exp4`, `verify`, `test`, `plots`, `todos`. |
| [requirements.txt](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/requirements.txt) | Danh sách 11 thư viện Python cho máy host và Docker image `gdelt/python:dev` (`pyspark==3.5.1`, `confluent-kafka`, `boto3`, `requests`, `pyyaml`, `clickhouse-connect`, `fastapi`, `uvicorn`, `pandas`, `matplotlib`, `pytest`). |
| [package.json](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/package.json) | Cấu hình dự án Node.js cho Web Console Dashboard (`npm run dev`, `build`, `start`, `lint`, `test:ts`) cùng danh sách thư viện React 19, Express 4, Tailwind CSS 4, Vite 6, TypeScript 5.8. |
| [server.ts](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/server.ts) | Backend Express (cổng `3000`, 1.538 dòng) nhúng Vite dev middleware. Cung cấp toàn bộ REST API (`/api/top-rising`, `/api/bursts`, `/api/geo-concentration`, `/api/rolling`, `/api/categories`, `/api/country/:country`, `/api/inject-burst`, `/api/pipeline/*`, `/api/config`, `/api/docs`, `/api/mode-status`) hỗ trợ cả 2 chế độ **Mock** (dữ liệu trong RAM) và **Live** (truy vấn trực tiếp ClickHouse HTTP `8123` + chạy lệnh an toàn theo allow-list trên hệ thống). Tự nạp `.env`, bỏ qua WindowsApps stub và chạy `init-clickhouse` qua HTTP `8123`. |
| [.env.example](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/.env.example) | Mẫu biến môi trường kết nối ClickHouse, MinIO S3, Prometheus và `RUN_ID` (mặc định dùng DNS nội bộ cụm Kubernetes). |
| [index.html](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/index.html) | Trang HTML gốc của Web Console React SPA (nạp font `DM Sans`, `Plus Jakarta Sans`, `IBM Plex Mono` và mount `/src/main.tsx`). |
| [vite.config.ts](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/vite.config.ts) | Cấu hình Vite (plugin React + Tailwind v4, lắng nghe `0.0.0.0:3000`, hỗ trợ tắt HMR qua `DISABLE_HMR`). |
| [tsconfig.json](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/tsconfig.json) | Cấu hình trình biên dịch TypeScript (`strict: true`, `ES2022`, `react-jsx`, `noEmit: true`) cho `src/`, `server.ts`, `vite.config.ts`. |
| [.dockerignore](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/.dockerignore) | Loại trừ `.git/`, `.venv/`, `node_modules/`, `results/`, `src/`, `server.ts`... khỏi context build Docker để giảm dung lượng image Python/Spark. |
| [.gitignore](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/.gitignore) | Bỏ qua file tạm, `.env`, `.venv/`, `node_modules/`, chỉ giữ lại các file kết quả tổng hợp (`dataset_profile.json`, `exp1/2 summary.csv|png`, `exp4/*.json`) trong `results/`. |
| [.gitattributes](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/.gitattributes) | Ép toàn bộ file `*.sh` dùng chuẩn xuống dòng `LF` để không lỗi khi chạy trên Linux/Container từ máy Windows. |
| [metadata.json](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/metadata.json) | Siêu dữ liệu mô tả ngắn gọn ứng dụng Web Console. |
| [README.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/README.md) | Tài liệu tổng quan dự án, ánh xạ thư mục ↔ tiêu chí chấm điểm và hướng dẫn khởi động nhanh. |
| [TUNING.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/TUNING.md) | Cẩm nang tinh chỉnh hiệu năng (CPU/RAM split, E2E lag, throughput, state store, storage compaction và vòng lặp tuning). |
| [RUN_GUIDE.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/RUN_GUIDE.md) | Hướng dẫn chạy chi tiết trên Windows PowerShell (cả Mock, Live K8s, Experiments và xử lý lỗi Windows). |
| [LIVE_SETUP_GUIDE.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/LIVE_SETUP_GUIDE.md) | Hướng dẫn triển khai Live trên Linux/macOS/WSL2 dùng `make`. |
| [DASHBOARD_README.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/DASHBOARD_README.md) | Tài liệu mô tả các màn hình Web Console và 2 Grafana dashboard. |
| [AGENTS.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/AGENTS.md) | Tài liệu kỹ thuật tóm lược kiến trúc, danh mục bảng, 11 bất biến quan trọng không được phá vỡ và lệnh kiểm thử cho kỹ sư / AI agent. |

---

### 2.2. `config/` — Cấu hình Pipeline & Hồ sơ tài nguyên

| File | Vai trò & Nội dung chính |
|---|---|
| [config/pipeline.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/config/pipeline.yaml) | **Cấu hình trung tâm duy nhất** cho toàn bộ pipeline: Kafka (`bootstrap`, topic `gdelt.events.raw` 6 partitions, `acks=all`, `enable_idempotence=true`, `lz4`, `linger_ms=50`), Ingestion (`gdelt_base_url`, `kinds: [export]`, `download_workers=8`, `raw_prefix`, tham số replay), Storage (`warehouse`, `checkpoint_root`, `target_file_size_mb=128`), Spark (`shuffle_partitions=12`, `state_store=rocksdb`, triggers `10s/10s/15s`, watermarks `30 minutes`, `dims`, `iceberg_merge=true`, 3 cửa sổ `15m/5m`, `1h/15m`, `24h/1h`), Burst (`baseline_lookback_days=28`, `z_threshold=3.0`, `min_events=20`, `slot_minutes=15`), ClickHouse JDBC và Observability. Hỗ trợ ghi đè linh hoạt bằng biến môi trường `PIPELINE__a__b=val`. |
| [config/overrides/example_scaleout.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/config/overrides/example_scaleout.yaml) | File ví dụ minh họa cách ghi đè một tham số cục bộ (`spark.silver.trigger: "5 seconds"`) thông qua biến `PIPELINE_OVERRIDES`. |
| [config/resource_profiles/laptop.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/config/resource_profiles/laptop.yaml) | Hồ sơ tài nguyên thu gọn cho máy cá nhân / Docker Desktop K8s (`12 CPU / 13 GB`, `10% headroom`, tổng cấp phát `4.65 CPU / 10.5 GB`). Mỗi job Spark dùng `0.25 core / 0.5 GB` driver và `1 × (0.25 core / 0.5+0.25 GB)` executor. |
| [config/resource_profiles/small.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/config/resource_profiles/small.yaml) | Hồ sơ chuẩn cho cụm nhỏ (`20 CPU / 48 GB`, `20% headroom`, tổng `14.25/16.0 CPU`, `32.0/38.4 GB`). Mỗi job Spark 1 executor (`1 core`, `2 GB + 0.5 GB overhead`, riêng `gold_24h` được cấp `3 GB` vì state lớn). |
| [config/resource_profiles/medium.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/config/resource_profiles/medium.yaml) | Hồ sơ cho cụm trung bình và thí nghiệm scale-out Exp 3 (`32 CPU / 112 GB`, `20% headroom`, tổng `23.50/25.6 CPU`, `81.0/89.6 GB`), mặc định 2 executor/job (`4 GB`, riêng `gold_24h` `6 GB`). |

---

### 2.3. `common/` — Thư viện dùng chung

> *Bất biến kiến trúc:* Thư mục `common/` được copy vào cả `spark.Dockerfile` và `python.Dockerfile`, tuyệt đối không import `ingestion.*` để giữ độc lập image Spark.

| File | Vai trò & Nội dung chính |
|---|---|
| [common/config.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/common/config.py) | Hàm `load()` đọc `config/pipeline.yaml`, hợp nhất đệ quy (`_merge`) với `PIPELINE_OVERRIDES` (nếu có) và các biến môi trường tiền tố `PIPELINE__<k1>__<k2>`. Cung cấp hàm `env(name, default)` đọc biến môi trường bắt buộc. |
| [common/schemas.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/common/schemas.py) | Định nghĩa lược đồ chuẩn GDELT 2.0: `EVENT_COLUMNS` (61 cột, có `assert len == 61`), `MENTION_COLUMNS` (16 cột cho nhánh mở rộng tùy chọn) và hằng số `SYNTHETIC_ID_BASE = 9_000_000_000_000` (dải ID dành riêng cho burst & canary không va chạm dữ liệu thật). |
| [common/s3.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/common/s3.py) | Tiện ích thao tác MinIO/S3 qua `boto3`: `s3()` (pool 64 kết nối, retry 5 lần), `ensure_bucket()` (tạo bucket idempotent), `exists()` (`head_object`), `parse_utc_iso()` (chuẩn hóa chuỗi ngày giờ sang `datetime` UTC), và `list_raw()` (liệt kê và sắp xếp các file `.export.CSV.zip` theo timestamp trong `[start, end)`). |
| [common/spark.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/common/spark.py) | Factory `build_spark(app, extra)` tạo `SparkSession` chuẩn dùng chung cho mọi job: đặt `timeZone=UTC`, kích hoạt `IcebergSparkSessionExtensions` + `HadoopCatalog` (`gdelt`) trên MinIO S3A, bật `RocksDBStateStoreProvider` + `changelogCheckpointing`, bật Prometheus servlet (`/metrics/prometheus`), và tôn trọng `SHUFFLE_PARTITIONS` từ env/SparkConf trước khi lấy mặc định từ `pipeline.yaml`. |
| [common/tables.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/common/tables.py) | Nơi khai báo duy nhất tên các bảng Iceberg (`BRONZE`, `SILVER`, `SILVER_DLQ`, `BASELINE`, hàm `gold_table(win_len)` trả về `gdelt.gold.event_windows_{15m,1h,24h}`) và đường dẫn checkpoint `checkpoint(name)`. |
| [common/kafka_source.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/common/kafka_source.py) | Hàm `read_kafka(spark, job, topic_key)` đọc luồng từ Kafka với `startingOffsets=earliest`, `failOnDataLoss=true`, `includeHeaders=true`, `maxOffsetsPerTrigger`, trích xuất sẵn các cột chuẩn: `event_key`, `raw_line`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_ts`, cùng 2 header `produced_at_ms` và `source_file`. |
| [common/clickhouse.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/common/clickhouse.py) | Cung cấp `client()` (kết nối ClickHouse HTTP qua `clickhouse-connect`) và `jdbc_write(df, table)` (ghi song song từ các Spark executor vào ClickHouse qua `ClickHouseDriver` JDBC, repartition theo `jdbc_num_partitions` và gom lô `jdbc_batch_size`). |

---

### 2.4. `ingestion/` — Tầng thu thập, Replay & Tiêm Burst

| File | Vai trò & Nội dung chính |
|---|---|
| [ingestion/kafka_common.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/ingestion/kafka_common.py) | Tạo Kafka Producer (`make_producer`) với `acks=all`, `enable.idempotence=true`, nén `lz4`, buffer 1 triệu bản tin. Hàm `send_line()` tách cột đầu (`GLOBALEVENTID`) làm partition key, đính header `produced_at_ms` & `source_file`, và xử lý backpressure (`BufferError` → `poll(0.1)`). |
| [ingestion/gdelt_downloader.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/ingestion/gdelt_downloader.py) | Trình tải hàng loạt dữ liệu lịch sử: đọc `masterfilelist.txt` của GDELT 2.0, lọc các file `.export.CSV.zip` trong `[--start, --end)`, tải đa luồng (`ThreadPoolExecutor`), bỏ qua file đã tồn tại (bất biến/idempotent), xác thực **MD5**, retry 3 lần với exponential backoff + vòng retry thứ 2 cho file lỗi; cuối cùng lưu `_dead_letter/<ts>.json` (nếu còn lỗi) và `_manifest/<ts>.json` lên MinIO. |
| [ingestion/live_poller.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/ingestion/live_poller.py) | Chế độ thu thập trực tuyến: định kỳ `live_poll_interval_s` (60s) kiểm tra `lastupdate.txt`, xác thực MD5, lưu zip bất biến vào MinIO `raw/` (bỏ qua nếu đã có) rồi giải nén trực tiếp trong RAM đẩy từng dòng vào Kafka. Có cơ chế exponential backoff tối đa 300s khi mất mạng. |
| [ingestion/replay_producer.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/ingestion/replay_producer.py) | Bộ phát lại dữ liệu lịch sử thành luồng tốc độ cao vào Kafka: đọc tuần tự các zip trong MinIO `raw/`, điều tốc bằng `--speedup` (tỉ lệ nén thời gian, `900` = 1 file 15p/giây, `1e9` = không ngủ) kết hợp bộ giới hạn `TokenBucket` (`--max-rate` eps) và `--duration-s`. Quan trọng: liên tục cập nhật mốc event-time hiện tại vào bảng ClickHouse `gdelt.ops_replay_clock`. |
| [ingestion/inject_burst.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/ingestion/inject_burst.py) | Công cụ tiêm sự kiện bùng nổ tổng hợp phục vụ demo: sinh `GLOBALEVENTID` không trùng trong dải `int64` `9.000e17+` (`generate_synthetic_eid`), tạo dòng TSV 61 cột chuẩn (`synth_line`) cho quốc gia/CAMEO tùy chọn. Cờ `--follow-replay` đọc đồng hồ `ops_replay_clock` để gán `DATEADDED` đúng thời điểm replay (tránh nhảy watermark làm rớt dữ liệu lịch sử). |

---

### 2.5. `storage/` — Quản trị Lakehouse Apache Iceberg

| File | Vai trò & Nội dung chính |
|---|---|
| [storage/init_iceberg.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/storage/init_iceberg.py) | Khởi tạo idempotent bucket MinIO và toàn bộ 4 namespace (`bronze`, `silver`, `gold`, `baseline`) cùng 7 bảng Iceberg v2 (nén `zstd`, `target-file-size = 128 MB`, 10 lần retry commit): `bronze.events_raw`, `silver.events`, `silver.events_dlq`, `gold.event_windows_{15m,1h,24h}`, `baseline.slot`. |
| [storage/maintenance.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/storage/maintenance.py) | Tác vụ bảo trì Iceberg chạy định kỳ (qua CronJob `gdelt-maintenance`): lần lượt chạy `rewrite_data_files` (`min-input-files=5`), `rewrite_manifests`, `expire_snapshots` (`retain_last=20`) và `remove_orphan_files` cho tất cả các bảng để chống vấn đề *small files* do streaming micro-batch sinh ra. |
| [storage/reset_storage.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/storage/reset_storage.py) | Xóa các đối tượng trạng thái động trên MinIO theo danh sách `--prefixes` (mặc định: `checkpoints/`, `warehouse/bronze/`, `warehouse/silver/`, `warehouse/gold/`), bảo toàn `raw/` (từ chối cứng bằng `SystemExit`) và giữ nguyên `warehouse/baseline/`. |

---

### 2.6. `streaming/` — Xử lý luồng Spark Structured Streaming

| File | Vai trò & Nội dung chính |
|---|---|
| [streaming/transforms.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/streaming/transforms.py) | **Lõi biến đổi DataFrame thuần** dùng chung giữa Streaming, Batch Backfill/Baseline và Kiểm chứng `Stream == Batch`: `parse_events()` (xóa `\r`, tách 61 cột TSV, ép kiểu, parse `DATEADDED` → `event_ts`, gắn cờ `is_valid`/`invalid_reason`), `with_dims()` (chuẩn hóa `country` null → `"UNK"`), `window_agg()` (gom nhóm cửa sổ trượt tính `events`, `mentions`, `articles`, `avg_tone`, `avg_goldstein`, `max_produced_ms`), và `slot_expr()` (tính slot tuần `0..671`, Thứ Hai = 0, khớp 100% với ClickHouse). |
| [streaming/bronze_job.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/streaming/bronze_job.py) | Job Spark Streaming tầng Bronze: đọc thô từ Kafka (`read_kafka`) và ghi `append` kèm tọa độ `(kafka_topic, kafka_partition, kafka_offset, kafka_ts)` vào `gdelt.bronze.events_raw` (bật `fanout-enabled`, gắn `ProgressListener("bronze")`). |
| [streaming/silver_job.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/streaming/silver_job.py) | Job Spark Streaming tầng Silver: đọc từ Kafka (mặc định, độ trễ thấp) hoặc `bronze_iceberg`, gọi `parse_events()`, sau đó chạy **2 query song song độc lập**: `q1 (silver_valid)` lọc `is_valid`, áp `withWatermark("event_ts", "30 minutes")` + `dropDuplicatesWithinWatermark(["GLOBALEVENTID"])` ghi vào `gdelt.silver.events`; `q2 (silver_dlq)` **không dùng watermark** ghi bản ghi lỗi (`NOT is_valid`) vào `gdelt.silver.events_dlq` để dòng lỗi `event_ts = NULL` không làm hỏng watermark. |
| [streaming/gold_job.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/streaming/gold_job.py) | Job Spark Streaming tầng Gold, chạy 3 instance độc lập (`--window 15m \| 1h \| 24h`): đọc stream tăng dần từ `gdelt.silver.events` (`streaming-max-rows-per-micro-batch`), áp watermark 30m, tính `window_agg()` ở chế độ `outputMode("update")`. Trong `foreachBatch`: (1) gán `version = unix_millis()`, (2) `MERGE INTO` bảng Iceberg Gold riêng biệt `gdelt.gold.event_windows_<w>` (single-writer), (3) `jdbc_write` sang ClickHouse `gold_event_windows`, (4) stream-static join với cache `gdelt.baseline.slot` (làm mới mỗi 5 phút) qua `score_bursts()` rồi ghi sang ClickHouse `bursts`, và (5) tính độ trễ p50/p95/max (`now_ms - max_produced_ms`) ghi vào `ops_latency`. |
| [streaming/burst.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/streaming/burst.py) | Hàm `score_bursts(cur, baseline, dims)`: tính `slot` cho từng hàng Gold, broadcast-join với `baseline` (tự gộp baseline nếu `dims` rút gọn để tránh fan-out), áp dụng sàn phương sai Poisson `std = greatest(std_events, sqrt(mean), 1.0)`, tính `z_score = (events - mean) / std`, `ratio = (events + 1) / (mean + 1)` và cờ `is_burst = (z_score >= 3.0) & (events >= 20)`. |
| [streaming/listener.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/streaming/listener.py) | Lớp `ProgressListener(StreamingQueryListener)`: bắt sự kiện `onQueryProgress` sau mỗi micro-batch, làm sạch `NaN/Inf` (`_safe_float`), tính `kafka_lag` từ `latestOffset - endOffset`, và đẩy trực tiếp các chỉ số `input_rows`, `input_rps`, `processed_rps`, `trigger_ms`, `add_batch_ms`, `commit_ms`, `state_rows`, `state_bytes`, `kafka_lag` vào bảng ClickHouse `ops_stream_progress` (tự bắt ngoại lệ để lỗi telemetry không bao giờ làm chết stream). |

---

### 2.7. `batch/` — Xử lý lô lịch sử & Baseline 672 slots

| File | Vai trò & Nội dung chính |
|---|---|
| [batch/backfill_job.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/batch/backfill_job.py) | Nạp lô dữ liệu lịch sử từ các file `.zip` trong MinIO `raw/` (dùng `sparkContext.binaryFiles` + `zipfile` vì Spark không đọc `.zip` trực tiếp), chạy qua cùng hàm `parse_events()`, lọc `[--start, --end)`, khử trùng `GLOBALEVENTID`, sắp xếp theo `event_ts` và ghi nối vào `gdelt.silver.events`. |
| [batch/baseline_job.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/batch/baseline_job.py) | Tính thống kê lịch sử (trung bình $\mu$, độ lệch chuẩn $\sigma$, số tuần quan sát `n_obs`) cho toàn bộ 672 khung giờ tuần (15 phút UTC) trên cả 3 cửa sổ `15m`, `1h`, `24h`. Chỉ lấy các cửa sổ hoàn chỉnh (`window_start >= start_ts` & `window_end <= effective_end`) và chia cho tổng số lần xuất hiện của slot (`slot_n_obs`) để **chống thiên lệch bỏ qua giá trị 0 (zero-omission bias)**. Lưu vào `gdelt.baseline.slot` (Iceberg) và đồng bộ nguyên tử sang ClickHouse `gdelt.baseline_slot` bằng lệnh `EXCHANGE TABLES` qua bảng tạm `baseline_slot_staging`. |

---

### 2.8. `serving/` — Tầng phục vụ ClickHouse & FastAPI

| File | Vai trò & Nội dung chính |
|---|---|
| [serving/clickhouse/001_schema.sql](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/serving/clickhouse/001_schema.sql) | DDL khởi tạo database `gdelt` và 8 bảng ClickHouse: `gold_event_windows` (`ReplacingMergeTree(version)`, `TTL toDateTime(sunk_at) + 60 DAY`, cột `slot UInt16 MATERIALIZED`), `baseline_slot` (`MergeTree`), `bursts` (`ReplacingMergeTree(version)`), cùng 5 bảng vận hành gắn `run_id`: `ops_stream_progress`, `ops_latency`, `ops_canary`, `ops_chaos`, và `ops_replay_clock` (`ReplacingMergeTree(updated_at)`). |
| [serving/clickhouse/queries.sql](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/serving/clickhouse/queries.sql) | 8 câu truy vấn SQL định danh (`-- name: ...`): `top_rising_topics` (hàm bắt buộc của đề bài), `events_by_country_15m`, `category_distribution_1h`, `media_attention_trend`, `active_bursts`, `geo_concentration` (có HHI), `rolling_views`, `country_drilldown`. Tuân thủ nghiêm 4 quy tắc: `FINAL` sau alias, trung bình có trọng số `sum(avg_tone * events)/nullIf(sum(events),0)`, lọc cửa sổ không chồng lấp (`toMinute=0`), và neo thời gian theo `max(window_start)` (không dùng `now()`). |
| [serving/api/main.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/serving/api/main.py) | Dịch vụ FastAPI (cổng `8000`) nạp động các khối SQL từ `queries.sql` (`_query()`) và phục vụ 7 endpoint: `GET /top-rising`, `/bursts`, `/geo-concentration`, `/rolling`, `/categories`, `/country/{country}` và `/health`. |

---

### 2.9. `observability/` — Giám sát, Canary & Grafana

| File | Vai trò & Nội dung chính |
|---|---|
| [observability/latency_probe.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/observability/latency_probe.py) | Công cụ đo độ trễ E2E thực tế bằng sự kiện chim hoàng yến (canary): hàm `replay_event_time()` đọc mốc thời gian từ `gdelt.ops_replay_clock` (fallback sang `gold_event_windows` hoặc `replay.start`); định kỳ bơm 1 sự kiện giả lập (`country="ZZ"`, `code="999"`, dải ID `9.000e16+`) vào Kafka rồi poll ClickHouse mỗi 250ms cho tới khi thấy `sum(events)` tăng, sau đó ghi `e2e_ms = visible_ms - produced_ms` vào bảng `gdelt.ops_canary`. |
| [observability/collect.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/observability/collect.py) | Bộ tổng hợp số liệu thí nghiệm `summarize(run_id, t0, t1)`: truy vấn `ops_stream_progress` theo từng job, tính độ dốc lag Kafka (`simpleLinearRegression` trong `lag_slope()`), gom p50/p95/p99 từ `ops_canary` và `ops_latency`, đồng thời truy vấn Prometheus HTTP API (`prom_range_avg`) để lấy trung bình `cpu_cores` và `mem_gb` của namespace `gdelt`. Làm sạch toàn bộ `NaN/Inf`. |
| [observability/grafana/dashboards/news_attention.json](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/observability/grafana/dashboards/news_attention.json) | Dashboard Grafana 5 panel giám sát tin tức (đều neo theo `max(window_start)` nên tương thích Replay): (1) Events/15m theo quốc gia, (2) Bảng Top rising topics (`z_score`), (3) Phân bố loại sự kiện CAMEO 1h không cộng đúp, (4) Xu hướng chú ý truyền thông (`mentions`/`articles`), (5) Biểu đồ cột Top 20 quốc gia FIPS (24h). |
| [observability/grafana/dashboards/stream_ops.json](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/observability/grafana/dashboards/stream_ops.json) | Dashboard Grafana 6 panel vận hành luồng: (1) `input_rps` vs `processed_rps`, (2) `kafka_lag`, (3) `trigger_ms`, (4) `ops_canary` E2E latency, (5) RocksDB `state_bytes`, (6) Nhật ký sự kiện tiêm lỗi `ops_chaos`. |

---

### 2.10. `experiments/` — Điều phối Benchmark & Vẽ biểu đồ

| File | Vai trò & Nội dung chính |
|---|---|
| [experiments/run_experiment.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/experiments/run_experiment.py) | Bộ điều phối tự động Exp 1–3: với từng giá trị quét (`sweep.values` hoặc `--extra`), tạo bản vá profile (`patch_profile`), reset trạng thái (`reset_state.sh`), kiểm tra ngân sách (`check_budget.py`), deploy Spark jobs, chạy pod `replay_producer` & `latency_probe` (tự động chạy pod trong K8s khi trên Windows), chờ `warmup_s` + `measure_s`, dừng tải, gom số liệu bằng `observability.collect.summarize()`, tính `speedup`/`efficiency` (nếu là Exp 3), dọn `SparkApplication` và xuất `<run_id>.json` + `summary.csv`. |
| [experiments/specs/exp1_throughput.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/experiments/specs/exp1_throughput.yaml) | Kịch bản Exp 1 (Throughput): chạy trên profile `laptop` (`jobs: [silver, gold_15m]`), quét `replay_rate_eps` qua `[200, 500, 1000, 2000, 4000]`, `warmup=45s`, `measure=120s`, bật canary, điều kiện bền vững `kafka_lag_slope <= 0`. |
| [experiments/specs/exp2_window_size.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/experiments/specs/exp2_window_size.yaml) | Kịch bản Exp 2 (Window size): giữ cố định `500 eps` trên `laptop`, quét `window: ["15m", "1h", "24h"]` (có thêm `extra_sweep` quét `slide_minutes: [5, 15, 60]`), `warmup=45s`, `measure=120s`, bật canary. |
| [experiments/specs/exp3_scaleout.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/experiments/specs/exp3_scaleout.yaml) | Kịch bản Exp 3 (Scale-out): cấu hình cho profile `medium`, giữ tải cao `20000 eps`, tăng `executors_per_job` qua `[1, 2, 4]` cho `scale_jobs: [silver, gold_15m]`, `warmup=120s`, `measure=600s`. |
| [experiments/specs/exp4_failure.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/experiments/specs/exp4_failure.yaml) | Kịch bản Exp 4 (Fault tolerance): chạy trên `laptop` (`jobs: [silver, gold_15m]`), tải `500 eps`, tiêm lỗi tại `t=60s`, đo tới `t=180s` cho 5 kịch bản: `kill_executor_silver`, `kill_executor_gold15`, `kill_driver_silver`, `kill_kafka_broker`, `kill_clickhouse`. |
| [experiments/analysis/plot_results.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/experiments/analysis/plot_results.py) | Đọc `summary.csv` của Exp 1, 2 hoặc 3 và tự nhận diện trục tham số (`replay_rate_eps` / `window` / `executors_per_job`) để vẽ 3 biểu đồ con song song ra file `summary.png` (150 DPI). |

---

### 2.11. `chaos/` — Tiêm lỗi Chaos & Kiểm toán nhất quán

| File | Vai trò & Nội dung chính |
|---|---|
| [chaos/run_scenario.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/run_scenario.py) | Điều phối 1 kịch bản trong Exp 4: reset → deploy → chạy pod replay → ngủ tới `inject_at_s` → gọi script `chaos/<action>.sh` → chờ tới `measure_s` → dừng replay (riêng `kill_clickhouse` đợi rollout ClickHouse và mở port-forward tạm cổng `18123`) → tính `recovery_time()` → chạy `verify-consistency` + `verify-batch 15m` → xuất JSON báo cáo vào `results/exp4_failure/`. |
| [chaos/kill_executor.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/kill_executor.sh) | Chọn ngẫu nhiên 1 pod executor (`shuf -n1`) của job chỉ định, ghi log vào `ops_chaos` và xóa cưỡng bức (`--grace-period=0 --force`). |
| [chaos/kill_driver.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/kill_driver.sh) | Tìm pod driver bằng `jsonpath` (tránh lỗi SIGPIPE của `head -1`), ghi `ops_chaos` và force-delete để kiểm tra khả năng Spark Operator tự khởi động lại và khôi phục từ S3A checkpoint. |
| [chaos/kill_kafka.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/kill_kafka.sh) | Tìm pod Strimzi Kafka broker theo tên `gdelt-kafka-broker-<id>` hoặc nhãn Strimzi, ghi `ops_chaos` và force-delete. |
| [chaos/kill_clickhouse.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/kill_clickhouse.sh) | Tìm pod ClickHouse (`app.kubernetes.io/name=clickhouse`), ghi `ops_chaos` và force-delete để kiểm tra retry/backpressure của tầng sink. |
| [chaos/log_event.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/log_event.py) | Script nhỏ ghi bản ghi `(run_id, action, target)` vào bảng ClickHouse `gdelt.ops_chaos` ngay trước thời điểm tiêm lỗi. |
| [chaos/recovery_time.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/recovery_time.py) | Tính 2 chỉ số phục hồi lọc chính xác theo job bị ảnh hưởng (`silver`/`gold_*`/`bronze,silver`): `time_to_first_batch_s` (giây tới batch có `processed_rps > 0` đầu tiên sau `t_kill`) và `time_to_catch_up_s` (giây tới khi `kafka_lag < 5% * lag_peak`). |
| [chaos/verify_consistency.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/chaos/verify_consistency.py) | Job Spark kiểm toán nhất quán toàn hệ thống: (1) phát hiện khoảng trống offset Kafka trên Bronze (`offset_gaps(loss)`), (2) đếm trùng offset ở Bronze, trùng `GLOBALEVENTID` ở Silver, (3) phân biệt bản ghi bị khử trùng hợp lệ ở Silver với bản ghi thực sự thất lạc (`true_unaccounted_bronze_offsets`), (4) kiểm tra trùng khóa ở 3 bảng Gold, và (5) đối chiếu số dòng & tổng `events` giữa Iceberg Gold và ClickHouse `gold_event_windows FINAL`. |

---

### 2.12. `scripts/` — Kịch bản triển khai & vận hành cụm

| File | Vai trò & Nội dung chính |
|---|---|
| [scripts/check_budget.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/scripts/check_budget.py) | Cộng tổng CPU và RAM (bao gồm `overhead_gb` của executor) cho mọi thành phần hạ tầng và Spark job trong file profile YAML; thoát mã lỗi (`OVER BUDGET`) nếu vượt quá `cluster * (1 - headroom_pct/100)`. |
| [scripts/bootstrap.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/scripts/bootstrap.sh) | Cài đặt một lần toàn bộ hạ tầng Kubernetes theo đúng thứ tự phụ thuộc: Namespace/Quota → Secrets từ `.env` → Strimzi Kafka Operator 1.3.1 + chờ CRD + Kafka cluster/topic → MinIO standalone → Kubeflow Spark Operator (`--wait`) + RBAC + CronJob maintenance → ClickHouse standalone → kube-prometheus-stack (Prometheus + Grafana có datasource ClickHouse) → FastAPI Serving API. |
| [scripts/render_spark_app.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/scripts/render_spark_app.py) | Đọc file profile tài nguyên và sinh YAML `SparkApplication` (CRD `sparkoperator.k8s.io/v1beta2`) cho từng job (`bronze`, `silver`, `gold_15m/1h/24h`), tự tính `SHUFFLE_PARTITIONS = max(4, instances * cores * 3)`, gắn `restartPolicy: Always`, chuyển tiếp các biến `PIPELINE__*` và hỗ trợ `coreRequest` dạng mili-core (`250m`) cho profile `laptop`. |
| [scripts/deploy_streaming.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/scripts/deploy_streaming.sh) | Gọi `render_spark_app.py` để triển khai danh sách `JOBS` (mặc định cả 5 job), sau đó chờ tất cả driver đạt trạng thái `RUNNING` và executor `Ready`. |
| [scripts/reset_state.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/scripts/reset_state.sh) | Đưa hệ thống về trạng thái sạch giữa các lần chạy thí nghiệm: xóa toàn bộ `SparkApplication`, xóa `checkpoints/` và `warehouse/{bronze,silver,gold}/` trên MinIO (**bảo toàn `raw/` và `warehouse/baseline/`**), xóa & tạo lại `KafkaTopic gdelt.events.raw` (chờ Ready), `TRUNCATE` ClickHouse `gold_event_windows` & `bursts` (giữ `baseline_slot` & `ops_*`), và khởi tạo lại bảng Iceberg (`INIT_IN_CLUSTER=1` chạy trong pod K8s). |
| [scripts/run_in_cluster.sh](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/scripts/run_in_cluster.sh) | Wrapper cực kỳ hữu ích (đặc biệt trên Windows): chạy 9 tác vụ một lần (`init-iceberg`, `download`, `backfill`, `baseline`, `replay`, `burst`, `probe`, `verify-consistency`, `verify-batch`) trực tiếp dưới dạng pod tạm trong cụm K8s bằng image `gdelt/spark:dev` hoặc `gdelt/python:dev`, stream log trực tiếp và tự dọn pod khi xong. |
| [scripts/measure_dataset.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/scripts/measure_dataset.py) | Quét bucket MinIO `raw/events/`, lấy mẫu `--sample 50` file zip, tính số dòng/file, dung lượng TSV/zip, tỉ lệ nén, ước lượng ngày/năm, tốc độ live eps và tỉ lệ bản ghi lỗi (`< 58` cột), xuất ra `results/dataset_profile.json`. |

---

### 2.13. `infra/` — Dockerfiles & Manifests Kubernetes

| File | Vai trò & Nội dung chính |
|---|---|
| [infra/docker/spark.Dockerfile](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/docker/spark.Dockerfile) | Xây dựng image `gdelt/spark:dev` từ `apache/spark:3.5.1-python3`: tải và nhúng sẵn **8 file JAR connector** (Kafka, Iceberg 1.5.2, Hadoop-AWS 3.3.4, ClickHouse JDBC 0.6.0-patch5) vào `/opt/spark/jars` để khởi động offline; cài `pyyaml`, `boto3`, `clickhouse-connect==0.7.19` (tương thích Python 3.8 của image Spark); copy mã nguồn `config/`, `common/`, `streaming/`, `batch/`, `storage/`, `chaos/`, `tests/`. |
| [infra/docker/python.Dockerfile](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/docker/python.Dockerfile) | Xây dựng image `gdelt/python:dev` từ `python:3.11-slim`, cài toàn bộ `requirements.txt` và copy mã nguồn (dùng cho FastAPI Serving API, Replay, Download, Burst, Probe). |
| [infra/k8s/00-namespace.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/00-namespace.yaml) | Tạo Namespace `gdelt`, `LimitRange` mặc định (`100m CPU / 128Mi RAM`), và `ResourceQuota` (`16 CPU / 38Gi RAM` khớp profile `small`; cần tăng lên `26 CPU / 90Gi` khi chạy `medium`/Exp 3). |
| [infra/k8s/kafka/kafka.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/kafka/kafka.yaml) | Khai báo `KafkaNodePool` (KRaft `controller+broker`, `replicas: 1`, PVC `20Gi`, heap `512m–768m`) và `Kafka` cluster `gdelt-kafka` (cổng `9092`, retention `168h`, Strimzi v1 API). |
| [infra/k8s/kafka/topics.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/kafka/topics.yaml) | Khai báo `KafkaTopic` `gdelt.events.raw` (`6 partitions`, `1 replica`, retention 7 ngày, `compression.type: producer`). |
| [infra/k8s/minio/standalone.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/minio/standalone.yaml) | Triển khai MinIO standalone (`cgr.dev/chainguard/minio:latest`, PVC `40Gi`, cổng API `9000` & Console `9001`, đọc mật khẩu từ `gdelt-minio-secret`) — được dùng bởi `bootstrap.sh`. |
| [infra/k8s/minio/values.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/minio/values.yaml) | File Helm values dự phòng cho MinIO (không dùng mặc định do chuyển sang `standalone.yaml` để tránh lỗi pull `quay.io` 401). |
| [infra/k8s/clickhouse/standalone.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/clickhouse/standalone.yaml) | Triển khai ClickHouse 24.8 (`clickhouse/clickhouse-server:24.8`, PVC `20Gi`, cổng HTTP `8123` & Native `9000`, gắn nhãn `app.kubernetes.io/name=clickhouse` cho Chaos) — được dùng bởi `bootstrap.sh`. |
| [infra/k8s/clickhouse/values.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/clickhouse/values.yaml) | File Helm values dự phòng cho ClickHouse (không dùng mặc định do chuyển sang `standalone.yaml` tránh lỗi Bitnami registry). |
| [infra/k8s/spark/operator-values.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/spark/operator-values.yaml) | Cấu hình Helm cho Kubeflow Spark Operator (giám sát namespace `gdelt`, bật mutating webhook). |
| [infra/k8s/spark/rbac.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/spark/rbac.yaml) | Tạo `ServiceAccount`, `Role`, `RoleBinding` tên `spark` cấp quyền tạo/xóa pods, services, configmaps, PVCs trong namespace `gdelt`. |
| [infra/k8s/spark/maintenance-cronjob.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/spark/maintenance-cronjob.yaml) | `ScheduledSparkApplication` `gdelt-maintenance` chạy `storage/maintenance.py` mỗi giờ (`0 * * * *`, `concurrencyPolicy: Forbid`). |
| [infra/k8s/monitoring/values.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/monitoring/values.yaml) | Cấu hình `kube-prometheus-stack`: tự cài plugin `grafana-clickhouse-datasource`, cấu hình nguồn dữ liệu ClickHouse cho Grafana, và tạo `PodMonitor` `gdelt-spark-metrics` thu thập metrics từ Spark driver cổng `4040` (`/metrics/prometheus` & `/metrics/executors/prometheus`). |
| [infra/k8s/serving/api.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/serving/api.yaml) | Deployment + Service Kubernetes cho FastAPI (`serving-api:8000`, readiness/liveness probe `/health`, `150m CPU / 256Mi RAM`). |
| [infra/k8s/replay-job.yaml](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/infra/k8s/replay-job.yaml) | Mẫu Kubernetes `Job` chạy `ingestion.replay_producer --speedup 60` trực tiếp trong cụm. |

---

### 2.14. `src/` — Giao diện Web Console (React + TypeScript)

| File | Vai trò & Nội dung chính |
|---|---|
| [src/main.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/main.tsx) & [src/index.css](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/index.css) | Điểm vào React 19 và cấu hình Tailwind CSS v4 (khai báo biến font và `.tabular-nums`). |
| [src/App.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/App.tsx) | Khung ứng dụng chính: thanh bên điều hướng 6 trang (`News Attention`, `Pipeline Flow`, `Pipeline Runner`, `Country Drilldown`, `Resource Budget`, `Architecture & ADRs`), thanh header chứa nút chuyển đổi `Mock` / `Live` và nút `Inject burst`, quản lý trạng thái kết nối ClickHouse và đồng bộ cửa sổ `15m`/`1h`/`24h`. |
| [src/lib/analytics.ts](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/lib/analytics.ts) | Thư viện tính toán thuần TypeScript đồng nhất với Spark/ClickHouse: `slotForUtc()` (xử lý chuẩn UTC kể cả chuỗi không có `Z` của ClickHouse), `scoreBurst()` (Z-score + sàn Poisson), `computeGeoConcentration()` (tỉ trọng + HHI) và `evaluateResourceBudget()` (khớp `check_budget.py`). |
| [src/lib/pipelineTopology.ts](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/lib/pipelineTopology.ts) | Định nghĩa đồ thị 16 nút & 17 cạnh của kiến trúc Medallion 6 phân vùng (`buildPipelineTelemetry`), bộ mô phỏng di chuyển gói tin qua 6 chặng (`createTrackedMessage`, `advanceTrackedMessage`), và danh sách allow-list 15 hành động của Pipeline Runner kèm bộ kiểm duyệt tham số chặt (`validateActionParams`). |
| [src/lib/seedData.ts](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/lib/seedData.ts) | Từ điển mã CAMEO (`CAMEO_ROOT_LABELS`), tên quốc gia FIPS (`COUNTRY_NAMES`), và bộ sinh dữ liệu mẫu (`buildInitialGoldRows`, `buildRollingSeries`) cho chế độ `Mock`. |
| [src/lib/analytics.test.ts](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/lib/analytics.test.ts) & [src/lib/pipelineTopology.test.ts](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/lib/pipelineTopology.test.ts) | Bộ 9 unit test Node/TypeScript kiểm tra đồng nhất `slotForUtc`, `scoreBurst`, `computeGeoConcentration`, `evaluateResourceBudget`, tính liên thông đồ thị 16 node/17 edge, bộ theo dõi lag gói tin và bộ chặn command injection trong `validateActionParams`. |
| [src/components/NewsAttentionView.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/NewsAttentionView.tsx) | Màn hình chính: 4 thẻ KPI (tổng sự kiện, số burst, đỉnh Z-score, HHI), bảng `Top rising topics` có tìm kiếm/lọc burst/chuyển cửa sổ, biểu đồ `RollingChart` và danh sách mức độ tập trung địa lý (click quốc gia chuyển sang drilldown). |
| [src/components/RollingChart.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/RollingChart.tsx) | Biểu đồ SVG chuỗi thời gian (area + line chart) hiển thị lượng sự kiện, mentions và tone theo cửa sổ trượt với tương tác hover. |
| [src/components/CountryDrilldownView.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/CountryDrilldownView.tsx) | Phân tích sâu từng quốc gia FIPS theo từng mã CAMEO (`events`, `mentions`, `avg_tone`, `avg_goldstein`, `z_score`) trên 3 cửa sổ `15m`/`1h`/`24h`. |
| [src/components/PipelineFlowView.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/PipelineFlowView.tsx) | Sơ đồ tương tác SVG Medallion 6 phân vùng tự polling `/api/pipeline/telemetry` mỗi 2.5s: hover khối/đường ống xem rps/MBps/lag/semantics, hoạt ảnh gói tin bay qua 6 chặng, cho phép phát gói tin mới (`Emit & track`), dừng khung hình (`Pause`) và soi thanh tiến trình lag tích lũy từng chặng. |
| [src/components/PipelineRunnerView.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/PipelineRunnerView.tsx) | Giao diện điều khiển 4 giai đoạn (15 hành động tương ứng `Makefile`), hiển thị trạng thái công cụ (`ClickHouse`, `python3`, `kubectl`, `spark-submit`), console log đen trắng trực tiếp, nút `Stop` và lịch sử 25 lần chạy gần nhất. |
| [src/components/ResourceBudgetView.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/ResourceBudgetView.tsx) | Trình mô phỏng trực quan ngân sách CPU/RAM đọc từ `config/resource_profiles/*.yaml`, cho phép bấm `+/-` thay đổi số `executor.instances` của từng job Spark để kiểm tra ngay tình trạng `Within budget` / `Over budget`. |
| [src/components/ArchitectureView.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/ArchitectureView.tsx) | Trình xem trực tiếp trên web các file `docs/adr/0001..0004`, `docs/architecture.md`, `serving/clickhouse/queries.sql` và `config/pipeline.yaml`. |
| [src/components/BurstModal.tsx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/src/components/BurstModal.tsx) | Hộp thoại tiêm sự kiện Burst với 3 preset (`UP/190`, `FR/141`, `ZZ/999`) gọi `POST /api/inject-burst`. |

---

### 2.15. `tests/` — Kiểm thử đơn vị & Kiểm thử đúng đắn

| File | Vai trò & Nội dung chính |
|---|---|
| [tests/conftest.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/tests/conftest.py) | Fixture pytest tạo `SparkSession` `local[2]` múi giờ UTC với `shuffle.partitions=2`. |
| [tests/unit/test_core_logic.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/tests/unit/test_core_logic.py) | Bộ **23 unit test thuần Python** (không cần Spark/K8s) kiểm định toàn bộ bất biến kiến trúc: số cột schema (61/16), đồng nhất `slot` Spark==ClickHouse, `parse_utc_iso`, dải ID burst `int64`, cấu hình `spark.Dockerfile`, TTL & `ops_replay_clock`, an toàn SQL ClickHouse (`FINAL` sau alias, không shadow cột, trung bình trọng số, không cộng đúp cửa sổ), không import `ingestion` từ `batch`, tách 3 bảng Gold, bảo toàn baseline khi reset, ngân sách Exp 3, tính hợp lệ JSON Grafana, chuẩn LF cho `.sh` và cú pháp toàn bộ file `.py`/`.yaml`. |
| [tests/unit/test_transforms.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/tests/unit/test_transforms.py) | Bộ 4 unit test PySpark kiểm tra `parse_events` (hợp lệ, CRLF, thiếu cột, sai ngày), `window_agg`, `slot_expr` (Thứ Hai=0 → Chủ Nhật 23:45=671) và `score_bursts` (cold-start & ngưỡng Z-score). |
| [tests/correctness/verify_stream_vs_batch.py](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/tests/correctness/verify_stream_vs_batch.py) | **Kiểm chứng tính đúng đắn cốt lõi (20% điểm)**: đọc `gdelt.silver.events`, tính lại bảng Gold bằng batch (`window_agg`) cho các cửa sổ đã đóng trước mốc `min(max(silver.event_ts), max(gold.window_end)) - watermark`, `FULL OUTER JOIN` với bảng Gold sinh từ streaming và đối chiếu từng ô `events`, `mentions`, `articles`, `avg_tone`, `avg_goldstein` (sai số `< 1e-6`). Xuất `results/correctness_<w>.json` và thoát mã `1` nếu có bất kỳ sai lệch nào. |

---

### 2.16. `results/` và `docs/` — Dữ liệu thực nghiệm & Tài liệu hiện có

- **Thư mục `results/`**:
  - [dataset_profile.json](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/results/dataset_profile.json): Hồ sơ 7 ngày dữ liệu GDELT (`671` file, `41.81 MB` zip, `0.258 GB` TSV, `639,758` dòng, `953.4` dòng/file, `1.06` live eps, `0%` lỗi).
  - [exp1_throughput/summary.csv](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/results/exp1_throughput/summary.csv) & `summary.png`: Kết quả quét tốc độ `[200, 500, 1000, 2000, 4000]` eps (còn lỗi 0 rps ở 1000 & 2000).
  - [exp2_window_size/summary.csv](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/results/exp2_window_size/summary.csv) & `summary.png`: Kết quả so sánh 3 cửa sổ `15m`, `1h`, `24h` (thiếu E2E canary latency).
  - `exp4_failure/*.json` (4 file: `kill_executor_silver`, `kill_executor_gold15`, `kill_driver_silver`, `kill_clickhouse`): Kết quả kiểm toán nhất quán & stream-vs-batch sau tiêm lỗi.
- **Thư mục `docs/`**:
  - Thiết kế & kiến trúc: [architecture.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/architecture.md), [data_model.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/data_model.md), [processing_semantics.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/processing_semantics.md), [capacity_estimate.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/capacity_estimate.md), và 4 ADR (`docs/adr/0001..0004.md`).
  - Thí nghiệm & quản trị: [experiment_plan.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/experiment_plan.md), [experiment_log.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/experiment_log.md), [evaluation_checklist.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/evaluation_checklist.md), [timeline.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/timeline.md), [report_template.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/report_template.md).
  - Báo cáo & thuyết trình: [BDSP_Project2_GDELT_Report.docx](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/BDSP_Project2_GDELT_Report.docx), [e2e_commands_architecture_guide.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/e2e_commands_architecture_guide.md), [presentation_script_full.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/presentation_script_full.md), [presentation_split.md](file:///d:/Documents/bigdata/gdelt_stream_3/gdelt_stream/docs/presentation_split.md).

---

## Phần 3 — Kiến trúc & Luồng hoạt động của dự án

### 3.1. Sơ đồ luồng dữ liệu End-to-End

```mermaid
flowchart LR
  subgraph S1["1. Nguồn & Nạp dữ liệu (Ingestion)"]
    GDELT["GDELT 2.0 Feed\n(15m TSV zip · 61 cột)"]
    DL["gdelt_downloader.py\n(MD5 · 2-pass retry · manifest)"]
    LP["live_poller.py\n(poll 15m · live)"]
    MINIO_RAW[("MinIO raw/\ns3://gdelt/raw/events/YYYY/MM/DD")]
    RP["replay_producer.py\n(--speedup · TokenBucket)"]
    BURST["inject_burst.py\n(--follow-replay · 9e17+)"]
    PROBE["latency_probe.py\n(Canary ZZ/999 · 9e16+)"]
  end

  subgraph S2["2. Hàng đợi sự kiện"]
    KAFKA[["Apache Kafka (Strimzi KRaft)\ngdelt.events.raw (6 partitions)\nkey=GLOBALEVENTID · acks=all"]]
  end

  subgraph S3["3. Xử lý Lô (Batch Historical)"]
    BF["batch/backfill_job.py\n(zip -> Silver)"]
    BL["batch/baseline_job.py\n(672 weekly slots · zero-omission)"]
  end

  subgraph S4["4. Spark Structured Streaming (RocksDB)"]
    BR["bronze_job.py"]
    SV["silver_job.py\n(q1: watermark 30m + dedup\nq2: DLQ độc lập)"]
    G15["gold_job.py --window 15m\n(slide 5m · 3x)"]
    G1["gold_job.py --window 1h\n(slide 15m · 4x)"]
    G24["gold_job.py --window 24h\n(slide 1h · 24x)"]
  end

  subgraph S5["5. Lakehouse Apache Iceberg v2 (MinIO S3A)"]
    IB[("gdelt.bronze.events_raw")]
    IS[("gdelt.silver.events")]
    DLQ[("gdelt.silver.events_dlq")]
    IG[("gdelt.gold.event_windows_15m/1h/24h\n(Single-writer MERGE)")]
    IBL[("gdelt.baseline.slot\n(warehouse/baseline/)")]
  end

  subgraph S6["6. Tầng phục vụ & Giám sát (Serving & Ops)"]
    CH[("ClickHouse\ngold_event_windows · bursts\nbaseline_slot · ops_*")]
    API["FastAPI (:8000)\n/top-rising · /bursts ..."]
    WEB["Web Console (:3000)\nserver.ts + React (Mock/Live)"]
    GRAF["Grafana (:3001) & Prometheus (:9090)\nnews_attention · stream_ops"]
  end

  GDELT --> DL --> MINIO_RAW
  GDELT --> LP --> MINIO_RAW
  LP --> KAFKA
  MINIO_RAW --> RP --> KAFKA
  BURST --> KAFKA
  PROBE --> KAFKA

  MINIO_RAW --> BF --> IS --> BL --> IBL
  BL -->|"EXCHANGE TABLES"| CH

  KAFKA --> BR --> IB
  KAFKA --> SV --> IS
  SV --> DLQ
  IS -->|"Iceberg stream"| G15 & G1 & G24
  G15 & G1 & G24 -->|"MERGE INTO"| IG
  G15 & G1 & G24 -->|"JDBC + score_bursts"| CH
  IBL -.->|"broadcast join\n(refresh 5m)" .-> G15 & G1 & G24
  RP -.->|"ops_replay_clock"| CH
  BR & SV & G15 & G1 & G24 -.->|"ProgressListener\nops_stream_progress"| CH
  PROBE -.->|"poll & ops_canary"| CH

  CH --> API & WEB & GRAF
```

---

### 3.2. Chi tiết 5 luồng nghiệp vụ & vận hành chính

#### Luồng 1 — Luồng Lịch sử & Tạo Baseline (Batch Path)
1. `ingestion/gdelt_downloader.py` tải file zip lịch sử từ GDELT `masterfilelist.txt`, xác thực **MD5**, lưu bất biến vào `s3://gdelt/raw/events/YYYY/MM/DD/*.export.CSV.zip` kèm `_manifest/`.
2. `batch/backfill_job.py` đọc các file zip lịch sử từ MinIO, chạy qua `streaming/transforms.py:parse_events()`, khử trùng `GLOBALEVENTID` và ghi vào bảng `gdelt.silver.events`.
3. `batch/baseline_job.py` đọc `gdelt.silver.events` trong khoảng lookback (mặc định 28 ngày tính ngược từ `max(event_ts)`), gọi lại đúng hàm `window_agg()` cho 3 cửa sổ `15m`, `1h`, `24h`, ánh xạ `window_start` sang 672 weekly slots (`Monday=0`, lưới 15 phút UTC), tính `mean_events` và `std_events` có chia cho tổng số tuần xuất hiện của slot (`slot_n_obs`, chống *zero-omission bias*).
4. Kết quả được ghi vào `gdelt.baseline.slot` (Iceberg, cách ly dưới `warehouse/baseline/`) và nạp nguyên tử sang ClickHouse `gdelt.baseline_slot` qua lệnh `EXCHANGE TABLES`.

#### Luồng 2 — Luồng Xử lý Thời gian thực / Replay (Streaming Hot Path)
1. **Đầu vào Kafka**: `replay_producer.py` (hoặc `live_poller.py`) đọc TSV và phát từng sự kiện vào topic `gdelt.events.raw` (6 partitions) với `key = GLOBALEVENTID`, `acks = all`, `enable.idempotence = true`, nén `lz4`, kèm header `produced_at_ms` và `source_file`. Đồng thời `replay_producer.py` ghi mốc thời gian sự kiện hiện tại vào ClickHouse `gdelt.ops_replay_clock`.
2. **Nhánh Bronze (`bronze_job.py`)**: đọc Kafka, ghi append nguyên vẹn chuỗi TSV + tọa độ `(kafka_topic, kafka_partition, kafka_offset, kafka_ts)` vào `gdelt.bronze.events_raw` để làm sổ cái kiểm toán mất/trùng.
3. **Nhánh Silver (`silver_job.py`)**: đọc song song từ Kafka (mặc định, tối ưu độ trễ), parse 61 cột bằng `parse_events()`:
   - **Query `q1` (`silver_valid`)**: lọc `is_valid`, áp watermark `30 minutes` trên `event_ts` (`DATEADDED` UTC) + `dropDuplicatesWithinWatermark(["GLOBALEVENTID"])`, ghi vào `gdelt.silver.events`.
   - **Query `q2` (`silver_dlq`)**: chạy độc lập **không có watermark**, ghi các dòng sai số cột / sai ngày / null ID vào `gdelt.silver.events_dlq` để bản ghi lỗi không làm tắc pipeline hay hỏng watermark.
4. **Nhánh Gold (`gold_job.py` × 3 tiến trình độc lập `15m`, `1h`, `24h`)**: đọc stream tăng dần từ `gdelt.silver.events`, gom cửa sổ trượt (`15m/5m`, `1h/15m`, `24h/1h`) theo chiều `(country, event_root, event_code)` ở chế độ `outputMode("update")`. Với mỗi micro-batch (`foreachBatch`):
   - Gắn `version = unix_millis()` (tăng đơn điệu).
   - `MERGE INTO` bảng Iceberg Gold riêng (`gdelt.gold.event_windows_{15m,1h,24h}`) — đảm bảo **single-writer** trên S3A HadoopCatalog.
   - Ghi song song qua JDBC sang ClickHouse `gdelt.gold_event_windows` (`ReplacingMergeTree(version)`).
   - Broadcast-join với cache `gdelt.baseline.slot` (làm mới mỗi 5 phút) qua `score_bursts()`:
     $$Z = \frac{\text{events} - \mu}{\max(\sigma,\ \sqrt{\mu},\ 1.0)}, \quad \text{is\_burst} = (Z \ge 3.0) \land (\text{events} \ge 20)$$
     rồi ghi sang ClickHouse `gdelt.bursts`.
   - Ghi mẫu độ trễ (`now_ms - max_produced_ms`) vào `gdelt.ops_latency`.

#### Luồng 3 — Luồng Demo Sự kiện Bùng nổ & Đo Độ trễ Canary
1. `ingestion/inject_burst.py --follow-replay` (hoặc `observability/latency_probe.py`) đọc mốc event-time hiện tại của luồng replay từ `gdelt.ops_replay_clock` để gán `DATEADDED` khớp dòng thời gian replay (nếu dùng giờ hệ thống `now()` năm 2026 khi đang replay dữ liệu năm 2025, watermark sẽ nhảy vọt lên 2026 và loại bỏ toàn bộ sự kiện lịch sử).
2. Sinh ID tổng hợp không va chạm dữ liệu thật (`9.000e17+` cho burst, `9.000e16+` cho canary) và đẩy vào Kafka.
3. Sau 1–2 micro-batch (~15–30s), `gold_15m` tính ra `Z-score >> 3.0` và ghi vào ClickHouse; ngay lập tức bảng **Top Rising Topics** trên Web Console / FastAPI `/top-rising` / Grafana hiển thị cảnh báo **Burst**.

#### Luồng 4 — Luồng Phục vụ Truy vấn & Giao diện (Serving + Web Console)
- **FastAPI (`serving/api/main.py`, cổng `8000`)** và **Express (`server.ts`, cổng `3000`)** truy vấn ClickHouse bằng các câu SQL đã chuẩn hóa: luôn dùng `FINAL` sau alias, trung bình có trọng số `sum(avg_tone * events) / nullIf(sum(events), 0)`, lọc cửa sổ không chồng lấp khi cộng gộp nhiều kỳ, và neo thời gian theo `max(window_start)`.
- **Web Console** hỗ trợ chuyển đổi trực tiếp giữa **`Mock`** (dữ liệu in-memory từ `seedData.ts`, chạy 100% offline không cần K8s) và **`Live`** (đọc ClickHouse HTTP `8123` + gọi lệnh an toàn qua allow-list).

#### Luồng 5 — Luồng Giám sát, Benchmark & Chaos Verification
- Mọi job Spark gắn `ProgressListener` ghi liên tục vào `ops_stream_progress` và xuất Prometheus metrics qua cổng `4040`.
- `experiments/run_experiment.py` tự động hóa chuỗi: `reset_state.sh` → `check_budget.py` → `deploy_streaming.sh` → chạy pod `replay` + `probe` → `observability/collect.py` (ClickHouse + Prometheus) → xuất `summary.csv` → `plot_results.py` vẽ `summary.png`.
- `chaos/run_scenario.py` tiêm lỗi cưỡng bức tại `t=60s` (`kubectl delete pod --force`), đo `recovery_time.py`, rồi chạy kiểm toán tự động `chaos/verify_consistency.py` và `tests/correctness/verify_stream_vs_batch.py`.

---

### 3.3. Cơ chế đảm bảo Effectively-Once & Bất biến kỹ thuật

| Chặng | Ngữ nghĩa đạt được | Cơ chế kỹ thuật |
|---|---|---|
| Producer → Kafka | Không trùng khi retry mạng | `enable.idempotence=true`, `acks=all`, `key=GLOBALEVENTID` |
| Kafka → Iceberg Bronze | Effectively-once | Checkpoint lưu Kafka offset trên S3A; commit Iceberg gắn `(queryId, epochId)` tự bỏ qua batch replay |
| Kafka → Iceberg Silver | Effectively-once (trong cửa sổ 30m) | `withWatermark("event_ts", "30 minutes")` + `dropDuplicatesWithinWatermark(["GLOBALEVENTID"])` |
| Silver → Iceberg Gold | Effectively-once | RocksDB State Store + changelog checkpointing + Single-writer `MERGE INTO` trên 3 bảng Gold tách riêng |
| Gold → ClickHouse | At-least-once + Idempotent sink = Effectively-once | `ReplacingMergeTree(version)` giữ bản ghi có `version` cao nhất + mọi truy vấn dùng `FINAL` |

---

## Phần 4 — Hướng dẫn chi tiết Cài đặt Thư viện & Chạy Dự án

### 4.1. Công cụ hệ thống & Thư viện cần cài đặt (kèm giải thích vai trò)

#### A. Công cụ hệ thống (System Toolchain)

| Công cụ | Phiên bản khuyến nghị | Vai trò trong dự án | Khi nào bắt buộc |
|---|---|---|---|
| **Python** | `3.11+` | Chạy các script ingestion, kiểm tra ngân sách, điều phối thí nghiệm (`exp1`–`exp4`), chaos và unit tests. | Luôn cần |
| **Node.js & npm** | `Node 20+` | Chạy backend Express (`server.ts`) và build/serve giao diện React Web Console (`:3000`). | Luôn cần (cho Web Console) |
| **Docker Desktop** (hoặc Docker Engine) | Mới nhất (Linux containers) | Build 2 Docker image `gdelt/spark:dev`, `gdelt/python:dev` và cung cấp cụm Kubernetes local (`Kubeadm` hoặc `kind`). | Bắt buộc cho chế độ **Live** |
| **kubectl** | Đi kèm Docker Desktop | CLI giao tiếp Kubernetes: apply manifest, xem pod/log, port-forward, tiêm lỗi Chaos (`delete pod --force`). | Bắt buộc cho chế độ **Live** |
| **Helm** | `>= 3.12` | Trình quản lý gói Kubernetes dùng trong `scripts/bootstrap.sh` để cài 3 chart: `strimzi-kafka-operator`, `spark-operator`, `kube-prometheus-stack`. | Bắt buộc cho chế độ **Live** |
| **Git for Windows (`bash.exe`)** | Mới nhất | Cung cấp trình thông dịch Bash trên Windows (`C:\Program Files\Git\bin\bash.exe`) để chạy các script `.sh` (`bootstrap.sh`, `deploy_streaming.sh`, `reset_state.sh`, `run_in_cluster.sh`, `chaos/kill_*.sh`) mà vẫn dùng đúng `kubeconfig` của Windows. | Bắt buộc trên Windows cho chế độ **Live** |

#### B. Thư viện Python (`requirements.txt` — cài qua `pip install -r requirements.txt`)

| Thư viện | Phiên bản | Vai trò cụ thể & File sử dụng |
|---|---|---|
| `pyspark` | `==3.5.1` | API Python cho Apache Spark & Spark Structured Streaming; dùng trong `common/spark.py`, `streaming/*`, `batch/*`, `storage/*`, `chaos/verify_consistency.py`, `tests/unit/test_transforms.py`, `tests/correctness/verify_stream_vs_batch.py`. *(Ghim đúng `3.5.1` để khớp bản Spark trong Docker image và Iceberg runtime).* |
| `confluent-kafka` | `>=2.3` | Binding Python của thư viện C `librdkafka` tốc độ cao (nhanh hơn nhiều so với `kafka-python`), hỗ trợ `enable.idempotence`, `acks=all`, nén `lz4` và header; dùng trong `ingestion/kafka_common.py`, `replay_producer.py`, `live_poller.py`, `inject_burst.py`, `observability/latency_probe.py`. |
| `boto3` | `>=1.34` | AWS S3 SDK dùng để giao tiếp với MinIO S3 (tạo bucket, kiểm tra tồn tại, tải lên/xuống file `.zip`, xóa tiền tố khi reset); dùng trong `common/s3.py`, `ingestion/gdelt_downloader.py`, `storage/reset_storage.py`, `scripts/measure_dataset.py`. |
| `requests` | `>=2.31` | Thư viện HTTP client để tải `masterfilelist.txt`, `lastupdate.txt` và các file `.zip` từ máy chủ GDELT (`gdelt_downloader.py`, `live_poller.py`), đồng thời truy vấn Prometheus HTTP API (`observability/collect.py`). |
| `pyyaml` | `>=6.0` | Đọc và sinh file cấu hình YAML (`config/pipeline.yaml`, `config/resource_profiles/*.yaml`, `experiments/specs/*.yaml`, sinh CRD trong `scripts/render_spark_app.py`). |
| `clickhouse-connect` | `>=0.7` *(ghim `0.7.19` trong Spark image Py3.8)* | Client chính thức của ClickHouse qua giao thức HTTP (`8123`), dùng để truy vấn SQL, ghi telemetry (`ops_stream_progress`, `ops_latency`, `ops_canary`, `ops_chaos`, `ops_replay_clock`), `TRUNCATE` và `EXCHANGE TABLES` trong `common/clickhouse.py`, `serving/api/main.py`, `streaming/listener.py`, `observability/*`, `chaos/*`. |
| `fastapi` | `>=0.110` | Web framework xây dựng REST Serving API hiệu năng cao có validate tham số tự động (`/top-rising`, `/bursts`, `/geo-concentration`, `/rolling`, `/categories`, `/country/{country}`) trong `serving/api/main.py`. |
| `uvicorn` | `>=0.29` | ASGI server dùng để chạy ứng dụng FastAPI trong container (`infra/k8s/serving/api.yaml`). |
| `pandas` | `>=2.1` | Đọc và sắp xếp dữ liệu bảng từ `results/<exp>/summary.csv` trong `experiments/analysis/plot_results.py`. |
| `matplotlib` | `>=3.8` | Vẽ biểu đồ kết quả thí nghiệm (Throughput/Latency/Lag, Window State/Trigger, Scale-out Speedup/Efficiency) ra file ảnh `summary.png` (dùng backend `Agg` không cần màn hình đồ họa). |
| `pytest` | `>=8.0` | Framework chạy bộ kiểm thử PySpark (`tests/unit/test_transforms.py` cùng fixture `tests/conftest.py`). |

#### C. Các JAR Connectors nhúng sẵn trong `gdelt/spark:dev` (`infra/docker/spark.Dockerfile`)

> Các file JAR này được `docker build` tải sẵn vào `/opt/spark/jars` một lần duy nhất giúp Spark pod khởi động nhanh và không phụ thuộc internet khi chạy trên cụm:

| JAR Artifact | Vai trò |
|---|---|
| `spark-sql-kafka-0-10_2.12:3.5.1` + `spark-token-provider-kafka-0-10` + `kafka-clients:3.4.1` + `commons-pool2:2.11.1` | Bộ connector cho phép Spark Structured Streaming đọc trực tiếp từ Kafka topic (`format("kafka")`) có quản lý offset và headers. |
| `iceberg-spark-runtime-3.5_2.12:1.5.2` | Tích hợp Apache Iceberg v2 vào Spark 3.5: cung cấp `IcebergSparkSessionExtensions`, `HadoopCatalog`, streaming read/write, `MERGE INTO` và thủ tục bảo trì `rewrite_data_files`/`expire_snapshots`. |
| `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` | Cung cấp filesystem `s3a://` để Spark đọc/ghi file Parquet Iceberg và lưu Spark checkpoints trực tiếp lên MinIO. |
| `clickhouse-jdbc:0.6.0-patch5-all` | Driver JDBC (bản shaded `-all`) giúp các Spark executor ghi song song bảng Gold và Burst vào ClickHouse qua `common/clickhouse.py:jdbc_write()`. |

#### D. Thư viện Node.js (`package.json` — cài qua `npm install`)

| Thư viện | Nhóm | Vai trò trong Web Console (`:3000`) |
|---|---|---|
| `express` (`^4.21.2`) | `dependencies` | Web server Node.js (`server.ts`) phục vụ REST API `/api/*`, truy vấn ClickHouse HTTP và thực thi lệnh Pipeline Runner trong chế độ Live. |
| `js-yaml` (`^4.1.0`) | `dependencies` | Parse trực tiếp `config/pipeline.yaml` và `config/resource_profiles/*.yaml` ở phía server cho tab **Resource Budget** và **Architecture**. |
| `react` & `react-dom` (`^19.0.0`) | `dependencies` | Thư viện xây dựng giao diện tương tác SPA (6 màn hình dashboard). |
| `lucide-react` (`^0.475.0`) | `dependencies` | Bộ biểu tượng vector gọn nhẹ cho thanh điều hướng, nút hành động, trạng thái job. |
| `vite` (`^6.2.0`) & `@vitejs/plugin-react` | `devDependencies` | Trình đóng gói & dev server cực nhanh có Hot Module Replacement (nhúng làm middleware trong `server.ts`). |
| `tailwindcss` & `@tailwindcss/vite` (`^4.1.0`) | `devDependencies` | Framework CSS utility-first tạo bố cục responsive, bảng dữ liệu và thẻ KPI. |
| `tsx` (`^4.19.3`) | `devDependencies` | Trình thực thi trực tiếp file TypeScript (`tsx server.ts` và `tsx --test ...`) không cần bước biên dịch trung gian. |
| `typescript` (`^5.8.2`) & `@types/*` | `devDependencies` | Kiểm tra kiểu tĩnh (`npm run lint` → `tsc --noEmit`) cho toàn bộ mã nguồn TS/TSX. |

---

### 4.2. Phân biệt môi trường Shell (PowerShell vs Git Bash vs K8s Pod)

Trên **Windows**, việc chọn đúng shell cho từng lệnh là rất quan trọng:

1. **Windows PowerShell (Terminal mặc định của Windows / VS Code)**:
   - Dùng để chạy các lệnh: `npm ...`, `python ...`, `docker build ...`, `kubectl ...`, `helm ...`, `Start-Process kubectl port-forward ...`, thiết lập biến môi trường `$env:VAR = "..."`.
   - Cũng có thể gọi script `.sh` trực tiếp từ PowerShell bằng cú pháp: `& "C:\Program Files\Git\bin\bash.exe" scripts/<ten_script>.sh`.
2. **Git Bash (`C:\Program Files\Git\bin\bash.exe`) hoặc Linux/macOS Bash**:
   - Dùng để chạy trực tiếp các file `.sh` (`scripts/bootstrap.sh`, `scripts/deploy_streaming.sh`, `scripts/reset_state.sh`, `scripts/run_in_cluster.sh`, `chaos/kill_*.sh`) vốn sử dụng cú pháp Bash (`set -euo pipefail`, `export`, `source`).
   - **Không dùng WSL bash để chạy `kubectl` nếu cụm chạy trên Windows Docker Desktop**, trừ khi đã đồng bộ kubeconfig sang WSL; **Git Bash** dùng chung `C:\Users\<User>\.kube\config` với Windows nên an toàn nhất.
3. **Bên trong Pod Kubernetes (qua `scripts/run_in_cluster.sh`)**:
   - Trên Windows, máy host thường cài Java 23+ (gây lỗi `UnsupportedOperationException: getSubject` với Spark 3.5.1) và không phân giải được tên miền DNS nội bộ của Kafka (`gdelt-kafka-broker-0.gdelt-kafka-brokers.gdelt.svc:9092`).
   - Do đó mọi tác vụ Spark (`init-iceberg`, `backfill`, `baseline`, `verify-consistency`, `verify-batch`) và tác vụ ghi vào Kafka (`replay`, `burst`, `probe`) trên Windows **nên chạy bên trong cụm K8s** thông qua `scripts/run_in_cluster.sh` (sử dụng sẵn image `gdelt/spark:dev` và `gdelt/python:dev`).

---

### 4.3. Luồng A — Chạy nhanh chế độ Mock & Kiểm thử Offline (Không cần Docker/K8s)

Phù hợp để kiểm tra mã nguồn, chạy unit tests và trải nghiệm toàn bộ giao diện Web Console trong ~2 phút.

#### Bước A1 — Tạo môi trường ảo Python & cài thư viện Python
- **Shell chạy:** `Windows PowerShell` (hoặc `Linux/macOS Bash`) tại thư mục gốc `gdelt_stream/`.
- **Lệnh:**
  ```powershell
  # Windows PowerShell
  python -m venv .venv
  .\.venv\Scripts\Activate.ps1
  pip install -r requirements.txt
  ```
  *(Linux/macOS Bash: `python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`)*  
  *(Nếu PowerShell báo lỗi chặn script `Activate.ps1`, chạy 1 lần: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.)*
- **Ý nghĩa:** Tạo môi trường Python cô lập `.venv` và cài toàn bộ 11 thư viện trong `requirements.txt`.
- **Kết quả kỳ vọng:** Dòng nhắc terminal có tiền tố `(.venv)`, lệnh `pip install` kết thúc với `Successfully installed ...` không có lỗi đỏ.

#### Bước A2 — Cài đặt thư viện Node.js cho Web Console
- **Shell chạy:** `Windows PowerShell` (hoặc `Bash`).
- **Lệnh:**
  ```powershell
  npm install
  ```
- **Ý nghĩa:** Tải và cài các gói React, Express, Vite, Tailwind, TypeScript, `tsx` vào thư mục `node_modules/`.
- **Kết quả kỳ vọng:** Xuất hiện dòng `added XXX packages in Xs` và không có `ERR!`.

#### Bước A3 — Chạy toàn bộ Unit Tests & Kiểm định ngân sách tài nguyên
- **Shell chạy:** `Windows PowerShell` (hoặc `Bash`, đã kích hoạt `.venv`).
- **Lệnh:**
  ```powershell
  python -m unittest -v tests/unit/test_core_logic.py
  python scripts/check_budget.py laptop
  python scripts/check_budget.py small
  python scripts/check_budget.py medium
  npm run lint
  npm run test:ts
  ```
- **Ý nghĩa:**
  - `unittest`: kiểm tra 23 bất biến kiến trúc Python/SQL/YAML/K8s.
  - `check_budget.py`: xác nhận 3 hồ sơ tài nguyên không vượt giới hạn CPU/RAM trừ headroom.
  - `npm run lint`: kiểm tra kiểu TypeScript nghiêm ngặt (`tsc --noEmit`).
  - `npm run test:ts`: chạy 9 unit test của logic analytics & topology phía Web Console.
- **Kết quả kỳ vọng:**
  - `Ran 23 tests ... OK`
  - `laptop`: `TOTAL cpu= 4.65/10.8  mem= 10.5/11.7GB` (không báo `OVER BUDGET`)
  - `small`: `TOTAL cpu=14.25/16.0  mem= 32.0/38.4GB`
  - `medium`: `TOTAL cpu=23.50/25.6  mem= 81.0/89.6GB`
  - `npm run lint`: không in lỗi, exit code `0`.
  - `npm run test:ts`: `# pass 9`, `# fail 0`.

#### Bước A4 — Khởi chạy Web Console Dashboard (chế độ Mock)
- **Shell chạy:** `Windows PowerShell` (hoặc `Bash`).
- **Lệnh:**
  ```powershell
  npm run dev
  ```
- **Ý nghĩa:** Khởi động Express + Vite dev server (`server.ts`) trên cổng `3000`.
- **Kết quả kỳ vọng:**
  - Terminal in: `GDELT Streaming Analytics server listening on http://0.0.0.0:3000`.
  - Mở trình duyệt tại `http://localhost:3000`: thấy giao diện **News Attention** mặc định ở chế độ **`Mock`**, chuyển được qua cả 6 tab, bấm **`Inject burst`** thấy chủ đề nhảy lên đầu bảng với `Burst alert`, và tab **`Pipeline Flow`** có các gói tin di chuyển sống động qua 6 phân vùng.

---

### 4.4. Luồng B — Triển khai Full Stack chế độ Live trên Kubernetes

#### Bước B1 — Cài công cụ & bật Kubernetes trên Docker Desktop
- **Shell chạy:** `Windows PowerShell`.
- **Lệnh:**
  ```powershell
  # Cài Helm nếu chưa có
  winget install Helm.Helm
  # Đóng mở lại PowerShell rồi kiểm tra toàn bộ công cụ:
  docker --version; kubectl version --client; helm version --short; python --version; node -v
  ```
  Sau đó bật **Docker Desktop → Settings → Kubernetes → Kubeadm → Enable Kubernetes**, rồi kiểm tra cụm:
  ```powershell
  kubectl config use-context docker-desktop
  kubectl get nodes
  ```
- **Ý nghĩa:** Xác nhận toàn bộ toolchain sẵn sàng và `kubectl` đang trỏ đúng cụm Kubernetes local.
- **Kết quả kỳ vọng:** Cả 5 công cụ in số phiên bản; `kubectl get nodes` in node `docker-desktop` ở trạng thái **`Ready`**.
  *(Mẹo máy 8 GB RAM: tạo `C:\Users\<TenUser>\.wslconfig` với `memory=6GB` và `swap=4GB`, chạy `wsl --shutdown` rồi bật lại Docker Desktop.)*

#### Bước B2 — Tạo file cấu hình môi trường `.env`
- **Shell chạy:** `Windows PowerShell` (Linux/Bash dùng `cp .env.example .env`).
- **Lệnh:**
  ```powershell
  Copy-Item .env.example .env
  Get-Content .env
  ```
- **Ý nghĩa:** Tạo file `.env` (chứa mật khẩu ClickHouse `gdelt_ch_pass`, MinIO `minioadmin`/`minioadmin123`, DNS nội bộ `*.gdelt.svc.cluster.local`). File này sẽ được `bootstrap.sh` nạp vào Kubernetes Secret `gdelt-secrets` cho toàn bộ pod trong cụm.
- **Kết quả kỳ vọng:** File `.env` có đủ 10 dòng biến không để trống (`CLICKHOUSE_HOST`, `CLICKHOUSE_PORT=8123`, `CLICKHOUSE_USER=default`, `CLICKHOUSE_PASSWORD=gdelt_ch_pass`, `S3_ENDPOINT`, `S3_BUCKET=gdelt`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `PROMETHEUS_URL`, `RUN_ID`).

#### Bước B3 — Build 2 Docker Images (`gdelt/spark:dev` và `gdelt/python:dev`)
- **Shell chạy:** `Windows PowerShell` (hoặc `Bash`).
- **Lệnh:**
  ```powershell
  docker build -f infra/docker/spark.Dockerfile -t gdelt/spark:dev .
  docker build -f infra/docker/python.Dockerfile -t gdelt/python:dev .
  ```
  *(Chỉ khi dùng `kind` CLI riêng mới cần chạy thêm: `kind load docker-image gdelt/spark:dev gdelt/python:dev`. Với Docker Desktop Kubeadm không cần load.)*
- **Ý nghĩa:**
  - Image `gdelt/spark:dev`: đóng gói Spark 3.5.1 + 8 file JAR connector + mã nguồn Spark jobs.
  - Image `gdelt/python:dev`: đóng gói Python 3.11 + `requirements.txt` + mã nguồn Ingestion/Serving.
- **Kết quả kỳ vọng:** Cả 2 lệnh kết thúc `FINISHED` / `naming to docker.io/gdelt/...:dev done`; trong log build Spark có dòng `spark-python-deps-ok`. Kiểm tra lại bằng `docker images | Select-String gdelt` thấy đủ 2 image.

#### Bước B4 — Triển khai toàn bộ hạ tầng Kubernetes (`bootstrap.sh`)
- **Shell chạy:** `Windows PowerShell` (gọi qua **Git Bash**), hoặc chạy trực tiếp `bash scripts/bootstrap.sh` trên `Git Bash` / `Linux Bash`.
- **Lệnh:**
  ```powershell
  & "C:\Program Files\Git\bin\bash.exe" scripts/bootstrap.sh
  # (Máy 8 GB RAM) Tắt CronJob compaction định kỳ để nhường ~1.5 GB RAM cho Spark Streaming:
  kubectl -n gdelt delete scheduledsparkapplication gdelt-maintenance --ignore-not-found
  # Chờ ClickHouse sẵn sàng và kiểm tra toàn bộ pod:
  kubectl -n gdelt rollout status deployment/clickhouse
  kubectl -n gdelt get pods
  kubectl -n monitoring get pods
  ```
- **Ý nghĩa:** Cài Namespace/Quota, Secrets, Strimzi Kafka Operator + cụm Kafka KRaft + topic `gdelt.events.raw`, MinIO, Kubeflow Spark Operator + RBAC, ClickHouse 24.8, Prometheus + Grafana và FastAPI `serving-api`.
- **Kết quả kỳ vọng:**
  - `bootstrap.sh` in dòng cuối: `next: make init-clickhouse ; make init-iceberg ; make deploy-streaming`.
  - `deployment "clickhouse" successfully rolled out`.
  - Toàn bộ pod trong namespace `gdelt` (`strimzi-cluster-operator`, `gdelt-kafka-broker-0`, `gdelt-kafka-entity-operator`, `minio`, `spark-operator-controller`, `spark-operator-webhook`, `clickhouse`, `serving-api`) đạt trạng thái `Running` (`1/1` hoặc `2/2` Ready).

#### Bước B5 — Khởi tạo Schema ClickHouse (Database `gdelt` & 8 bảng)
- **Shell chạy:** `Windows PowerShell` (Linux/Bash: `kubectl -n gdelt exec -i svc/clickhouse -- clickhouse-client --user default --password gdelt_ch_pass --multiquery < serving/clickhouse/001_schema.sql`).
- **Lệnh:**
  ```powershell
  Get-Content serving/clickhouse/001_schema.sql -Raw | kubectl -n gdelt exec -i svc/clickhouse -- clickhouse-client --user default --password gdelt_ch_pass --multiquery
  # Kiểm tra 8 bảng đã tạo:
  kubectl -n gdelt exec svc/clickhouse -- clickhouse-client --user default --password gdelt_ch_pass --query "SHOW TABLES FROM gdelt"
  ```
- **Ý nghĩa:** Tạo database `gdelt`, 3 bảng phân tích (`gold_event_windows`, `baseline_slot`, `bursts`) và 5 bảng telemetry (`ops_stream_progress`, `ops_latency`, `ops_canary`, `ops_chaos`, `ops_replay_clock`).
- **Kết quả kỳ vọng:** Lệnh `SHOW TABLES FROM gdelt` liệt kê đủ 8 bảng: `baseline_slot`, `bursts`, `gold_event_windows`, `ops_canary`, `ops_chaos`, `ops_latency`, `ops_replay_clock`, `ops_stream_progress`.

#### Bước B6 — Mở Port-Forward từ máy Host vào cụm Kubernetes & Kiểm tra kết nối
- **Shell chạy:** `Windows PowerShell` (trên Linux/Bash dùng `kubectl ... &` ở cuối mỗi dòng).
- **Lệnh:**
  ```powershell
  Get-Process kubectl -ErrorAction SilentlyContinue | Stop-Process -Force
  Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/clickhouse 8123:8123 19000:9000"
  Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/minio 9000:9000 9001:9001"
  Start-Process kubectl -ArgumentList "-n gdelt port-forward svc/gdelt-kafka-kafka-bootstrap 9092:9092"
  Start-Process kubectl -ArgumentList "-n monitoring port-forward svc/monitoring-kube-prometheus-grafana 3001:80"
  Start-Process kubectl -ArgumentList "-n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090"
  Start-Sleep -Seconds 3

  # Kiểm tra ClickHouse HTTP 8123
  Invoke-RestMethod -Uri "http://127.0.0.1:8123/?query=SELECT%201" -Headers @{
    "X-ClickHouse-User" = "default"
    "X-ClickHouse-Key"  = "gdelt_ch_pass"
  }
  ```
- **Ý nghĩa:** Mở 5 đường hầm mạng ánh xạ các dịch vụ trong K8s về `127.0.0.1` (cổng native ClickHouse chuyển sang `19000` để không xung đột cổng `9000` của MinIO).
- **Kết quả kỳ vọng:** `Invoke-RestMethod` trả về đúng số **`1`** (không có lỗi `403 Forbidden` hay `connection refused`).

#### Bước B7 — Export biến môi trường Host, Tải dữ liệu GDELT & Đo hồ sơ dữ liệu
- **Shell chạy:** `Windows PowerShell` (đã kích hoạt `.venv`).
- **Lệnh:**
  ```powershell
  $env:CLICKHOUSE_HOST = "127.0.0.1"; $env:CLICKHOUSE_PORT = "8123"; $env:CLICKHOUSE_NATIVE_PORT = "19000"
  $env:CLICKHOUSE_USER = "default";   $env:CLICKHOUSE_PASSWORD = "gdelt_ch_pass"
  $env:S3_ENDPOINT = "http://127.0.0.1:9000"; $env:S3_BUCKET = "gdelt"
  $env:S3_ACCESS_KEY = "minioadmin";  $env:S3_SECRET_KEY = "minioadmin123"
  $env:PIPELINE__kafka__bootstrap = "127.0.0.1:9092"
  $env:PROMETHEUS_URL = "http://127.0.0.1:9090"; $env:RUN_ID = "live-run-01"

  # Tải 7 ngày dữ liệu GDELT 2.0 vào MinIO raw/ (khuyến nghị mở rộng thành 28 ngày: --end 2025-01-29 cho baseline đủ 4 tuần)
  python -m ingestion.gdelt_downloader --start 2025-01-01 --end 2025-01-08

  # Đo thống kê dung lượng, mật độ dòng và tỉ lệ bản ghi lỗi -> results/dataset_profile.json
  python scripts/measure_dataset.py --sample 50 --out results/dataset_profile.json
  ```
- **Ý nghĩa:** Tải song song file zip gốc từ GDELT vào vùng `raw/` bất biến (xác thực MD5, ghi manifest), sau đó sinh báo cáo thống kê bộ dữ liệu.
- **Kết quả kỳ vọng:**
  - `gdelt_downloader`: in `671 files in range` → `671 new, 0 skipped, 0 failed` (chạy lại lần 2 sẽ báo `0 new, 671 skipped, 0 failed`).
  - `measure_dataset.py`: in JSON với `"total_files": 671`, `"est_total_rows": ~639758`, `"rows_per_15m_file": ~953.4`, `"live_rate_eps": ~1.06`, `"sampled_malformed_pct": 0.0`.

#### Bước B8 — Khởi tạo bảng Iceberg, Backfill Silver & Tính Baseline 672 slots (trong K8s Pod)
- **Shell chạy:** `Windows PowerShell` gọi **Git Bash** → tự tạo pod Spark tạm trong cụm Kubernetes.
- **Lệnh:**
  ```powershell
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh init-iceberg
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh backfill 2025-01-01 2025-01-08
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh baseline
  ```
  *(Linux/macOS có Spark 3.5 + Java 17 local vẫn nên dùng `bash scripts/run_in_cluster.sh ...` để bảo đảm nhất quán môi trường JAR).*
- **Ý nghĩa:**
  1. `init-iceberg`: chạy `storage/init_iceberg.py` tạo 7 bảng Iceberg v2 trên MinIO.
  2. `backfill`: chạy `batch/backfill_job.py` đọc 671 file zip từ `raw/` → parse/dedup → ghi `gdelt.silver.events`.
  3. `baseline`: chạy `batch/baseline_job.py` tính trung bình/độ lệch chuẩn cho 672 weekly slots trên `15m`/`1h`/`24h` → ghi Iceberg `gdelt.baseline.slot` và hoán đổi nguyên tử vào ClickHouse `gdelt.baseline_slot`.
- **Kết quả kỳ vọng:**
  - Mỗi lệnh kết thúc bằng `[cluster] OK: gdelt-<task> succeeded.`
  - Xác nhận ClickHouse đã có baseline:
    ```powershell
    kubectl -n gdelt exec svc/clickhouse -- clickhouse-client --user default --password gdelt_ch_pass --query "SELECT window_len, count() FROM gdelt.baseline_slot GROUP BY window_len"
    ```
    → Phải thấy số dòng `> 0` cho cả `15m`, `1h`, `24h`.

#### Bước B9 — Triển khai các Job Spark Structured Streaming
- **Shell chạy:** `Windows PowerShell` (gọi Git Bash).
- **Lệnh:**
  ```powershell
  # Máy laptop 8 GB RAM: chạy nhánh cốt lõi silver + gold_15m
  $env:PROFILE = "laptop"
  $env:JOBS = "silver gold_15m"
  & "C:\Program Files\Git\bin\bash.exe" scripts/deploy_streaming.sh

  # (Nếu máy >= 16 GB RAM / cụm small: đặt $env:PROFILE = "small" và xóa $env:JOBS để chạy đủ cả 5 job bronze/silver/gold_15m/1h/24h)

  # Kiểm tra trạng thái:
  kubectl -n gdelt get sparkapplications
  kubectl -n gdelt get pods -l spark-role=driver
  kubectl -n gdelt get pods -l spark-role=executor
  ```
- **Ý nghĩa:** Render manifest `SparkApplication` từ profile và triển khai các luồng Spark Structured Streaming kết nối Kafka → Iceberg Silver → Iceberg Gold + ClickHouse.
- **Kết quả kỳ vọng:** Script in `[ready] gdelt-silver`, `[ready] gdelt-gold-15m`; lệnh `kubectl get sparkapplications` hiển thị cột `STATE` là **`RUNNING`**, các pod driver & executor đều `1/1 Running`.

#### Bước B10 — Chạy Replay, Mở Web Console Live & Demo Tiêm Burst (3 Tab Terminal song song)

- **Tab 1 (`Windows PowerShell` — chạy Replay Producer bên trong K8s Pod):**
  ```powershell
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh replay 900 2025-01-01T00:00:00Z 2025-01-08T00:00:00Z
  ```
  - **Ý nghĩa:** Phát các file zip lịch sử vào Kafka ở tốc độ `900×` (1 file 15 phút mỗi giây) và liên tục cập nhật `gdelt.ops_replay_clock`.
  - **Kết quả kỳ vọng:** Log in liên tục từng file đã gửi: `raw/events/2025/01/01/20250101000000.export.CSV.zip sent_total=... rate=.../s`.

- **Tab 2 (`Windows PowerShell` — chạy Web Console ở chế độ Live):**
  ```powershell
  $env:CLICKHOUSE_HOST = "127.0.0.1"; $env:CLICKHOUSE_PORT = "8123"
  $env:CLICKHOUSE_USER = "default";   $env:CLICKHOUSE_PASSWORD = "gdelt_ch_pass"
  npm run dev
  ```
  - **Ý nghĩa:** Khởi động Web Console tại `http://localhost:3000` kết nối ClickHouse thật qua port-forward `8123`.
  - **Kết quả kỳ vọng:** Mở `http://localhost:3000` → bấm nút chuyển **`Live`** ở góc trên phải → vào **`Pipeline Runner`** bấm **`Check`** thấy `ClickHouse: 127.0.0.1:8123` màu xanh → quay lại **`News Attention`** và **`Pipeline Flow`** thấy số liệu `events`, `input_rps`, `state_rows` cập nhật thật từ ClickHouse.
  - Ngoài ra có thể mở Grafana tại `http://localhost:3001` (user `admin`, lấy mật khẩu bằng: `kubectl -n monitoring get secret monitoring-kube-prometheus-grafana -o jsonpath="{.data.admin-password}" | ForEach-Object { [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($_)) }`) và import 2 file JSON trong `observability/grafana/dashboards/`.

- **Tab 3 (`Windows PowerShell` — Demo tiêm sự kiện Burst & đo Canary E2E):**
  ```powershell
  # Bơm 800 sự kiện Ukraine (UP) / CAMEO 190 đồng bộ event-time của replay
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh burst UP 190 800

  # Đo độ trễ E2E canary mỗi 30s trong 300s (ghi vào gdelt.ops_canary)
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh probe 30 300
  ```
  - **Ý nghĩa:** Tạo đột biến sự kiện tổng hợp trên đúng dòng thời gian replay để kiểm chứng phát hiện burst end-to-end, và đo thời gian từ khi phát Kafka tới khi truy vấn thấy trên ClickHouse.
  - **Kết quả kỳ vọng:**
    - `burst`: in `injected 800 events country=UP code=190 event_time=2025-01-...`; sau 15–30s trên Web Console (`News Attention`, cửa sổ `15m`) xuất hiện **`Ukraine (UP) / Fight 19 / 190`** đứng đầu bảng với nhãn đỏ **`Burst alert`** (`Z-score >= 3.0`).
    - `probe`: in các dòng `canary <id> window=15m e2e=<N> ms`.

---

### 4.5. Luồng C — Kiểm chứng tính đúng đắn & Chạy 4 Thí nghiệm (Exp 1–4)

> **Điều kiện tiên quyết:** Đảm bảo 5 tunnel Port-Forward ở Bước B6 đang chạy và các biến môi trường Host (`CLICKHOUSE_*`, `S3_*`, `PROMETHEUS_URL=http://127.0.0.1:9090`) đã được export trong cửa sổ PowerShell hiện tại.

#### Bước C1 — Kiểm toán nhất quán & đối chiếu `Stream == Batch`
- **Shell chạy:** `Windows PowerShell` (gọi Git Bash → chạy pod Spark trong cụm).
- **Lệnh:**
  ```powershell
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-consistency
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-batch 15m
  # (Nếu có chạy gold_1h và gold_24h, chạy thêm:)
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-batch 1h
  & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh verify-batch 24h
  ```
- **Ý nghĩa:** Kiểm tra không mất/không trùng qua 4 tầng (`verify_consistency.py`) và chứng minh kết quả streaming khớp tuyệt đối với tính toán lại bằng batch trên các cửa sổ đã đóng (`verify_stream_vs_batch.py`).
- **Kết quả kỳ vọng:**
  - `verify-consistency`: JSON báo `"offset_gaps(loss)": 0`, `"silver_dup_ids": 0`, `"gold_dup_keys": 0`, và `"row_diff": 0`, `"event_diff": 0` trong `clickhouse_cross_check`.
  - `verify-batch`: JSON báo `"mismatched": 0`, `"max_events_diff": 0`, `"max_tone_diff": 0.0` và kết thúc `OK: gdelt-verify-batch-15m succeeded`.

#### Bước C2 — Chạy Exp 1 (Throughput), Exp 2 (Window Size) & Exp 3 (Scale-out)
- **Shell chạy:** `Windows PowerShell` (đã kích hoạt `.venv` và export biến môi trường Host). *Lưu ý: trên Windows, `run_experiment.py` tự động gọi Git Bash cho `reset_state.sh`/`deploy_streaming.sh` và tự chạy pod `replay`/`probe` bên trong cụm K8s.*
- **Lệnh:**
  ```powershell
  # Exp 1: Quét tốc độ replay [200, 500, 1000, 2000, 4000] eps
  python -m experiments.run_experiment experiments/specs/exp1_throughput.yaml
  python -m experiments.analysis.plot_results results/exp1_throughput/summary.csv

  # Exp 2: So sánh 3 cửa sổ trượt [15m, 1h, 24h] ở 500 eps
  python -m experiments.run_experiment experiments/specs/exp2_window_size.yaml
  python -m experiments.analysis.plot_results results/exp2_window_size/summary.csv

  # (Tùy chọn Exp 2 trục 2: so sánh độ trượt slide_minutes [5, 15, 60])
  python -m experiments.run_experiment experiments/specs/exp2_window_size.yaml --extra

  # Exp 3: Scale-out [1, 2, 4] executors (CHỈ chạy trên cụm >= 26 CPU / 90 GB RAM sau khi tăng ResourceQuota trong infra/k8s/00-namespace.yaml)
  python -m experiments.run_experiment experiments/specs/exp3_scaleout.yaml
  python -m experiments.analysis.plot_results results/exp3_scaleout/summary.csv
  ```
- **Ý nghĩa:** Tự động chạy toàn bộ vòng lặp reset → deploy → warmup → đo steady-state → thu ClickHouse/Prometheus → lưu JSON/CSV → vẽ 3 biểu đồ báo cáo `summary.png`.
- **Kết quả kỳ vọng:**
  - Sinh file `results/exp1_throughput/summary.csv` & `summary.png` (có đủ `input_rps > 0`, `processed_rps > 0`, `e2e_p95_ms`, `cpu_cores`, `mem_gb` ở tất cả các mức rate, không có điểm sụt `0`).
  - Sinh file `results/exp2_window_size/summary.csv` & `summary.png` (so sánh rõ `state_bytes`, `trigger_ms_p95`, `e2e_p95_ms` giữa `15m`, `1h`, `24h`).
  - Exp 3 sinh `results/exp3_scaleout/summary.csv` & `summary.png` chứa cột `speedup` và `efficiency`.

#### Bước C3 — Chạy Exp 4 (Fault Tolerance / Chaos Engineering)
- **Shell chạy:** `Windows PowerShell` (đã kích hoạt `.venv` và export biến môi trường Host).
- **Lệnh:**
  ```powershell
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_gold15
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_driver_silver
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_clickhouse

  # (Chỉ chạy kill_kafka_broker sau khi nâng KafkaNodePool.replicas=3, replication.factor=3, min.insync.replicas=2)
  # python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_kafka_broker
  ```
- **Ý nghĩa:** Phát luồng 500 eps, cưỡng bức xóa pod mục tiêu ở giây thứ `60`, để hệ thống tự phục hồi tới giây `180`, sau đó tự đo `recovery_time`, kiểm toán mất/trùng (`verify_consistency.py`) và đối chiếu `stream_vs_batch_15m`.
- **Kết quả kỳ vọng:** Mỗi kịch bản xuất file JSON `results/exp4_failure/exp4_failure_<scenario>.json` và in ra màn hình:
  - `verify`: `offset_gaps(loss): 0`, `silver_dup_ids: 0`, `gold_dup_keys: 0`, `clickhouse_cross_check.15m.row_diff: 0`, `event_diff: 0`.
  - `stream_vs_batch_15m`: `exit_code: 0` (hoặc `mismatched: 0`).
  - `recovery`: có `time_to_first_batch_s` (lưu ý kiểm tra xem có bị `null` hay nhiễu `< 1s` như đã cảnh báo ở Phần 1.3 hay không).

---

### 4.6. Luồng D — Dừng hệ thống & Reset trạng thái an toàn

#### Bước D1 — Dừng các Spark Streaming Jobs (giữ nguyên toàn bộ dữ liệu)
- **Shell chạy:** `Windows PowerShell` (hoặc `Bash`).
- **Lệnh:**
  ```powershell
  kubectl -n gdelt delete sparkapplication --all
  ```
- **Ý nghĩa:** Dừng toàn bộ job Spark đang chạy để giải phóng CPU/RAM mà không xóa bảng Iceberg, ClickHouse hay MinIO `raw/`.
- **Kết quả kỳ vọng:** In `sparkapplication.sparkoperator.k8s.io "gdelt-..." deleted`, các pod driver/executor biến mất khỏi `kubectl -n gdelt get pods`.

#### Bước D2 — Reset sạch trạng thái động (bảo toàn `raw/` và `baseline`)
- **Shell chạy:** `Windows PowerShell` (gọi Git Bash).
- **Lệnh:**
  ```powershell
  $env:INIT_IN_CLUSTER = "1"
  & "C:\Program Files\Git\bin\bash.exe" scripts/reset_state.sh
  ```
- **Ý nghĩa:** Xóa `SparkApplication`, xóa `checkpoints/` và `warehouse/{bronze,silver,gold}/` trên MinIO (bảo toàn tuyệt đối `raw/` và `warehouse/baseline/`), tái tạo sạch `KafkaTopic gdelt.events.raw`, `TRUNCATE` ClickHouse `gold_event_windows` & `bursts` (giữ `baseline_slot` và `ops_*`), và tạo lại các bảng Iceberg trống.
- **Kết quả kỳ vọng:** In số đối tượng đã xóa cho 4 tiền tố `checkpoints/`, `warehouse/bronze/`, `warehouse/silver/`, `warehouse/gold/`, in `Truncated ClickHouse serving tables`, và pod `gdelt-init-iceberg` hoàn tất không lỗi.

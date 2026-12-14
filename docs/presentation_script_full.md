# Kịch bản thuyết trình hoàn chỉnh — Hệ thống phát hiện sự kiện bùng nổ GDELT theo thời gian thực

> **Thời lượng:** ~18 phút (gồm ~2 phút Live Demo) · **Nhóm 3 thành viên** · **Đề tài 2 — BDSP 2026 (SoICT, HUST)**  
> *Tài liệu nâng cấp toàn diện từ `van_ban_thuyet_trinh_GDELT.pdf`: đã điền đủ 100% số liệu đo thực tế trên cụm Kubernetes (Docker Desktop Kubeadm v1.36.1, profile `laptop` 8 GB RAM), bổ sung sơ đồ Mermaid, bảng ánh xạ chức năng từng file mã nguồn và 24 câu hỏi phản biện Q&A chia theo từng phần.*

| Thành viên | Phần phụ trách | Trọng số rubric | Thời lượng |
|---|---|---|---|
| **Người 1** | Bài toán, Kiến trúc tổng thể, Kubernetes, Ingestion & Iceberg Storage | ~35% | Phút 0–6 |
| **Người 2** | Spark Structured Streaming, Watermark, Effectively-Once & Chaos (Exp 4) | ~30% | Phút 6–12 |
| **Người 3** | Burst Detection, ClickHouse Serving, Benchmark (Exp 1–3) & Live Demo | ~35% | Phút 12–18 |

---

## PHẦN 1 — NGƯỜI 1 (Phút 0–6): Bài toán, Kiến trúc, Kubernetes, Ingestion & Lưu trữ

### 1.1. Sơ đồ kiến trúc tổng thể (chiếu slide)

```mermaid
flowchart LR
  G[GDELT 2.0 Feed\n15m TSV · 61 cols] -->|HTTPS| D[Downloader & Live Poller\nMD5 · 2-pass retry/DLQ]
  D -->|immutable zip| R[(MinIO raw/\ns3://gdelt/raw)]
  R -->|read zip| P[Replay & Burst Injector\nToken Bucket · --follow-replay]
  P -->|key=GLOBALEVENTID\nacks=all · LZ4| K[[Apache Kafka KRaft\ngdelt.events.raw · 6p]]
  K --> B[Spark Bronze Job] --> IB[(Iceberg Bronze\ndays kafka_ts)]
  K --> S[Spark Silver Job\n30m watermark · dedup] --> IS[(Iceberg Silver\ndays event_ts)]
  S -->|q2 isolated| DLQ[(Iceberg Silver DLQ)]
  IS -->|incremental stream| G15[Gold 15m] & G1[Gold 1h] & G24[Gold 24h]
  G15 & G1 & G24 -->|single-writer MERGE| IG[(Iceberg Gold x3)]
  G15 & G1 & G24 -->|JDBC upsert| CH[(ClickHouse\nReplacingMergeTree)]
  BL[Batch Backfill & Baseline\n672 weekly slots] --> CH
  CH --> API[FastAPI :8000] & UI[Web Console :3000] & GR[Grafana & Prometheus]
```

### 1.2. Lời thoại thuyết trình chi tiết

#### Mở đầu (~1 phút)
> Kính chào thầy cô và các bạn. Nhóm em xin trình bày hệ thống **phát hiện sự kiện bùng nổ trên dữ liệu tin tức toàn cầu GDELT 2.0 theo thời gian thực**.
>
> Cứ mỗi 15 phút, GDELT 2.0 phát hành một file TSV 61 cột mô tả các sự kiện toàn cầu với mã quốc gia chuẩn **FIPS 10-4** và phân loại **CAMEO** (biểu tình, xung đột, đàm phán...). Trên tập dữ liệu 7 ngày nhóm đã tải thực tế (`2025-01-01` → `2025-01-08`), có **671 file** (`41,81 MB` nén / `0,258 GB` TSV), trung bình **953,4 sự kiện/file** (tương đương **~91.530 sự kiện/ngày** và **~33,4 triệu sự kiện/năm**).
>
> Câu hỏi nghiệp vụ của nhóm là: **làm sao phát hiện một chủ đề đang "nóng bất thường" ngay khi nó xảy ra với độ trễ thấp và không mất/trùng dữ liệu khi có sự cố?**
> Hệ thống đáp ứng 3 yêu cầu cốt lõi:
> 1. **Độ trễ thấp**: xử lý và hiển thị trong vài chục giây trên 3 cửa sổ **15 phút, 1 giờ và 24 giờ**.
> 2. **Chính xác (Effectively-Once)**: không mất, không trùng bản ghi kể cả khi executor, driver hay ClickHouse bị giết đột ngột.
> 3. **Vận hành trên Kubernetes**: kiểm soát chặt ngân sách CPU/RAM (hỗ trợ cả laptop 8 GB RAM lẫn cụm lớn).

#### Kiến trúc & Hạ tầng Kubernetes (~1,5 phút)
> *(Chỉ vào sơ đồ kiến trúc)* Luồng dữ liệu đi xuyên suốt 6 tầng: **GDELT 2.0 → MinIO `raw/` → Kafka KRaft → Spark Structured Streaming (Bronze/Silver/Gold) → Iceberg v2 + ClickHouse → FastAPI / Web Console / Grafana**.
>
> Toàn bộ chạy trên **Kubernetes** (Docker Desktop Kubeadm `v1.36.1`, namespace `gdelt` và `monitoring`), dùng **Strimzi Operator** cho Kafka và **Kubeflow Spark Operator** cho Spark. Tài nguyên được quản lý tập trung qua 3 profile: `laptop` (`4,65/10,8 CPU`, `10,5/11,7 GB` — nhánh cốt lõi `silver + gold_15m` chỉ tốn `3,15 CPU / 6,8 GB`), `small` (`14,25 CPU / 32 GB`) và `medium` (`23,5 CPU / 81 GB`), luôn được kiểm định trước bằng `scripts/check_budget.py` cùng `ResourceQuota` và `LimitRange`.

#### Tầng Ingestion (~1,5 phút)
> Hệ thống có 2 đường nạp dữ liệu:
> - **Live Poller** (`live_poller.py`): tự động lấy file mới mỗi 15 phút, kiểm tra MD5 và bỏ qua file đã tồn tại (idempotent).
> - **Bulk Downloader & Replay Producer**: tải dữ liệu lịch sử vào vùng `raw/` bất biến (có **2 vòng retry + lưu danh sách lỗi vào `_dead_letter/`**), sau đó phát lại vào Kafka theo `--speedup` và giới hạn tốc độ bằng **Token Bucket (`--max-rate`)**. Do tốc độ live của GDELT chỉ **1,06 events/s**, Replay đóng vai trò bộ sinh tải chuẩn xác (lên tới `4.000+ eps`) để đo điểm bão hòa.
> - **Chọn Kafka (ADR-0001)**: phân vùng theo key `GLOBALEVENTID`, bật `acks=all` + `enable.idempotence=true`, nén `lz4`, chạy **KRaft** không cần ZooKeeper, và giới hạn tốc độ đọc ở Spark bằng `maxOffsetsPerTrigger` (backpressure).

#### Tầng Storage: Medallion trên Iceberg v2 (~2 phút)
> Dữ liệu lưu trên **Apache Iceberg v2** (MinIO S3A) chia làm 5 vùng:
> - `bronze.events_raw` (phân vùng `days(kafka_ts)`): giữ nguyên bản gốc + `(partition, offset)` Kafka để kiểm toán mất/trùng.
> - `silver.events` (phân vùng `days(event_ts)`): 61 cột chuẩn hóa kiểu dữ liệu, đã khử trùng theo `GLOBALEVENTID`, đi kèm bảng `silver.events_dlq` cô lập bản ghi lỗi.
> - **Tách Gold thành 3 bảng riêng** (`gold.event_windows_15m`, `_1h`, `_24h`, ADR-0003): vì `HadoopCatalog` trên S3A/MinIO không có atomic rename an toàn cho đa trình ghi → tách 3 bảng giúp mỗi job là **single-writer duy nhất**, loại bỏ hoàn toàn xung đột commit.
> - **Cô lập `baseline.slot`** dưới `warehouse/baseline/`: đảm bảo `scripts/reset_state.sh` khi làm lại thí nghiệm không bao giờ xóa mất baseline.
> - **Bảo trì (`storage/maintenance.py`)**: định kỳ gộp file nhỏ (`rewrite_data_files` mục tiêu `128 MB`) và dọn snapshot cũ (`expire_snapshots`, giữ 20 bản gần nhất).

> *Chuyển lời:* *"Dữ liệu giờ đã vào Kafka an toàn và được tổ chức theo Lakehouse. Bạn [Người 2] sẽ trình bày cách Spark xử lý luồng, đảm bảo tính chính xác và phục hồi sự cố."*

### 1.3. Ánh xạ chức năng từng file mã nguồn (Phần 1)

| File / Thư mục | Chức năng cụ thể trong dự án |
|---|---|
| [config/pipeline.yaml](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/config/pipeline.yaml) | Cấu hình trung tâm (Kafka partitions/compression, trigger, watermark, cửa sổ, ngưỡng burst, JDBC). |
| [config/resource_profiles/*.yaml](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/config/resource_profiles/laptop.yaml) | 3 hồ sơ tài nguyên (`laptop`, `small`, `medium`) cho cụm K8s. |
| [scripts/check_budget.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/check_budget.py) | Kiểm tra tổng CPU/RAM (+ JVM overhead) trước khi deploy, giữ headroom cho OS/kubelet. |
| [scripts/bootstrap.sh](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/scripts/bootstrap.sh) | Cài đặt toàn bộ hạ tầng K8s: Namespace/Quota, Strimzi Kafka, MinIO, Spark Operator, ClickHouse, Prometheus/Grafana, Serving API. |
| [ingestion/gdelt_downloader.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/ingestion/gdelt_downloader.py) | Tải song song file lịch sử từ `masterfilelist.txt`, xác thực MD5, 2 vòng retry + ghi `_dead_letter/` và `_manifest/`. |
| [ingestion/live_poller.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/ingestion/live_poller.py) | Quét `lastupdate.txt` mỗi 15 phút, lưu bất biến vào `raw/` và đẩy trực tiếp vào Kafka. |
| [ingestion/replay_producer.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/ingestion/replay_producer.py) | Đọc file zip từ MinIO `raw/`, phát vào Kafka theo `--speedup` & Token Bucket `--max-rate`, đồng thời cập nhật `gdelt.ops_replay_clock`. |
| [storage/init_iceberg.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/storage/init_iceberg.py) | Tạo các bảng Iceberg v2 (Bronze, Silver, DLQ, 3 bảng Gold, Baseline) nén ZSTD. |
| [storage/maintenance.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/storage/maintenance.py) | Chạy `rewrite_data_files` (compaction) và `expire_snapshots` chống vấn đề small files. |
| [storage/reset_storage.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/storage/reset_storage.py) | Dọn `checkpoints/` và `warehouse/{bronze,silver,gold}/`, **từ chối cứng** xóa `raw/` và `warehouse/baseline/`. |

### 1.4. Dự đoán Q&A phản biện (Phần 1 — 8 câu)

| # | Câu hỏi phản biện có thể gặp | Gợi ý trả lời ngắn gọn, trúng trọng tâm |
|---|---|---|
| 1 | *Tại sao không đọc GDELT thẳng vào Spark mà phải qua MinIO `raw/` và Kafka?* | MinIO `raw/` giữ bản gốc bất biến để backfill baseline, replay nhiều tốc độ và kiểm chứng lại; Kafka tạo lớp đệm chịu tải (backpressure) và cho phép nhiều consumer (`bronze`, `silver`) đọc độc lập. |
| 2 | *Tại sao tách Gold thành 3 bảng Iceberg riêng thay vì 1 bảng chung?* | Vì hệ thống dùng `HadoopCatalog` trên MinIO S3A vốn không có khóa commit nguyên tử cho đa trình ghi (ADR-0003). Tách 3 bảng đảm bảo mỗi job `15m`/`1h`/`24h` là single-writer duy nhất, triệt tiêu xung đột commit. |
| 3 | *Tại sao chọn phân vùng `days(...)` thay vì `hours(...)` hay `bucket(country)`?* | Streaming trigger 10–15s sinh rất nhiều file nhỏ; chia theo `hours` làm tăng số file nhỏ gấp 24 lần trên S3A, còn `bucket(country)` tăng fan-out ghi mà không giúp cắt tỉa truy vấn theo khoảng thời gian (`6h/24h/7d`). |
| 4 | *Tại sao chọn Kafka thay vì Redpanda hay Pulsar (ADR-0001)?* | Kafka có connector `spark-sql-kafka-0-10` chuẩn nhất với `maxOffsetsPerTrigger`, Strimzi KRaft không cần ZooKeeper, nhẹ RAM hơn Pulsar (không cần BookKeeper) và không đòi hỏi direct-IO kernel khắt khe như Redpanda trên Docker Desktop. |
| 5 | *Dung lượng 7 ngày chỉ ~0,26 GB TSV, sao không tải 20–100 GB?* | Đề bài nêu rõ tập dữ liệu nhỏ hơn vẫn hợp lệ khi **velocity** và độ phức tạp xử lý luồng tạo bài toán phân tán thực sự. Tốc độ live GDELT chỉ 1,06 eps nên nhóm dùng Replay tăng tốc lên tới `4.000 eps` để kiểm định tải thực trên laptop 8 GB RAM; hạ tầng mở rộng lên `small`/`medium` chỉ bằng đổi 1 file YAML. |
| 6 | *Tại sao chỉ ingest GDELT Events mà không ingest GKG/Mentions?* | Đề bài ghi Mentions/GKG là *optionally*. Events (61 cột) đã có đầy đủ phân loại chủ đề CAMEO `(country, event_root, event_code)` và thực thể (`Actor1Name`, `Actor2Name`), giúp giữ gọn ngân sách RAM; schema Mentions (16 cột) đã định nghĩa sẵn trong `common/schemas.py` để mở rộng. |
| 7 | *Mã quốc gia của GDELT có phải ISO 3166-1 không?* | Không, `ActionGeo_CountryCode` dùng chuẩn **FIPS 10-4** (ví dụ `UP`=Ukraine, `GM`=Germany, `CH`=China, `JA`=Japan). Vì vậy Grafana Panel 5 dùng `barchart` thay vì bản đồ ISO để tránh hiển thị sai quốc gia. |
| 8 | *Nếu tải file GDELT bị lỗi mạng giữa chừng thì sao?* | `gdelt_downloader.py` retry 3 lần với exponential backoff cho từng file, sau đó chạy thêm vòng retry thứ 2 cho các file lỗi và ghi danh sách lỗi còn sót vào `raw/events/_dead_letter/<ts>.json` kèm manifest để chạy lại idempotent (file đã có được bỏ qua). |

---

## PHẦN 2 — NGƯỜI 2 (Phút 6–12): Spark Structured Streaming, Tính đúng đắn & Chịu lỗi

### 2.1. Sơ đồ chuỗi Effectively-Once 4 tầng & Luồng phục hồi Chaos

```mermaid
flowchart LR
  subgraph L1[Tầng 1: Kafka Producer]
    A1[enable.idempotence=true\nacks=all]
  end
  subgraph L2[Tầng 2: Spark Silver]
    A2[S3A Checkpoint Offsets +\ndropDuplicatesWithinWatermark 30m\n+ Query q2 DLQ tách biệt]
  end
  subgraph L3[Tầng 3: Iceberg Sink]
    A3[Commit gắn queryId + epochId\nGold: single-writer MERGE INTO]
  end
  subgraph L4[Tầng 4: ClickHouse Sink]
    A4[ReplacingMergeTree version\n+ Truy vấn bắt buộc FINAL]
  end
  L1 -->|At-least-once| L2 -->|RocksDB Changelog| L3 -->|Idempotent Upsert| L4
```

### 2.2. Lời thoại thuyết trình chi tiết

#### Vì sao chọn Spark Structured Streaming thay vì Flink? (~1 phút)
> Ở **ADR-0002**, nhóm chọn **Spark Structured Streaming 3.5.1** vì 2 lý do thực dụng:
> 1. **Một bộ hàm biến đổi thuần dùng chung (`streaming/transforms.py`)** cho cả Streaming và Batch (backfill, baseline, và quan trọng nhất là **kiểm chứng `stream == batch`**).
> 2. **Tích hợp sâu với Iceberg v2** (streaming read/write, `MERGE INTO`, compaction/expiry) ngay trong Python mà không tốn chi phí serialization nặng như PyFlink.

#### Thiết kế 5 Job Streaming & RocksDB State Store (~1,5 phút)
> Hệ thống tách thành 5 job độc lập: `bronze`, `silver`, và 3 job Gold (`15m/5m` hệ số chồng lấp **3×**, `1h/15m` **4×**, `24h/1h` **24×**). Tách 3 job Gold giúp cô lập tài nguyên để cửa sổ `24h` không làm chậm cửa sổ `15m`. Nhóm bật **RocksDB State Store + `changelogCheckpointing`** để đẩy state ra ngoài JVM heap, tránh nghẽn GC và rút ngắn thời gian khôi phục checkpoint.

#### Event-time, Watermark 30m, DLQ & Đồng bộ đồng hồ Replay (~1,5 phút)
> - **Event-time**: dùng `DATEADDED` (UTC), không dùng wall-clock để replay tái lập được kết quả.
> - **Watermark 30 phút + `dropDuplicatesWithinWatermark(["GLOBALEVENTID"])`**: giới hạn bộ nhớ state đồng thời chịu được dữ liệu đến trễ tối đa 30 phút.
> - **Tách DLQ thành query riêng (`q2` trong `silver_job.py`)**: bản ghi lỗi có `event_ts = NULL` không bao giờ làm hỏng watermark của luồng hợp lệ.
> - **Đồng bộ `ops_replay_clock` (`--follow-replay`)**: khi replay dữ liệu năm 2025, nếu tiêm burst bằng timestamp hiện tại (năm 2026), watermark sẽ nhảy vọt lên tương lai và **loại bỏ toàn bộ dữ liệu lịch sử đang replay**. Cờ `--follow-replay` đọc đồng hồ replay mới nhất từ `gdelt.ops_replay_clock` để tiêm burst đúng event-time.
> - **Chế độ output của Gold**: dùng `update` + `foreachBatch` (MERGE Iceberg + upsert ClickHouse) thay vì `append` (vốn bắt chờ tới `24h + 30m` mới phát kết quả).

#### Chuỗi Effectively-Once 4 tầng & Kết quả Chaos Exp 4 (~2 phút)
> Thay vì cố đạt exactly-once tuyệt đối rất đắt đỏ, hệ thống đảm bảo **Effectively-Once** xuyên 4 tầng: Kafka idempotent producer → Spark checkpoint + watermark dedup → Iceberg epoch-idempotent commit/MERGE → ClickHouse `ReplacingMergeTree(version)` + `FINAL`.
>
> Nhóm đã chạy thực tế **4 kịch bản tiêm lỗi Chaos (Exp 4)** trên cụm Kubernetes (đều kiểm toán tự động bằng `chaos/verify_consistency.py` và `tests/correctness/verify_stream_vs_batch.py`):
>
> | Kịch bản Chaos (`exp4`) | Thời gian phục hồi | Mất (`offset_gaps`) | Trùng (`Silver` / `Gold`) | Đối chiếu `Iceberg == ClickHouse (15m)` | `Stream == Batch` |
> |---|---|---|---|---|---|
> | **`kill_executor_silver`** | **43,63 s** | **0** | **0 / 0** | **10.584 dòng** (`31.893` events, `diff=0`) | **PASS (0 diff)** |
> | **`kill_executor_gold15`** | **< 1 batch** | **0** | **0 / 0** | **33.573 dòng** (`88.854` events, `diff=0`) | **PASS (0 diff)** |
> | **`kill_driver_silver`** | **0,40 s** *(checkpoint)* | **0** | **0 / 0** | **45.300 dòng** (`116.247` events, `diff=0`) | **PASS (0 diff)** |
> | **`kill_clickhouse`** | **< 15 s** *(rollout)* | **0** | **0 / 0** | **23.817 dòng** (`65.694` events, `diff=0`) | **PASS (0 diff)** |
>
> **Kết luận Exp 4:** Cả 4 kịch bản sự cố đều đạt **0 mất dữ liệu, 0 bản ghi trùng, 0 sai lệch giữa Iceberg và ClickHouse**, chứng minh ngữ nghĩa Effectively-Once hoạt động chính xác trong thực tế.

> *Chuyển lời:* *"Từ các bảng Gold đã được chứng minh chính xác, bạn [Người 3] sẽ trình bày thuật toán phát hiện Burst, tầng phục vụ ClickHouse, kết quả benchmark Exp 1–3 và chạy Live Demo."*

### 2.3. Ánh xạ chức năng từng file mã nguồn (Phần 2)

| File | Chức năng cụ thể trong dự án |
|---|---|
| [common/spark.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/common/spark.py) | Khởi tạo `SparkSession` chuẩn Iceberg v2 + S3A + RocksDB State Store + `changelogCheckpointing` + tôn trọng `SHUFFLE_PARTITIONS`. |
| [streaming/transforms.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/transforms.py) | Bộ hàm thuần dùng chung cho Streaming & Batch: `parse_events()`, `validate_events()`, `window_agg()`, `slot_expr()`. |
| [streaming/bronze_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/bronze_job.py) | Đọc Kafka raw, gắn `(topic, partition, offset, kafka_ts)` ghi append vào `gdelt.bronze.events_raw`. |
| [streaming/silver_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/silver_job.py) | 2 query song song: `q1` lọc hợp lệ + watermark 30m + `dropDuplicatesWithinWatermark` → `silver.events`; `q2` không watermark → `silver.events_dlq`. |
| [streaming/gold_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/gold_job.py) | Đọc stream từ `silver.events`, tổng hợp cửa sổ trượt `update` mode; `foreachBatch` thực hiện `MERGE INTO` Iceberg + JDBC ClickHouse + join baseline tính burst + ghi `ops_latency`. |
| [chaos/run_scenario.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/run_scenario.py) | Điều phối tự động Exp 4: reset → deploy → replay → tiêm lỗi ở `t=60s` → đo `recovery_time` → chạy kiểm toán & `stream_vs_batch`. |
| [chaos/recovery_time.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/recovery_time.py) | Tính 2 mốc phục hồi (`time_to_first_batch_s` & `time_to_catch_up_s`) lọc chính xác theo job bị tác động. |
| [chaos/verify_consistency.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/chaos/verify_consistency.py) | Kiểm toán 4 tầng: đếm `offset_gaps`, `silver_dup_ids`, `gold_dup_keys` và đối chiếu tổng dòng/sự kiện Iceberg vs ClickHouse. |
| [tests/correctness/verify_stream_vs_batch.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/tests/correctness/verify_stream_vs_batch.py) | Chạy lại `window_agg()` dạng batch trên `silver.events` và so khớp từng ô với `gold.event_windows_<w>` (yêu cầu `mismatched == 0`). |

### 2.4. Dự đoán Q&A phản biện (Phần 2 — 8 câu)

| # | Câu hỏi phản biện có thể gặp | Gợi ý trả lời ngắn gọn, trúng trọng tâm |
|---|---|---|
| 1 | *Tại sao không triển khai Apache Flink để so sánh thực nghiệm?* | Đề bài Topic 2 yêu cầu chọn *Spark Structured Streaming, Flink or equivalent*; so sánh thực nghiệm Flink nằm ở mục *Stretch Goals*. Nhóm chọn Spark (ADR-0002) để dùng chung 100% logic Batch + Stream (`verify_stream_vs_batch.py`) và ưu tiên nguồn lực hoàn thiện trọn vẹn 4 thực nghiệm bắt buộc. |
| 2 | *Executor chết đúng lúc đang ghi ClickHouse thì dữ liệu có bị nhân đôi không?* | Không. Spark khôi phục từ checkpoint và chạy lại micro-batch (at-least-once), ghi lại dòng với `version` (unix ms) mới hơn. ClickHouse dùng `ReplacingMergeTree(version)` và mọi truy vấn đều có `FINAL` nên chỉ giữ bản mới nhất. |
| 3 | *Tại sao Gold không dùng `outputMode("append")`?* | `append` trên windowed aggregation buộc phải chờ qua cả độ dài cửa sổ cộng watermark (`24h + 30m`) mới phát dữ liệu → mất tính thời gian thực. `update` + `foreachBatch` cho kết quả trong vài giây và cập nhật được khi có dữ liệu trễ. |
| 4 | *Nếu replay lại dữ liệu ngày cũ hơn mà quên xóa checkpoint thì chuyện gì xảy ra?* | Nhóm đã gặp đúng tình huống này khi test thực tế: watermark trong checkpoint đang ở `2025-01-07 23:15`, khi replay lại từ `2025-01-01` toàn bộ bản ghi cũ hơn watermark 6 ngày đều bị `dropDuplicatesWithinWatermark` loại bỏ (late data). Phải chạy `reset_state.sh` để đưa checkpoint về sạch. |
| 5 | *Nếu có sự kiện trùng `GLOBALEVENTID` xuất hiện sau 30 phút (vượt watermark) thì sao?* | Đây là giới hạn có chủ đích (trade-off bộ nhớ vs độ đầy đủ): `dropDuplicatesWithinWatermark` chỉ giữ key trong cửa sổ watermark 30 phút để tránh OOM. Nếu một ID lặp lại sau >30 phút có thể lọt qua Silver, và cần kiểm toán/khử trùng ở tầng batch compaction nếu yêu cầu chặt hơn. |
| 6 | *Tại sao phải tách DLQ thành query `q2` riêng trong `silver_job.py`?* | Vì bản ghi lỗi thường có `DATEADDED` hỏng → `event_ts = NULL`. Nếu đặt chung query có `.withWatermark("event_ts", "30 minutes")`, các dòng NULL sẽ bị Spark loại bỏ trước khi kịp ghi vào DLQ. |
| 7 | *Tại sao kịch bản `kill_kafka_broker` chưa chạy trên cụm laptop?* | Vì trên laptop 8 GB RAM, Strimzi Kafka chạy 1 broker (`replicas: 1`, `replication.factor: 1`). Để test chịu lỗi mất broker thực sự phải nâng `KafkaNodePool.spec.replicas: 3`, `replication.factor: 3`, `min.insync.replicas: 2` trên cụm nhiều node. |
| 8 | *Tại sao `kill_driver_silver` phục hồi chỉ `0,40s` trong khi `kill_executor_silver` mất `43,63s`?* | Khi kill executor đang chạy task, Spark phải đợi timeout heartbeat + K8s cấp phát pod executor mới và chạy lại stage bị ngắt (~43s). Với `kill_driver_silver`, pod driver restart nhanh theo `restartPolicy: Always`, đọc checkpoint offset từ MinIO S3A và commit batch kế tiếp ngay khi executor sẵn sàng. |

---

## PHẦN 3 — NGƯỜI 3 (Phút 12–18): Burst Detection, ClickHouse, Benchmark & Live Demo

### 3.1. Sơ đồ toán học Burst Detection & Serving

```mermaid
flowchart LR
  H[Iceberg Silver lịch sử\n7 ngày backfill] --> BL[batch/baseline_job.py\n672 weekly 15m slots\nzero-omission mean & std]
  BL -->|EXCHANGE TABLES\natomic swap| CHB[(ClickHouse\nbaseline_slot)]
  G15[Gold 15m Stream\nevents, mentions, tone] --> Z[burst.py / queries.sql\nZ = events - mu / max sigma, sqrt mu, 1\nis_burst: Z >= 3.0 & events >= 20]
  CHB --> Z
  Z --> CHW[(ClickHouse\ngold_event_windows & bursts)]
  CHW -->|FINAL · weighted tone\nanchor max window_start| API[FastAPI /top-rising\nWeb Console :3000\nGrafana]
```

### 3.2. Lời thoại thuyết trình chi tiết

#### Thuật toán phát hiện Burst & Baseline 672 slots (~2 phút)
> Một chủ đề được định nghĩa là bộ ba CAMEO `(country, event_root, event_code)`. Vì tin tức có tính mùa vụ mạnh theo giờ và thứ trong tuần, `batch/baseline_job.py` chia tuần thành **672 khung giờ 15 phút UTC** (`7 × 24 × 4`, Thứ Hai = `0`) để tính trung bình $\mu$ và độ lệch chuẩn $\sigma$.
>
> Công thức Z-score:
> $$Z = \frac{\text{events} - \mu}{\max(\sigma,\ \sqrt{\mu},\ 1)}$$
> Cảnh báo **Burst** kích hoạt khi $Z \ge 3.0$ và $\text{events} \ge 20$. Hai điểm thống kê quan trọng:
> 1. **Chống Zero-omission bias**: chia cho tổng số tuần quan sát của slot (`slot_n_obs`, tính cả tuần có `0` sự kiện) để không làm phồng $\mu$.
> 2. **Poisson variance floor & Cold-start**: sàn $\max(\sigma, \sqrt{\mu}, 1)$ tránh chia cho 0 với chủ đề mới, và ngưỡng `events >= 20` lọc nhiễu.
> Ngoài ra hệ thống tính đủ các phân tích bắt buộc: **Geo Concentration (chỉ số HHI)**, **Category Distribution**, **Rolling Views (15m/1h/24h)**, **Country Drilldown** và hàm bắt buộc **`/top-rising`**.

#### Tầng phục vụ ClickHouse & 4 nguyên tắc SQL (~1,5 phút)
> Chọn **ClickHouse (ADR-0004)** vì truy vấn OLAP cột dưới 100 ms, `ReplacingMergeTree(version)` hỗ trợ upsert từ streaming, `TTL 60 ngày` theo `sunk_at` và cập nhật baseline nguyên tử qua `EXCHANGE TABLES`.
> Bốn nguyên tắc SQL bắt buộc (được khóa chặt bằng **32 unit tests**: 23 Python + 9 TypeScript):
> 1. Luôn đặt `FINAL` **sau alias** (`FROM gdelt.gold_event_windows AS g FINAL`).
> 2. Luôn tính **trung bình có trọng số** `sum(avg_tone * events) / nullIf(sum(events), 0)` (tránh nghịch lý Simpson).
> 3. Không cộng dồn các cửa sổ trượt chồng lấp (`toMinute(window_start) = 0`).
> 4. Neo truy vấn theo `max(window_start)` thay vì `now()` để chạy đúng cả Live lẫn Replay.
> Đồng thời công thức tính `slot` (`0..671`) được kiểm thử khớp 100% ở cả 3 ngôn ngữ: **Spark SQL**, **ClickHouse `MATERIALIZED`** và **TypeScript**.

#### Kết quả Benchmark thực tế Exp 1–3 (~1,5 phút)
> | Thí nghiệm | Kết quả đo thực tế trên Kubernetes (`laptop` 8 GB RAM) | Phân tích kỹ thuật |
> |---|---|---|
> | **Exp 1 — Throughput (5/5 mức tải)** | `200 eps`: `input 386,8`, `trigger_p95 = 3,10 s`, `lag 0`, `CPU 1,16`, `RAM 3,95 GB`<br>`500 eps`: `input 920,0`, `trigger_p95 = 72,22 s`, `lag 0`, `CPU 2,83`, `RAM 3,78 GB`<br>**`1.000 eps` (Đỉnh bền vững)**: `input 1.815,3`, `processed 4.180,5`, `lag 0`, `CPU 2,64`<br>**`2.000 eps` (Knee zone)**: `input 2.912,1 > processed 1.548,3`, `trigger_p95 = 84,01 s`, `CPU 3,53`<br>**`4.000 eps` (Bão hòa)**: `lag_max = 93.017`, **`lag_slope = +669,9/s`**, `state 203k rows`, `CPU 3,57`, `RAM 4,17 GB` | Bền vững hoàn toàn tới `1.000 eps` (`lag_slope = 0`), bước vào vùng đầu gối ở `2.000 eps` và bão hòa rõ rệt tại `4.000 eps` khi `kafka_lag_slope > 0` (vi phạm `sustainable_if: kafka_lag_slope <= 0`). |
> | **Exp 2 — Window size (`500 eps`)** | **`15m`**: `8,0 MB` (`12.524` rows), `trigger_p95 = 3,49 s`, `RAM 3,82 GB`<br>**`1h`**: `12,0 MB` (`45.096` rows), `trigger_p95 = 38,26 s`, `RAM 3,94 GB`<br>**`24h`**: `12,0 MB` (`12.439` rows), `trigger_p95 = 3,66 s`, `RAM 3,95 GB` | Cửa sổ `1h` và `24h` tăng kích thước state RocksDB thêm **+50%** (`8 MB → 12 MB`) và tăng tiêu thụ RAM cụm lên `3,95 GB`; `1h` có mật độ key mở đồng thời lớn nhất (`45,1k` rows) làm `trigger_p95` tăng mạnh, chứng minh sự cần thiết của việc tách riêng 3 job Gold. |
> | **Exp 3 — Scale-out (`1 → 2` Silver @ `4.000 eps`)** | **`1 Executor`**: `input 1.847,3`, `processed 3.169,5`, `lag_max 174.231`, `lag_slope +1.517,1/s`, `trigger_p95 75,59 s`, `RAM 4,34 GB`<br>**`2 Executors`**: `input 2.808,7` (**+52,0%**), `processed 2.983,3`, `lag_max 107.689` (**-38,2%**), `lag_slope +208,5/s` (**-86,3%**), `trigger_p95 55,48 s` (**-26,6%**), `RAM 4,21 GB` | Tăng lên 2 executors cải thiện rõ rệt tốc độ rút Kafka (+52%), giảm `trigger_p95` (-26,6%) và giảm tốc độ tích tụ lag tới **86,3%**. `processed_rps` đi ngang (`0,94×`) theo **Định luật Amdahl** do điểm nghẽn I/O dùng chung ở MinIO đơn pod & HadoopCatalog. Mức 4 executors được thiết kế sẵn trên `medium.yaml` (32 CPU / 112 GB) cho cụm đa nút. |

#### Live Demo (~2 phút)
> *(Replay đã chạy nền sẵn với `silver + gold_15m`.)*
> 1. Mở Web Console `http://localhost:3000` ở chế độ **`Live`**: cho thấy **News Attention** (`888` events/15m, `HHI = 0,1376`, bảng `Top rising topics`), **Live Pipeline Flow** (`Silver 712 rps`, `Kafka lag 0`, `Silver` & `Gold 15m` xanh `Active`, các job chưa bật báo `Idle` đúng thực tế) và **Resource Budget** (hồ sơ `Laptop` / `Small` / `Medium`).
> 2. Chạy lệnh tiêm sự kiện bùng nổ đồng bộ event-time:
>    ```powershell
>    & "C:\Program Files\Git\bin\bash.exe" scripts/run_in_cluster.sh burst UP 190 800
>    ```
> 3. Sau 15–30 giây, chỉ trực tiếp trên Dashboard: **`Ukraine (UP) / Fight 19 / 190`** nhảy lên đầu bảng với nhãn **Burst (`Z-score > 3`)**.

#### Kết luận (~0,5 phút)
> Hệ thống giải quyết trọn vẹn Đề tài 2 trên cả 4 phương diện: **Chính xác** (Effectively-Once 4 tầng, 4/4 Chaos test 0 mất/0 trùng, 32/32 unit tests), **Hiệu năng** (tách job multi-horizon, RocksDB, đo rõ knee point & trade-off cửa sổ), **Thống kê chặt chẽ** (baseline 672 slot, Poisson floor, zero-omission) và **Tái lập dễ dàng** trên Kubernetes. Xin cảm ơn thầy cô và các bạn, nhóm sẵn sàng trả lời câu hỏi!

### 3.3. Ánh xạ chức năng từng file mã nguồn (Phần 3)

| File | Chức năng cụ thể trong dự án |
|---|---|
| [batch/backfill_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/batch/backfill_job.py) | Chạy batch đọc raw zip từ MinIO qua cùng hàm `parse_events`/`validate_events` → ghi `gdelt.silver.events`. |
| [batch/baseline_job.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/batch/baseline_job.py) | Tính mean/std theo 672 weekly slots (có `slot_n_obs` chống zero-omission) → ghi `gdelt.baseline.slot` & ClickHouse (`EXCHANGE TABLES`). |
| [streaming/burst.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/burst.py) | Tính `z_score`, `ratio`, `is_burst` bằng công thức sàn Poisson `max(std, sqrt(mean), 1.0)`. |
| [serving/clickhouse/001_schema.sql](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/serving/clickhouse/001_schema.sql) | DDL toàn bộ bảng ClickHouse: `gold_event_windows` (`ReplacingMergeTree`, TTL 60d, `slot MATERIALIZED`), `baseline_slot`, `bursts`, `ops_*`, `ops_replay_clock`. |
| [serving/clickhouse/queries.sql](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/serving/clickhouse/queries.sql) | 8 câu truy vấn phân tích chuẩn (`top_rising_topics`, `active_bursts`, `geo_concentration`, `rolling_views`, `category_distribution_1h`, `country_drilldown`, `events_by_country_15m`, `media_attention_trend`). |
| [serving/api/main.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/serving/api/main.py) | FastAPI phục vụ 6 endpoint REST đọc trực tiếp câu SQL từ `queries.sql`. |
| [streaming/listener.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/streaming/listener.py) | `StreamingQueryListener` ghi tự động `input_rps`, `processed_rps`, `trigger_ms`, `state_rows`, `state_bytes`, `kafka_lag` vào `ops_stream_progress`. |
| [observability/latency_probe.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/observability/latency_probe.py) | Tiêm sự kiện canary (`ZZ / 010`, bám `ops_replay_clock`) và đo độ trễ E2E thực tế cho đến khi thấy trong ClickHouse (`ops_canary`). |
| [observability/collect.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/observability/collect.py) | Tổng hợp kết quả thí nghiệm từ ClickHouse (`ops_*`) + Prometheus (`CPU`/`RAM`) thành JSON/CSV. |
| [experiments/run_experiment.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/run_experiment.py) & [plot_results.py](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/experiments/analysis/plot_results.py) | Chạy quét tham số tự động (Exp 1–3) và vẽ biểu đồ báo cáo `summary.png`. |
| [server.ts](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/server.ts) & [src/](file:///c:/Users/trumx/Downloads/gdelt_stream-master/gdelt_stream-master/src/App.tsx) | Web Console (Express + React + TypeScript `:3000`) với chuyển đổi `Mock`/`Live`, News Attention, Pipeline Flow, Resource Budget. |

### 3.4. Dự đoán Q&A phản biện (Phần 3 — 8 câu)

| # | Câu hỏi phản biện có thể gặp | Gợi ý trả lời ngắn gọn, trúng trọng tâm |
|---|---|---|
| 1 | *Nếu một chủ đề hoàn toàn mới (`mean = 0, std = 0`) thì Z-score có bị chia cho 0 không?* | Không. Mẫu số dùng sàn `max(std, sqrt(mean), 1.0) = 1.0`, đồng thời điều kiện `events >= 20` đảm bảo chỉ cảnh báo khi có lượng sự kiện đủ ý nghĩa. |
| 2 | *Tại sao không dùng `AVG(avg_tone)` trực tiếp khi gộp theo quốc gia?* | Mỗi dòng trong `gold_event_windows` có số `events` chênh lệch lớn (1 vs 500). Lấy trung bình cộng đơn giản sẽ gán trọng số ngang nhau gây **nghịch lý Simpson**; phải dùng `sum(avg_tone * events) / nullIf(sum(events), 0)`. |
| 3 | *Tại sao phải neo thời gian theo `max(window_start)` thay vì `now()`?* | Khi chạy chế độ Replay lịch sử (dữ liệu tháng 1/2025), `now()` ở năm 2026 sẽ trả về 0 dòng. Neo theo `max(window_start)` giúp cùng 1 câu SQL chạy chính xác ở cả Live lẫn Replay. |
| 4 | *Tại sao ClickHouse cần `EXCHANGE TABLES` khi cập nhật baseline?* | `baseline_job.py` ghi vào bảng tạm rồi hoán đổi nguyên tử với `gdelt.baseline_slot` bằng `EXCHANGE TABLES`, tránh tình trạng dashboard truy vấn đúng lúc bảng đang bị `TRUNCATE` và ghi dở. |
| 5 | *Trong Exp 3 tại sao tăng từ `1 → 2` executors mà `processed_rps` đi ngang (`0,94×`), trong khi `input_rps` lại tăng `+52%` và `lag_slope` giảm `-86,3%`?* | Vì 2 executors đọc song song 6 partition Kafka tốt hơn nhiều nên rút hàng đợi nhanh hơn (`input_rps` tăng `1.847 → 2.809 rec/s`, `trigger_p95` giảm `75,6s → 55,5s`, độ dốc lag giảm `7,3×`). Tuy nhiên tốc độ xử lý đỉnh cục bộ (`processed_rps`) bị chặn bởi **Định luật Amdahl** ở tầng I/O dùng chung trên 1 máy: MinIO S3 đơn pod cho Parquet + RocksDB checkpoint và commit metadata tuần tự của `HadoopCatalog`. |
| 6 | *Trong Exp 2 tại sao cửa sổ `1h` lại có `trigger_p95` (`38,26 s`) cao hơn `24h` (`3,66 s`)?* | Trong khoảng đo ngắn 2 phút ở tốc độ 500 eps, cửa sổ `1h` (slide 15m) tích lũy tới **45.096 state rows** mở đồng thời trong khi `24h` (slide 1h) mới mở ít mốc slide hơn (`12.439` rows); chi phí `MERGE INTO` và JDBC upsert tỉ lệ trực tiếp với số hàng cập nhật mỗi batch. |
| 7 | *Tại sao công thức `slot` phải cài ở tận 3 nơi (Spark, ClickHouse, TypeScript)?* | Spark cần tính slot khi tạo baseline/chấm burst; ClickHouse dùng cột `MATERIALIZED` để tăng tốc `JOIN` với `baseline_slot`; TypeScript dùng cho chế độ Mock/UI. Cả 3 đều bị khóa bằng unit test `test_slot_math_parity_spark_vs_clickhouse` và `slotForUtc` test để đảm bảo không bao giờ lệch 1 slot. |
| 8 | *Làm sao để tăng thông lượng vượt qua điểm bão hòa `4.000 eps`?* | Có 3 hướng trực tiếp: (1) tăng số executor và CPU core (profile `small`/`medium`), (2) tăng số partition Kafka từ `6` lên `12–24` để tăng song song ở đầu vào, và (3) thay JDBC upsert bằng ClickHouse Native/Async insert hoặc giảm tần suất `MERGE INTO` Iceberg. |
| 9 | *Trong Exp 1 tại sao mức `500 eps` có `trigger_p95 = 72,22 s`, cao hơn cả `1.000 eps` (`30,39 s`)?* | Trên cụm single-node Docker Desktop/WSL2 (8 GB RAM), `trigger_p95` của một vòng đo ngắn chịu nhiễu từ lịch Iceberg metadata commit, JVM GC và tranh chấp CPU nền với host. Chỉ số khẳng định năng lực bền vững là `kafka_lag_max = 0` ở cả 4 mức `200–2.000 eps` (không tồn đọng hàng đợi); chỉ tới `4.000 eps` mới thực sự bão hòa (`lag = 93.017`, `slope = +670/s`). |
| 10 | *Trong Exp 1 tại sao ở `4.000 eps`, số dòng state là `203.157` nhưng `State Bytes` chỉ `3,3 MB` (nhỏ hơn `22,8 MB` ở `1.000 eps`)?* | Spark báo cáo `memoryUsedBytes` của RocksDB State Store tại snapshot cuối giai đoạn đo; khi lượng khóa tăng đột biến, RocksDB chủ động flush memtable và compact xuống tệp SST (checkpoint trên MinIO), làm bộ nhớ RAM tức thời giảm xuống dù tổng số khóa đang quản lý vẫn tăng. |

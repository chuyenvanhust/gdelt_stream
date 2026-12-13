# Phân công thuyết trình & ôn tập lý thuyết (Nhóm 3 thành viên)

Tài liệu chia đều khối lượng thuyết trình, kiến thức lý thuyết cần nắm, độ khó kỹ thuật và câu hỏi phản biện cho **3 thành viên** dựa trên tiêu chí chấm điểm của [evaluation_checklist.md](./evaluation_checklist.md) (100% điểm, thời lượng thuyết trình 15–20 phút + Live Demo).

---

## 1. Tổng quan phân công (bài thuyết trình ~18 phút)

| Thành viên | Phụ trách chính | Trọng số rubric | Thời lượng | ADR phụ trách |
|---|---|---|---|---|
| **Người 1** | Bài toán, Kiến trúc tổng thể, Hạ tầng K8s, **Ingestion** & **Iceberg Storage** | ~35% | ~5–6 phút | ADR 0001 (Kafka), ADR 0003 (Iceberg) |
| **Người 2** | **Spark Structured Streaming**, Window/Watermark, **Effectively-Once** & **Fault Tolerance (Chaos)** | ~30% | ~6 phút | ADR 0002 (Spark vs Flink) |
| **Người 3** | **Analytics & Burst Detection**, **ClickHouse Serving**, **Thí nghiệm Exp 1–3** & **Live Demo** | ~35% | ~6–7 phút | ADR 0004 (ClickHouse) |

> **Nguyên tắc cân bằng độ khó**: Phần **Người 2** có lý thuyết streaming khó nhất nên tập trung sâu vào lõi xử lý luồng & phục hồi sự cố; **Người 1** bao phủ kiến trúc tổng thể, hạ tầng K8s, ingestion và lưu trữ Lakehouse; **Người 3** đảm nhận toán phân tích burst, tối ưu ClickHouse, phân tích benchmark Exp 1–3 và điều khiển Live Demo.

---

## 2. NGƯỜI 1: Bài toán, Kiến trúc tổng thể, K8s, Ingestion & Lakehouse Storage (~5–6 phút)

### 2.1. Nội dung thuyết trình
1. **Mở đầu & bài toán**:
   - GDELT 2.0: dữ liệu tin tức toàn cầu phát hành mỗi 15 phút (file TSV 61 cột, mã quốc gia chuẩn **FIPS 10-4**, phân loại sự kiện theo mã **CAMEO**).
   - Mục tiêu hệ thống: phát hiện các sự kiện đang bùng nổ (emerging events/bursts) theo thời gian thực trên nhiều khung thời gian (`15m`, `1h`, `24h`) với độ trễ thấp và khả năng phục hồi chính xác.
2. **Kiến trúc End-to-End & Hạ tầng Kubernetes**:
   - Trình bày luồng dữ liệu tổng thể: `GDELT 2.0 → MinIO raw/ → Kafka → Spark Structured Streaming (Bronze / Silver / Gold) → Apache Iceberg + ClickHouse → FastAPI / Web Console / Grafana`.
   - Cách phân bổ CPU/RAM theo cấu hình phần cứng (`laptop`, `small`, `medium`), kiểm tra ngân sách tài nguyên bằng `scripts/check_budget.py` (giữ headroom cho OS/Kubelet), và cơ chế kiểm soát `ResourceQuota` + `LimitRange` trên namespace `gdelt`.
3. **Tầng Ingestion**:
   - Hai cơ chế thu thập:
     - **Live Poller** (`ingestion/live_poller.py`): thu thập tự động mỗi 15 phút, kiểm tra toàn vẹn MD5, idempotent (không ghi đè file đã có).
     - **Downloader + Replay Producer** (`ingestion/gdelt_downloader.py`, `ingestion/replay_producer.py`): tải lịch sử vào vùng `raw/` bất biến trên MinIO và phát lại vào Kafka theo `--speedup` + giới hạn tốc độ bằng **Token Bucket** (`--max-rate`).
   - Lý do chọn **Apache Kafka** (ADR 0001): phân vùng theo key `GLOBALEVENTID`, `acks=all`, `enable_idempotence=true`, nén `lz4`, tách rời tốc độ producer/consumer (decoupling & backpressure).
4. **Tầng Storage (Medallion Architecture trên Apache Iceberg + MinIO)**:
   - Cấu trúc bảng trên catalog `gdelt` (`s3a://gdelt/warehouse`):
     - `bronze.events_raw`: lưu dữ liệu thô + Kafka metadata (`topic`, `partition`, `offset`, `kafka_ts`), phân vùng `days(kafka_ts)`.
     - `silver.events`: 61 cột có kiểu dữ liệu, khử trùng theo `GLOBALEVENTID`, phân vùng `days(event_ts)` + bảng `silver.events_dlq` cô lập bản ghi lỗi.
     - `gold.event_windows_{15m,1h,24h}`: tách **3 bảng Gold riêng biệt** theo cửa sổ.
     - `baseline.slot`: lưu tách biệt dưới `warehouse/baseline/` để `scripts/reset_state.sh` không xóa mất khi chạy lại thí nghiệm.
   - Bảo trì Iceberg (`storage/maintenance.py`): gộp file nhỏ (**compaction**) và dọn snapshot cũ (**snapshot expiry**) để tránh suy giảm hiệu năng do *small files*.

### 2.2. Lý thuyết cốt lõi phải học
- **Apache Kafka**: Partitioning theo key (cùng `GLOBALEVENTID` vào cùng partition), `acks=all` + `enable.idempotence` (chống trùng lặp do producer retry), KRaft mode (không dùng ZooKeeper), cơ chế backpressure (`maxOffsetsPerTrigger`).
- **Data Lakehouse & Apache Iceberg**: ACID snapshot isolation, hidden partitioning (`days(event_ts)`), Iceberg format v2, bài toán *small files* và compaction.
- **Single-writer trên HadoopCatalog (S3A)** (ADR 0003): S3A/MinIO không có atomic rename cho đa trình ghi → tách riêng `event_windows_15m`, `_1h`, `_24h` giúp mỗi job Gold ghi độc lập vào 1 bảng, tránh xung đột commit.
- **Kubernetes cơ bản**: Pod, Deployment, Service, PVC, `ResourceQuota`, `LimitRange`, Strimzi Kafka Operator và Kubeflow Spark Operator.

### 2.3. File cần đọc trong repo
- [AGENTS.md](../AGENTS.md) (Mục 1–4)
- [docs/architecture.md](./architecture.md), [docs/data_model.md](./data_model.md)
- [docs/adr/0001-kafka-vs-alternatives.md](./adr/0001-kafka-vs-alternatives.md), [docs/adr/0003-iceberg-catalog-and-layout.md](./adr/0003-iceberg-catalog-and-layout.md)
- [ingestion/gdelt_downloader.py](../ingestion/gdelt_downloader.py), [ingestion/replay_producer.py](../ingestion/replay_producer.py), [storage/init_iceberg.py](../storage/init_iceberg.py), [storage/maintenance.py](../storage/maintenance.py)

### 2.4. Câu hỏi phản biện hay gặp & gợi ý trả lời
- **Hỏi**: *Tại sao không đọc trực tiếp GDELT vào Spark mà phải qua MinIO `raw/` và Kafka?*
  - **Đáp**: MinIO `raw/` lưu bản gốc bất biến để backfill baseline, replay lại nhiều lần và kiểm chứng đối chiếu; Kafka tạo lớp đệm chịu tải (backpressure) và cho phép nhiều consumer (`bronze`, `silver`) tiêu thụ độc lập.
- **Hỏi**: *Tại sao tách thành 3 bảng Iceberg Gold thay vì gộp 1 bảng?*
  - **Đáp**: Vì hệ thống dùng `HadoopCatalog` trên MinIO S3A không hỗ trợ khóa commit đồng thời an toàn cho nhiều writer; tách 3 bảng đảm bảo mỗi job `15m`/`1h`/`24h` là single-writer duy nhất trên bảng của nó.

---

## 3. NGƯỜI 2: Spark Structured Streaming, Correctness & Fault Tolerance (~6 phút)

### 3.1. Nội dung thuyết trình
1. **Lý do chọn Spark Structured Streaming thay vì Flink (ADR 0002)**:
   - Dùng chung một bộ hàm biến đổi thuần (`streaming/transforms.py`) cho cả **Streaming** và **Batch** (backfill, tính baseline, kiểm chứng `stream == batch`).
   - Tích hợp sâu với Apache Iceberg (đọc/ghi streaming + MERGE + maintenance).
2. **Thiết kế 5 Spark Streaming Jobs & Multi-horizon Sliding Windows**:
   - `bronze` (Kafka → Iceberg raw), `silver` (parse, validate, watermark dedup → Iceberg Silver + DLQ), và 3 job `gold` độc lập (`15m/5m slide`, `1h/15m slide`, `24h/1h slide`) để cấp phát CPU/RAM riêng (do cửa sổ `24h` tốn state lớn nhất).
   - Dùng **RocksDB State Store** kèm `changelogCheckpointing` để giảm áp lực GC trên JVM heap và tăng tốc phục hồi checkpoint.
3. **Event-time, Watermark, Late Data & Deduplication**:
   - Dùng **event-time** là `DATEADDED` (UTC), không dùng wall-clock/processing-time để hỗ trợ replay chính xác.
   - Watermark `30 minutes` kết hợp `dropDuplicatesWithinWatermark(["GLOBALEVENTID"])`: vừa giới hạn bộ nhớ state vừa chịu được dữ liệu đến trễ tới 30 phút.
   - **Tách DLQ thành query riêng** (`q2` trong `streaming/silver_job.py`): tránh việc bản ghi lỗi (`event_ts = NULL`) bị mất hoặc làm sai lệch watermark của luồng dữ liệu hợp lệ.
   - **Đồng bộ `ops_replay_clock` (`--follow-replay`)**: giải thích vì sao burst/canary khi replay phải bám theo event-time trong `ops_replay_clock` (nếu bắn timestamp wall-clock hiện tại thì watermark sẽ nhảy vọt lên tương lai và loại bỏ toàn bộ sự kiện lịch sử đang replay).
4. **Effectively-Once Semantics & Fault Tolerance (Exp 4 — Chaos)**:
   - Chuỗi đảm bảo **Effectively-Once** xuyên suốt 4 tầng:
     1. Kafka Producer: `acks=all`, `enable_idempotence=true`.
     2. Spark Silver: Checkpoint offset + `dropDuplicatesWithinWatermark(["GLOBALEVENTID"])`.
     3. Iceberg Streaming Sink: commit mang `(queryId, epochId)` tự bỏ qua batch bị chạy lại.
     4. ClickHouse Sink: `ReplacingMergeTree(version)` ghi đè idempotent theo khóa cửa sổ.
   - Thí nghiệm Chaos (`experiments/specs/exp4_failure.yaml`): giết Executor, giết Driver (`restartPolicy: Always`), giết Kafka broker, giết ClickHouse → đo `recovery_time` (lọc đúng job bị ảnh hưởng) và chạy kiểm toán không mất/không trùng bằng `chaos/verify_consistency.py` + đối chiếu `tests/correctness/verify_stream_vs_batch.py`.

### 3.2. Lý thuyết cốt lõi phải học
- **Event-time vs Processing-time vs Ingestion-time**, cơ chế **Watermark** (`max_event_ts - delayThreshold`) và cách Spark loại bỏ/chấp nhận dữ liệu trễ (late data).
- **Sliding Window** (`duration`, `slide`) và mối quan hệ kích thước state tỉ lệ thuận với `duration / slide` (`15m/5m = 3x`, `1h/15m = 4x`, `24h/1h = 24x`).
- **Output modes** (`append` ở Bronze/Silver vs `update` ở Gold `foreachBatch`) và cấu trúc **Spark Checkpoint** (offsets, commits, state).
- **RocksDB State Store** vs HDFS-backed (in-memory) State Store.
- Phân biệt rõ **At-most-once / At-least-once / Effectively-once (End-to-End Exactly-Once)**.

### 3.3. File cần đọc trong repo
- [docs/processing_semantics.md](./processing_semantics.md)
- [docs/adr/0002-spark-structured-streaming-vs-flink.md](./adr/0002-spark-structured-streaming-vs-flink.md)
- [streaming/transforms.py](../streaming/transforms.py), [streaming/silver_job.py](../streaming/silver_job.py), [streaming/gold_job.py](../streaming/gold_job.py)
- [chaos/verify_consistency.py](../chaos/verify_consistency.py), [chaos/recovery_time.py](../chaos/recovery_time.py), [tests/correctness/verify_stream_vs_batch.py](../tests/correctness/verify_stream_vs_batch.py)

### 3.4. Câu hỏi phản biện hay gặp & gợi ý trả lời
- **Hỏi**: *Nếu Executor chết đúng lúc `gold_15m` đang ghi sang ClickHouse thì dữ liệu có bị nhân đôi không?*
  - **Đáp**: Spark khôi phục từ checkpoint và chạy lại micro-batch (at-least-once), ghi lại dòng đó vào ClickHouse với `version` mới hơn. Do ClickHouse dùng `ReplacingMergeTree(version)` và truy vấn có `FINAL`, các bản ghi trùng khóa được hợp nhất chỉ giữ bản mới nhất (idempotent sink).
- **Hỏi**: *Tại sao Gold không dùng `outputMode("append")`?*
  - **Đáp**: `append` trên windowed aggregation buộc phải chờ qua cả chiều dài cửa sổ cộng watermark (ví dụ 24h + 30m) mới phát kết quả → độ trễ cực lớn. Dùng `update` + `foreachBatch` (MERGE Iceberg & upsert ClickHouse) vừa cho độ trễ vài giây vừa cập nhật được kết quả khi có dữ liệu đến trễ.

---

## 4. NGƯỜI 3: Analytics, Burst Detection, ClickHouse Serving, Benchmark & Live Demo (~6–7 phút)

### 4.1. Nội dung thuyết trình
1. **Thuật toán phát hiện Burst & Baseline 672 khung giờ tuần**:
   - Định nghĩa chủ đề (topic): bộ `(country, event_root, event_code)`.
   - Xây dựng **Baseline theo chu kỳ tuần 672 slots** (Monday = 0, lưới 15 phút UTC: `7 × 24 × 4 = 672`) bằng `batch/baseline_job.py` để loại bỏ tính mùa vụ theo giờ trong ngày và ngày trong tuần.
   - Hai điểm quan trọng về thống kê:
     - **Zero-omission bias**: chia tổng số sự kiện cho tổng số tuần quan sát của slot (`slot_n_obs`), tính cả các tuần có 0 sự kiện để không làm phồng trung bình `mean_events`.
     - **Poisson variance floor & Cold-start**: tính Z-score bằng công thức:
       $$Z = \frac{\text{events} - \mu}{\max(\sigma, \sqrt{\mu}, 1)}$$
       kết hợp ngưỡng `z_score >= 3.0` và `events >= 20` để tránh chia cho 0 và tránh cảnh báo nhiễu với các chủ đề mới hoặc ít sự kiện.
   - Các phân tích bổ sung: **Geo Concentration** (tỉ trọng quốc gia + chỉ số tập trung **HHI**), **Category Distribution** (phân bố CAMEO root), **Rolling Views** và **Country Drilldown**.
2. **Tầng Serving ClickHouse & Các nguyên tắc SQL (ADR 0004)**:
   - Tại sao cần ClickHouse làm serving layer (truy vấn OLAP dạng cột <100ms, `ReplacingMergeTree(version)` hỗ trợ upsert từ streaming, `TTL toDateTime(sunk_at) + INTERVAL 60 DAY`, cập nhật baseline nguyên tử qua `EXCHANGE TABLES`).
   - 4 nguyên tắc SQL bắt buộc trong `serving/clickhouse/queries.sql` và `server.ts`:
     1. Luôn đặt `FINAL` sau table alias (`FROM gdelt.gold_event_windows AS g FINAL`).
     2. Luôn tính **trung bình có trọng số theo số sự kiện**: `sum(avg_tone * events) / nullIf(sum(events), 0)` (không dùng `avg(avg_tone)`).
     3. Không cộng dồn các cửa sổ trượt chồng lấp (`toMinute(window_start) = 0`).
     4. Neo thời gian truy vấn theo `max(window_start)` thay vì `now()` để hoạt động đúng trong cả chế độ live lẫn replay.
   - Đảm bảo **đồng nhất công thức tính `slot`** giữa Spark (`slot_expr`), ClickHouse (`MATERIALIZED` column) và TypeScript (`slotForUtc`) — đã được kiểm chứng bằng unit tests.
3. **Observability & Kế hoạch thí nghiệm hiệu năng (Exp 1–3)**:
   - Hệ thống giám sát: `StreamingQueryListener` ghi vào `ops_stream_progress`, `gold_job` ghi vào `ops_latency`, `latency_probe.py` bắn canary đo E2E vào `ops_canary`, cùng Prometheus & 2 dashboard Grafana (`news_attention.json`, `stream_ops.json`).
   - Giải thích 3 thí nghiệm hiệu năng:
     - **Exp 1 (Throughput)**: tăng tốc độ replay tìm điểm bão hòa (*knee point*) khi `kafka_lag` bắt đầu tăng tuyến tính và `e2e_p95_ms` vọt lên.
     - **Exp 2 (Window size)**: so sánh `15m / 1h / 24h`, kiểm chứng kích thước state tỉ lệ với `duration / slide`.
     - **Exp 3 (Scale-out)**: tăng executor `1 → 2 → 4` trên profile `medium`, phân tích speedup/efficiency và điểm nghẽn (giới hạn số partition Kafka = 6, JDBC sink, shuffle — Định luật Amdahl).
4. **Live Demo trực tiếp (2–3 phút cuối)**:
   - Mở Web Console `http://localhost:3000` ở chế độ **`Live`**: giới thiệu **News Attention** (`top-rising`), **Country Drilldown**, **Pipeline Flow** (`input_rps`, `kafka_lag`, `state_rows`), **Resource Budget** và **Architecture & ADRs**.
   - Bắn sự kiện Burst giả lập (`bash scripts/run_in_cluster.sh burst UP 190 800`) trong lúc replay đang chạy → sau 15–30 giây chỉ trực tiếp trên Dashboard sự kiện **Ukraine (`UP`) / CAMEO `190`** nhảy vọt lên đầu kèm nhãn **Burst** (`Z-score > 3`).

### 4.2. Lý thuyết cốt lõi phải học
- **Z-score & Anomaly/Burst Detection** theo chuỗi thời gian có tính mùa vụ (672 slots/tuần, Poisson floor, zero-omission bias, chỉ số tập trung địa lý **HHI**).
- **ClickHouse OLAP**: lưu trữ cột, `MergeTree` vs `ReplacingMergeTree(version)`, cơ chế `FINAL`, cột `MATERIALIZED`, `EXCHANGE TABLES`, sai số trung bình không trọng số (Simpson's paradox).
- **Chỉ số đo hiệu năng hệ thống streaming**: Throughput (`input_rps` vs `processed_rps`), Consumer Lag slope, E2E Latency (p50/p95), State size, Speedup & Efficiency (Định luật Amdahl).

### 4.3. File cần đọc trong repo
- [docs/adr/0004-clickhouse-serving-and-idempotent-sink.md](./adr/0004-clickhouse-serving-and-idempotent-sink.md)
- [docs/experiment_plan.md](./experiment_plan.md), [docs/capacity_estimate.md](./capacity_estimate.md)
- [batch/baseline_job.py](../batch/baseline_job.py), [streaming/burst.py](../streaming/burst.py)
- [serving/clickhouse/001_schema.sql](../serving/clickhouse/001_schema.sql), [serving/clickhouse/queries.sql](../serving/clickhouse/queries.sql), [serving/api/main.py](../serving/api/main.py)
- [streaming/listener.py](../streaming/listener.py), [observability/latency_probe.py](../observability/latency_probe.py)

### 4.4. Câu hỏi phản biện hay gặp & gợi ý trả lời
- **Hỏi**: *Nếu một chủ đề hoàn toàn mới chưa có trong lịch sử (`mean = 0, std = 0`) thì công thức Z-score có bị chia cho 0 không?*
  - **Đáp**: Không. Mẫu số dùng sàn `max(std, sqrt(mean), 1.0) = 1.0`, đồng thời điều kiện `events >= 20` (`min_events`) đảm bảo chủ đề mới chỉ kích hoạt cảnh báo Burst khi đạt đủ lượng sự kiện tối thiểu.
- **Hỏi**: *Tại sao không dùng `AVG(avg_tone)` trực tiếp khi tổng hợp theo quốc gia?*
  - **Đáp**: Mỗi dòng trong `gold_event_windows` đại diện cho một nhóm có số `events` rất khác nhau; lấy trung bình cộng đơn giản sẽ gán trọng số ngang nhau cho nhóm 1 sự kiện và nhóm 500 sự kiện. Do đó phải dùng trung bình có trọng số `sum(avg_tone * events) / nullIf(sum(events), 0)`.

---

## 5. Kịch bản phối hợp chuyển tiếp giữa 3 thành viên

1. **Phút 0–6 (Người 1)**: Giới thiệu bài toán GDELT → Kiến trúc tổng thể & Kubernetes → Ingestion (MinIO + Kafka) → Storage (Iceberg Medallion).
   - *Câu chuyển lời*: *"Sau khi dữ liệu đã được đưa an toàn vào Kafka và tổ chức theo kiến trúc Lakehouse, bạn [Người 2] sẽ trình bày cách Spark xử lý luồng thời gian thực, đảm bảo ngữ nghĩa xử lý chính xác và phục hồi khi gặp sự cố."*
2. **Phút 6–12 (Người 2)**: Spark Structured Streaming (5 jobs) → Multi-horizon windows, Watermark, Dedup, DLQ → Chuỗi Effectively-Once → Chaos & Fault Tolerance (Exp 4).
   - *Câu chuyển lời*: *"Từ các bảng Gold đã được tính toán chính xác, bạn [Người 3] sẽ trình bày thuật toán phát hiện Burst, tầng phục vụ ClickHouse, kết quả benchmark hiệu năng và thực hiện Live Demo hệ thống."*
3. **Phút 12–18 (Người 3)**: Baseline 672 slots & Z-score → ClickHouse Serving → Thí nghiệm Exp 1–3 → **Live Demo** (`http://localhost:3000` chế độ `Live` + bắn burst `UP / 190`) → Kết luận & hướng phát triển.
   - *Phối hợp demo*: Trong lúc **Người 3** đang nói phần ClickHouse & Exp 1–3, **Người 1 hoặc 2** có thể bật sẵn `replay` chạy nền để đến phút 16 chỉ cần bắn lệnh `burst` là sự kiện bùng nổ xuất hiện ngay trên màn hình.

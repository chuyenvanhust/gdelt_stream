# Evaluation checklist (Topic 2)
- [ ] **Architecture & streaming design (15%)** docs/architecture.md, ADR 0001-0004, resource split justified, semantics doc
- [ ] **Ingestion (15%)** automated GDELT retrieval, Kafka, immutable raw, replay + live, manifest/md5, retries, backpressure
- [ ] **Storage & data model (10%)** bronze/silver/gold, partitioning rationale, compaction, DLQ, ClickHouse schema
- [ ] **Streaming correctness (20%)** multiple windows (15m/1h/24h), watermark, dedup, event-time, stream==batch test (0 mismatches), late-data handling documented
- [ ] **Analytics (10%)** counts by country/time, category distribution, top themes, geo concentration, rolling views, burst detection, `top_rising_topics`
- [ ] **Throughput & scalability (15%)** exp1–3 with plots + bottleneck explanations
- [ ] **Fault tolerance (10%)** exp4: executor/driver kill, loss/dup audit, recovery time, semantics discussion
- [ ] **Dashboard/report/presentation (5%)** Grafana dashboards, report, 15–20 min talk, live demo of emerging event
- [ ] Common: runs on Kubernetes; reproducible setup; Git repo; experiment logs

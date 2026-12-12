PROFILE ?= small
RUN_ID  ?= dev
PYTHON  ?= python3
export RUN_ID

.PHONY: help todos check-budget bootstrap init-clickhouse init-iceberg deploy-streaming stop-streaming backfill baseline replay burst probe \
        exp1 exp2 exp3 exp4 verify test plots

help:            ## list targets
	@grep -E '^[a-z0-9-]+:.*##' Makefile | sed 's/:.*##/\t/'

todos:           ## list all open knobs/decisions/impl gaps
	@echo "== TUNE ==";     grep -rn "TODO(tune)" --include=* . | grep -v Makefile | grep -v TUNING.md || true
	@echo "== DECISION =="; grep -rn "TODO(decision)" --include=* . | grep -v Makefile || true
	@echo "== IMPL ==";     grep -rn "TODO(impl)" --include=* . | grep -v Makefile || true

check-budget:    ## verify CPU/RAM split fits the cluster
	$(PYTHON) scripts/check_budget.py $(PROFILE)

bootstrap:       ## install kafka/minio/spark-operator/clickhouse/monitoring
	bash scripts/bootstrap.sh
init-clickhouse: ## create CH schema
	clickhouse-client --host "$${CLICKHOUSE_HOST:-127.0.0.1}" --port "$${CLICKHOUSE_NATIVE_PORT:-9000}" \
		--user "$${CLICKHOUSE_USER:-default}" --password "$${CLICKHOUSE_PASSWORD:-gdelt_ch_pass}" \
		--multiquery < serving/clickhouse/001_schema.sql
init-iceberg:    ## create Iceberg tables (run in cluster: spark image)
	$(PYTHON) -m storage.init_iceberg
deploy-streaming: check-budget  ## deploy bronze/silver/gold jobs with PROFILE
	PROFILE=$(PROFILE) bash scripts/deploy_streaming.sh
stop-streaming:
	kubectl -n gdelt delete sparkapplication --all

download:        ## START=2025-01-01 END=2025-01-08
	$(PYTHON) -m ingestion.gdelt_downloader --start $(START) --end $(END)
backfill:        ## START END  (batch silver for baselines)
	$(PYTHON) -m batch.backfill_job --start $(START) --end $(END)
baseline:
	$(PYTHON) -m batch.baseline_job
replay:          ## SPEEDUP=60 RATE=0
	$(PYTHON) -m ingestion.replay_producer --speedup $(or $(SPEEDUP),60) --max-rate $(or $(RATE),0)
burst:           ## demo: inject an emerging event aligned to replay time
	$(PYTHON) -m ingestion.inject_burst --country UP --event-code 190 --n 800 --follow-replay
probe:
	$(PYTHON) -m observability.latency_probe --interval 30 --duration 600

exp1: ; $(PYTHON) -m experiments.run_experiment experiments/specs/exp1_throughput.yaml
exp2: ; $(PYTHON) -m experiments.run_experiment experiments/specs/exp2_window_size.yaml
exp3: ; $(PYTHON) -m experiments.run_experiment experiments/specs/exp3_scaleout.yaml
exp4: ; $(PYTHON) -m chaos.run_scenario experiments/specs/exp4_failure.yaml $(SCENARIO)
verify:          ## audit loss/dups + stream-vs-batch across 15m, 1h, 24h
	spark-submit chaos/verify_consistency.py && \
	spark-submit tests/correctness/verify_stream_vs_batch.py --window 15m && \
	spark-submit tests/correctness/verify_stream_vs_batch.py --window 1h && \
	spark-submit tests/correctness/verify_stream_vs_batch.py --window 24h
test:
	$(PYTHON) -m unittest tests/unit/test_core_logic.py
plots:
	$(PYTHON) -m experiments.analysis.plot_results $(CSV)

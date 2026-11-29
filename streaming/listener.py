"""StreamingQueryListener -> ClickHouse `ops_stream_progress` (input/processed rate, batch duration, state, Kafka lag).
This is the main source for throughput / lag charts in experiments."""
import json, os
from pyspark.sql.streaming import StreamingQueryListener
from common.clickhouse import client


def kafka_lag(src: dict) -> int:
    try:
        end, latest = json.loads(src["endOffset"]), json.loads(src["latestOffset"])
        return sum(int(latest[t][p]) - int(end[t][p]) for t in latest for p in latest[t])
    except Exception:
        return -1


class ProgressListener(StreamingQueryListener):
    def __init__(self, job: str):
        self.job, self.run_id = job, os.environ.get("RUN_ID", "dev")
        self._ch = None

    def _c(self):
        if self._ch is None:
            self._ch = client()
        return self._ch

    def onQueryStarted(self, event): pass
    def onQueryIdle(self, event): pass
    def onQueryTerminated(self, event): pass

    def onQueryProgress(self, event):
        p = event.progress
        try:
            d = p.durationMs or {}
            st = p.stateOperators or []
            lag = kafka_lag({"endOffset": p.sources[0].endOffset, "latestOffset": p.sources[0].latestOffset}) if p.sources else -1
            self._c().insert("ops_stream_progress",
                [[self.run_id, self.job, p.name or "", p.batchId, p.numInputRows, p.inputRowsPerSecond or 0.0,
                  p.processedRowsPerSecond or 0.0, d.get("triggerExecution", 0), d.get("addBatch", 0),
                  d.get("commitOffsets", 0) + d.get("walCommit", 0), sum(s.numRowsTotal for s in st),
                  sum(s.memoryUsedBytes for s in st), lag]],
                column_names=["run_id", "job", "query", "batch_id", "input_rows", "input_rps", "processed_rps",
                              "trigger_ms", "add_batch_ms", "commit_ms", "state_rows", "state_bytes", "kafka_lag"])
        except Exception as e:           # never break the stream because of metrics
            print("listener error:", e)
        # TODO(impl): verify field names for your Spark version; for Kafka lag compare latestOffset vs endOffset

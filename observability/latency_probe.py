"""Canary e2e latency probe: inject N synthetic events for country ZZ, poll ClickHouse until the 15m window
shows them, record (visible - produced). Run continuously during experiments to get a clean e2e series.
  python -m observability.latency_probe --interval 30 --duration 600
"""
import argparse, os, time, uuid
from datetime import datetime, timezone
from common.config import load
from common.clickhouse import client
from common.schemas import SYNTHETIC_ID_BASE
from ingestion.kafka_common import make_producer, send_line
from ingestion.inject_burst import synth_line

CANARY_COUNTRY, CANARY_CODE = "ZZ", "999"


def count(ch) -> int:
    """Count canary events sunk recently (uses sunk_at so historical replay timestamps work)."""
    r = ch.query("SELECT sum(events) FROM gdelt.gold_event_windows FINAL "
                 "WHERE window_len='15m' AND country='ZZ' AND event_code='999' AND sunk_at >= now() - INTERVAL 1 DAY")
    return int(r.result_rows[0][0] or 0)


def replay_event_time() -> datetime:
    """Event-time 'now' of the replayed stream (latest 15m window start), so canaries never jump the watermark."""
    r = client().query("SELECT max(window_start) FROM gdelt.gold_event_windows WHERE window_len='15m' AND country!='ZZ'")
    ts = r.result_rows[0][0] if r.result_rows else None
    if ts and getattr(ts, "year", 1970) > 1970:
        return ts.replace(tzinfo=timezone.utc, microsecond=0)
    # Fallback to configured replay start if gold table is still empty
    start_str = load()["ingestion"]["replay"]["start"]
    return datetime.fromisoformat(start_str.replace("Z", "+00:00")).replace(microsecond=0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=30)
    ap.add_argument("--duration", type=float, default=600)
    ap.add_argument("--timeout", type=float, default=300)
    ap.add_argument("--mode", choices=["replay", "live"], default="replay")
    a = ap.parse_args()
    run_id, topic = os.environ.get("RUN_ID", "dev"), load()["kafka"]["topics"]["events"]["name"]
    ch, prod, t_end = client(), make_producer(), time.time() + a.duration
    while time.time() < t_end:
        before, cid = count(ch), uuid.uuid4().hex[:8]
        eid = SYNTHETIC_ID_BASE * 1000 + int(time.time() * 1000)
        t0 = int(time.time() * 1000)
        ev_time = replay_event_time() if a.mode == "replay" else datetime.now(timezone.utc)
        send_line(prod, topic, synth_line(eid, CANARY_COUNTRY, CANARY_CODE, ev_time), "canary")
        prod.flush()
        while time.time() * 1000 - t0 < a.timeout * 1000:
            if count(ch) > before:
                t1 = int(time.time() * 1000)
                ch.insert("ops_canary", [[run_id, cid, t0, t1, t1 - t0]],
                          column_names=["run_id", "canary_id", "produced_ms", "visible_ms", "e2e_ms"])
                print(f"canary {cid} e2e={t1 - t0} ms", flush=True)
                break
            time.sleep(0.25)
        time.sleep(a.interval)


if __name__ == "__main__":
    main()

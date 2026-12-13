"""Canary e2e latency probe: inject N synthetic events for country ZZ, poll ClickHouse until the target window
shows them, record (visible - produced). Run continuously during experiments to get a clean e2e series.
  python -m observability.latency_probe --window 15m --interval 30 --duration 600
"""
import argparse, os, time, uuid
from datetime import datetime, timezone
from common.config import load
from common.clickhouse import client
from common.s3 import parse_utc_iso
from common.schemas import SYNTHETIC_ID_BASE
from ingestion.kafka_common import make_producer, send_line
from ingestion.inject_burst import synth_line

CANARY_COUNTRY, CANARY_CODE = "ZZ", "999"


def count(ch, window_len: str = "15m") -> int:
    """Count canary events sunk recently (uses sunk_at so historical replay timestamps work).
    Filters by window_len and country='ZZ' (not hardcoded event_code) so reduced gold dims remain compatible."""
    r = ch.query(
        "SELECT sum(events) FROM gdelt.gold_event_windows FINAL "
        "WHERE window_len = %(w)s AND country = %(c)s AND sunk_at >= now() - INTERVAL 1 DAY",
        parameters={"w": window_len, "c": CANARY_COUNTRY},
    )
    return int(r.result_rows[0][0] or 0)


def replay_event_time(run_id: str | None = None) -> datetime:
    """Event-time 'now' of the replayed stream.
    Prefers gdelt.ops_replay_clock (updated directly by replay_producer at Kafka input) to avoid
    watermark drops at high speedup, falling back to gold_event_windows and configured replay.start."""
    rid = run_id if run_id is not None else os.environ.get("RUN_ID", "")
    try:
        ch = client()
        if rid:
            r = ch.query(
                "SELECT event_ts FROM gdelt.ops_replay_clock FINAL "
                "WHERE run_id = %(rid)s ORDER BY updated_at DESC LIMIT 1",
                parameters={"rid": rid},
            )
            ts = r.result_rows[0][0] if r.result_rows else None
            if ts and getattr(ts, "year", 1970) > 1970:
                return ts.replace(tzinfo=timezone.utc, microsecond=0)
        r = ch.query("SELECT event_ts FROM gdelt.ops_replay_clock FINAL ORDER BY updated_at DESC LIMIT 1")
        ts = r.result_rows[0][0] if r.result_rows else None
        if ts and getattr(ts, "year", 1970) > 1970:
            return ts.replace(tzinfo=timezone.utc, microsecond=0)
    except Exception:
        pass

    try:
        r = client().query(
            "SELECT max(window_start) FROM gdelt.gold_event_windows WHERE window_len='15m' AND country!='ZZ'"
        )
        ts = r.result_rows[0][0] if r.result_rows else None
        if ts and getattr(ts, "year", 1970) > 1970:
            return ts.replace(tzinfo=timezone.utc, microsecond=0)
    except Exception:
        pass

    # Fallback to configured replay start if both replay clock and gold table are empty
    return parse_utc_iso(load()["ingestion"]["replay"]["start"]).replace(microsecond=0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", choices=["15m", "1h", "24h"], default="15m")
    ap.add_argument("--interval", type=float, default=30)
    ap.add_argument("--duration", type=float, default=600)
    ap.add_argument("--timeout", type=float, default=300)
    ap.add_argument("--mode", choices=["replay", "live"], default="replay")
    a = ap.parse_args()
    run_id, topic = os.environ.get("RUN_ID", "dev"), load()["kafka"]["topics"]["events"]["name"]
    ch, prod, t_end = client(), make_producer(), time.time() + a.duration
    while time.time() < t_end:
        before, cid = count(ch, a.window), uuid.uuid4().hex[:8]
        # Dedicated non-overlapping int64 band for canary probes (9e16 + epoch_ms << 9.22e18)
        eid = SYNTHETIC_ID_BASE * 10_000 + int(time.time() * 1000)
        t0 = int(time.time() * 1000)
        ev_time = replay_event_time(run_id) if a.mode == "replay" else datetime.now(timezone.utc)
        send_line(prod, topic, synth_line(eid, CANARY_COUNTRY, CANARY_CODE, ev_time), "canary")
        prod.flush()
        while time.time() * 1000 - t0 < a.timeout * 1000:
            if count(ch, a.window) > before:
                t1 = int(time.time() * 1000)
                ch.insert("ops_canary", [[run_id, cid, t0, t1, t1 - t0]],
                          column_names=["run_id", "canary_id", "produced_ms", "visible_ms", "e2e_ms"])
                print(f"canary {cid} window={a.window} e2e={t1 - t0} ms", flush=True)
                break
            time.sleep(0.25)
        time.sleep(a.interval)


if __name__ == "__main__":
    main()

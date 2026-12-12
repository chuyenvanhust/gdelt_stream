"""Inject a synthetic burst (demo + canary + latency probe).
Events use reserved IDs >= SYNTHETIC_ID_BASE and country/event code of your choice.
DATEADDED = now (UTC) so they land in the *latest* window.

  python -m ingestion.inject_burst --country UP --event-code 190 --n 500
"""
import argparse, time
from datetime import datetime, timezone
from common.config import load
from common.s3 import parse_utc_iso
from common.schemas import EVENT_COLUMNS, SYNTHETIC_ID_BASE

INT64_MAX = (1 << 63) - 1
BURST_ID_STRIDE = 100_000


def generate_synthetic_eid(now_ms: int, idx: int) -> int:
    """Collision-free int64 GLOBALEVENTID for synthetic bursts (up to 100k events/ms).
    SYNTHETIC_ID_BASE * 100_000 (9e17) + (now_ms % 1e9) * 100_000 (<= 1e14) + idx << INT64_MAX (9.22e18)."""
    eid = SYNTHETIC_ID_BASE * BURST_ID_STRIDE + (int(now_ms) % 1_000_000_000) * BURST_ID_STRIDE + int(idx)
    if eid <= 0 or eid > INT64_MAX:
        raise OverflowError(f"Synthetic GLOBALEVENTID out of int64 bounds: {eid}")
    return eid


def synth_line(eid: int, country: str, code: str, now: datetime) -> str:
    row = {n: "" for n, _ in EVENT_COLUMNS}
    row.update(GLOBALEVENTID=str(eid), SQLDATE=now.strftime("%Y%m%d"), MonthYear=now.strftime("%Y%m"),
               Year=str(now.year), FractionDate="0", IsRootEvent="1", EventCode=code, EventBaseCode=code[:3],
               EventRootCode=code[:2], QuadClass="1", GoldsteinScale="1.0", NumMentions="5", NumSources="1",
               NumArticles="5", AvgTone="-2.0", ActionGeo_Type="1", ActionGeo_CountryCode=country,
               DATEADDED=now.strftime("%Y%m%d%H%M%S"), SOURCEURL="synthetic://burst")
    return "\t".join(row[n] for n, _ in EVENT_COLUMNS)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--country", default="ZZ")
    ap.add_argument("--event-code", default="190")
    ap.add_argument("--n", type=int, default=500)
    ap.add_argument("--event-time", default="", help="ISO UTC. REQUIRED during historical replay: must be ~the replay's "
                    "current event time, otherwise the watermark jumps to 'now' and drops all replayed data. "
                    "Use --follow-replay to read it from ClickHouse.")
    ap.add_argument("--follow-replay", action="store_true")
    a = ap.parse_args()
    from ingestion.kafka_common import make_producer, send_line
    topic, prod = load()["kafka"]["topics"]["events"]["name"], make_producer()
    now_ms = int(time.time() * 1000)
    if a.follow_replay:
        from observability.latency_probe import replay_event_time
        now = replay_event_time()
    elif a.event_time:
        now = parse_utc_iso(a.event_time)
    else:
        now = datetime.now(timezone.utc)        # live mode only
    for i in range(a.n):
        eid = generate_synthetic_eid(now_ms, i)
        send_line(prod, topic, synth_line(eid, a.country, a.event_code, now), "synthetic")
    prod.flush()
    print(f"injected {a.n} events country={a.country} code={a.event_code} event_time={now.isoformat()}")


if __name__ == "__main__":
    main()

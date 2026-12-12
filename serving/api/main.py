"""Serving API for the 'top rising topics' function + dashboard helpers.  uvicorn serving.api.main:app"""
import re
from pathlib import Path
from fastapi import FastAPI, Query
from common.clickhouse import client

app = FastAPI(title="GDELT stream serving")
_SQL = Path(__file__).resolve().parents[1] / "clickhouse" / "queries.sql"


def _query(name: str) -> str:
    blocks = re.split(r"(?m)^-- name:\s*", _SQL.read_text(encoding="utf-8"))
    for blk in blocks[1:]:
        header, _, body = blk.partition("\n")
        if header.strip().split()[0] == name:
            # Strip leading comment-only lines, stop at first semicolon (dropping trailing comments/delimiters)
            stmt = body.split("-- TODO")[0].split(";", 1)[0]
            lines = [ln for ln in stmt.splitlines() if not ln.lstrip().startswith("--")]
            return "\n".join(lines).strip()
    raise KeyError(f"Unknown SQL query: {name}")


def _rows(query_name: str, params: dict | None = None) -> list[dict]:
    r = client().query(_query(query_name), parameters=params or {})
    return [dict(zip(r.column_names, row)) for row in r.result_rows]


@app.get("/top-rising")
def top_rising(window: str = Query("15m", pattern="^(15m|1h|24h)$"), min_events: int = 20, limit: int = 20):
    return _rows("top_rising_topics", {"window_len": window, "min_events": min_events, "limit": limit})


@app.get("/bursts")
def active_bursts(limit: int = 50):
    return _rows("active_bursts", {"limit": limit})


@app.get("/geo-concentration")
def geo_concentration(window: str = Query("24h", pattern="^(15m|1h|24h)$"), limit: int = 20):
    return _rows("geo_concentration", {"window_len": window, "limit": limit})


@app.get("/rolling")
def rolling_views(window: str = Query("1h", pattern="^(15m|1h|24h)$"), lookback_hours: int = 24):
    return _rows("rolling_views", {"window_len": window, "lookback_hours": lookback_hours})


@app.get("/categories")
def category_distribution():
    return _rows("category_distribution_1h")


@app.get("/country/{country}")
def country_drilldown(country: str, window: str = Query("1h", pattern="^(15m|1h|24h)$"), lookback_hours: int = 24, limit: int = 25):
    return _rows("country_drilldown", {"country": country.upper(), "window_len": window, "lookback_hours": lookback_hours, "limit": limit})


@app.get("/health")
def health():
    return {"ok": True}

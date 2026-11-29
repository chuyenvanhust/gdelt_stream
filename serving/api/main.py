"""Serving API for the 'top rising topics' function + dashboard helpers.  uvicorn serving.api.main:app"""
import re
from pathlib import Path
from fastapi import FastAPI, Query
from common.clickhouse import client

app = FastAPI(title="GDELT stream serving")
_SQL = Path(__file__).resolve().parents[1] / "clickhouse" / "queries.sql"


def _query(name: str) -> str:
    blocks = re.split(r"-- name: ", _SQL.read_text())
    blk = next(b for b in blocks if b.startswith(name))
    return blk.split("\n", 1)[1].split("-- TODO")[0].rstrip().rstrip(";")


@app.get("/top-rising")
def top_rising(window: str = Query("15m", pattern="^(15m|1h|24h)$"), min_events: int = 20, limit: int = 20):
    r = client().query(_query("top_rising_topics"),
                       parameters={"window_len": window, "min_events": min_events, "limit": limit})
    return [dict(zip(r.column_names, row)) for row in r.result_rows]


@app.get("/health")
def health():
    return {"ok": True}

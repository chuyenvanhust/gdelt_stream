"""Single place for table names / checkpoint paths."""
from common.config import load

CAT = "gdelt"  # Iceberg catalog name (see common/spark.py)
BRONZE = f"{CAT}.bronze.events_raw"
SILVER = f"{CAT}.silver.events"
SILVER_DLQ = f"{CAT}.silver.events_dlq"
GOLD_WINDOWS = ("15m", "1h", "24h")
BASELINE = f"{CAT}.baseline.slot"


def gold_table(win_len: str) -> str:
    """Per-window Gold Iceberg table (single writer per table for HadoopCatalog on S3A)."""
    return f"{CAT}.gold.event_windows_{win_len}"


GOLD_TABLES = tuple(gold_table(w) for w in GOLD_WINDOWS)
GOLD = gold_table("15m")  # backwards-compatible default alias


def checkpoint(name: str) -> str:
    return f"{load()['storage']['checkpoint_root']}/{name}"

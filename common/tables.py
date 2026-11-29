"""Single place for table names / checkpoint paths."""
from common.config import load

CAT = "gdelt"  # Iceberg catalog name (see common/spark.py)
BRONZE = f"{CAT}.bronze.events_raw"
SILVER = f"{CAT}.silver.events"
SILVER_DLQ = f"{CAT}.silver.events_dlq"
GOLD = f"{CAT}.gold.event_windows"
BASELINE = f"{CAT}.gold.baseline_slot"


def checkpoint(name: str) -> str:
    return f"{load()['storage']['checkpoint_root']}/{name}"

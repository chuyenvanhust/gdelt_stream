from __future__ import annotations
import os
from datetime import datetime, timezone


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3", endpoint_url=os.environ.get("S3_ENDPOINT"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY"), aws_secret_access_key=os.environ.get("S3_SECRET_KEY"),
        config=Config(max_pool_connections=64, retries={"max_attempts": 5}),
    )


def ensure_bucket(client, bucket: str) -> None:
    """Create the S3/MinIO bucket if it does not exist yet (idempotent)."""
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:
        try:
            client.create_bucket(Bucket=bucket)
        except Exception as e:
            if "BucketAlreadyOwnedByYou" not in str(e) and "BucketAlreadyExists" not in str(e):
                raise


def exists(client, bucket, key) -> bool:
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


def parse_utc_iso(s: str | datetime) -> datetime:
    """Parse an ISO-8601 date/timestamp string into a timezone-aware UTC datetime."""
    if isinstance(s, datetime):
        return s.astimezone(timezone.utc) if s.tzinfo is not None else s.replace(tzinfo=timezone.utc)
    dt = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc) if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def list_raw(c, bucket: str, prefix: str, start: datetime | str, end: datetime | str):
    """List raw GDELT export zip objects in [start, end) sorted by file timestamp (UTC)."""
    start_dt = parse_utc_iso(start)
    end_dt = parse_utc_iso(end)
    keys = []
    for page in c.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            k = o["Key"]
            if k.endswith(".export.CSV.zip"):
                t = datetime.strptime(k.rsplit("/", 1)[1][:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
                if start_dt <= t < end_dt:
                    keys.append((t, k))
    return sorted(keys)

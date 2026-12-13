"""Delete mutable streaming state (checkpoints & warehouse) in MinIO/S3 while preserving immutable raw/."""
import argparse
from common.config import env
from common.s3 import s3


def wipe_prefix(client, bucket: str, prefix: str) -> int:
    deleted = 0
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            client.delete_objects(Bucket=bucket, Delete={"Objects": objs})
            deleted += len(objs)
    return deleted


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--prefixes",
        nargs="+",
        default=["checkpoints/", "warehouse/bronze/", "warehouse/silver/", "warehouse/gold/"],
    )
    a = ap.parse_args()
    bucket, client = env("S3_BUCKET", "gdelt"), s3()
    for p in a.prefixes:
        norm = p.lstrip("/")
        if norm.startswith("raw"):
            raise SystemExit("Refusing to wipe immutable raw/ prefix")
        n = wipe_prefix(client, bucket, p)
        print(f"deleted {n} objects under s3://{bucket}/{p}")


if __name__ == "__main__":
    main()

import os, boto3
from botocore.config import Config


def s3():
    return boto3.client(
        "s3", endpoint_url=os.environ.get("S3_ENDPOINT"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY"), aws_secret_access_key=os.environ.get("S3_SECRET_KEY"),
        config=Config(max_pool_connections=64, retries={"max_attempts": 5}),
    )


def exists(client, bucket, key) -> bool:
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False

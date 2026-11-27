import os

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config


def get_r2_client():
    required = ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY")
    missing = [name for name in required if not os.environ.get(name, "").strip()]
    if missing:
        raise ValueError(f"Missing R2 configuration: {', '.join(missing)}")
    account_id = os.environ["R2_ACCOUNT_ID"].strip()
    return boto3.client(
        service_name="s3",
        endpoint_url=os.environ.get("R2_ENDPOINT_URL")
        or f"https://{account_id}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
        config=Config(
            retries={"total_max_attempts": 5, "mode": "standard"},
            connect_timeout=15,
            read_timeout=300,
            max_pool_connections=8,
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def get_transfer_config() -> TransferConfig:
    chunk_size = 64 * 1024 * 1024  # 64 MB per part
    return TransferConfig(
        multipart_threshold=chunk_size,
        multipart_chunksize=chunk_size,
        max_concurrency=4,
        use_threads=True,
    )

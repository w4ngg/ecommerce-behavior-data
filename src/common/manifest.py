from contextlib import closing
from typing import Any, Literal

from pydantic import BaseModel, Field


class OutputArtifact(BaseModel):
    key: str
    size_bytes: int = Field(gt=0)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    verification: Literal["sha256-readback"]


class BatchManifest(BaseModel):
    batch_id: str
    stage: str
    contract_version: str
    git_commit: str
    created_at_utc: str
    input_files: list[dict[str, str]]
    output_prefix: str
    # Legacy strings remain readable, but raw ingestion revalidates them before skipping.
    output_files: list[OutputArtifact | str]
    row_count: int | None = None
    status: str = "COMPLETED"
    metadata: dict[str, Any] = Field(default_factory=dict)


def load_manifest(s3_client, bucket: str, manifest_key: str) -> BatchManifest | None:
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=manifest_key)
    except s3_client.exceptions.NoSuchKey:
        return None

    # Permission, network, JSON and schema errors must propagate.
    with closing(obj["Body"]) as body:
        return BatchManifest.model_validate_json(body.read())


def head_object_or_none(s3_client, bucket: str, key: str) -> dict | None:
    try:
        return s3_client.head_object(Bucket=bucket, Key=key)
    except s3_client.exceptions.ClientError as error:
        # HeadObject commonly returns a generic 404 instead of a typed NoSuchKey.
        if error.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            return None
        raise


def is_batch_completed(
    s3_client,
    bucket: str,
    manifest_key: str,
    expected_commit: str,
    expected_contract_version: str | None = None,
) -> bool:
    manifest = load_manifest(s3_client, bucket, manifest_key)
    return bool(
        manifest
        and manifest.status == "COMPLETED"
        and manifest.git_commit == expected_commit
        and (
            expected_contract_version is None
            or manifest.contract_version == expected_contract_version
        )
    )


def commit_manifest(s3_client, bucket: str, manifest_key: str, manifest: BatchManifest) -> None:
    s3_client.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=manifest.model_dump_json(indent=2).encode("utf-8"),
        ContentType="application/json",
    )

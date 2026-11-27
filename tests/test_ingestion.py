import gzip
import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest
import requests
from botocore.client import BaseClient
from botocore.exceptions import ClientError
from pydantic import ValidationError
from requests.structures import CaseInsensitiveDict

from src.common.manifest import (
    BatchManifest,
    OutputArtifact,
    head_object_or_none,
    is_batch_completed,
    load_manifest,
)
from src.common.r2_client import get_r2_client
from src.ingestion import ingest_from_url as ingest

URL = ingest.RAW_ARCHIVE_SOURCES[(2020, 1)]
RAW_KEY = "raw/year=2020/month=01/events.csv.gz"
MANIFEST_KEY = "manifests/raw/year=2020/month=01/manifest.json"
PAYLOAD = gzip.compress(b"event_time,event_type,user_id\n2020-01-01,purchase,123\n", mtime=0)


@pytest.fixture(autouse=True)
def block_external_network(monkeypatch):
    def blocked(*args, **kwargs):
        raise AssertionError("Tests must not make HTTP or R2 requests")

    monkeypatch.setattr(requests.sessions.Session, "request", blocked)
    monkeypatch.setattr(BaseClient, "_make_api_call", blocked)
    monkeypatch.setattr(ingest.time, "sleep", lambda _: None)


class NoSuchKey(ClientError):
    pass


def api_error(code, operation="GetObject"):
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


class FakeS3:
    exceptions = SimpleNamespace(NoSuchKey=NoSuchKey, ClientError=ClientError)

    def __init__(self):
        self.objects = {}
        self.uploads = 0
        self.bodies = []
        self.upload_error = None
        self.commit_error = None
        self.corrupt_upload = False

    def get_object(self, Bucket, Key, **kwargs):
        if Key not in self.objects:
            raise NoSuchKey({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        data = self.objects[Key]
        if kwargs.get("IfMatch") not in (None, self.etag(data)):
            raise api_error("PreconditionFailed")
        body = io.BytesIO(data)
        self.bodies.append(body)
        return {"Body": body}

    @staticmethod
    def etag(data):
        return '"' + hashlib.sha256(data).hexdigest() + '"'

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise api_error("404", "HeadObject")
        data = self.objects[Key]
        return {"ContentLength": len(data), "ETag": self.etag(data)}

    def upload_file(self, Filename, Bucket, Key, **kwargs):
        if self.upload_error:
            raise self.upload_error
        self.uploads += 1
        data = Path(Filename).read_bytes()
        self.objects[Key] = data[:-1] + bytes([data[-1] ^ 1]) if self.corrupt_upload else data

    def put_object(self, Bucket, Key, Body, **kwargs):
        if self.commit_error:
            raise self.commit_error
        self.objects[Key] = Body


class FakeResponse:
    def __init__(self, status=200, body=PAYLOAD, headers=None, error=None):
        self.status_code = status
        self.body = body
        self.headers = CaseInsensitiveDict(headers or {})
        self.error = error

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}", response=self)

    def iter_content(self, chunk_size):
        if self.body:
            yield self.body
        if self.error:
            raise self.error


def mock_responses(monkeypatch, *responses):
    pending = iter(responses)
    calls = []

    def get(url, **kwargs):
        calls.append(kwargs)
        return next(pending)

    monkeypatch.setattr(ingest.requests, "get", get)
    return calls


def partial_cache(path, data, total=None, validator=None):
    path.write_bytes(data)
    ingest._save_download_state(
        path,
        {
            "url": URL,
            "total_bytes": total,
            "validator": validator or ["ETag", '"version-1"'],
        },
    )


def make_manifest(data=PAYLOAD):
    checksum = hashlib.sha256(data).hexdigest()
    return BatchManifest(
        batch_id="raw_2020_01",
        stage="raw",
        contract_version="1.0.0",
        git_commit="test-commit",
        created_at_utc="2026-11-27T00:00:00+00:00",
        input_files=[{"path": URL, "sha256": checksum}],
        output_prefix="raw/year=2020/month=01/",
        output_files=[
            OutputArtifact(
                key=RAW_KEY,
                size_bytes=len(data),
                sha256=checksum,
                verification="sha256-readback",
            )
        ],
    )


def run_ingest(client, directory, **kwargs):
    ingest.ingest_single_month(
        2020,
        1,
        "test-bucket",
        "1.0.0",
        "test-commit",
        s3_client=client,
        cache_dir=directory,
        **kwargs,
    )


def test_download_valid_archive_and_reuse_verified_cache(tmp_path, monkeypatch):
    calls = mock_responses(monkeypatch, FakeResponse(headers={"Content-Length": str(len(PAYLOAD))}))
    path = tmp_path / "events.csv.gz"
    assert ingest._download_with_resume(URL, path, "test") == len(PAYLOAD)
    assert ingest._download_with_resume(URL, path, "test") == len(PAYLOAD)
    assert len(calls) == 1
    assert path.read_bytes() == PAYLOAD


@pytest.mark.parametrize("body", [b"", b"<html>error</html>", PAYLOAD[:-4], gzip.compress(b"")])
def test_empty_non_gzip_and_truncated_downloads_are_rejected(tmp_path, monkeypatch, body):
    mock_responses(monkeypatch, FakeResponse(body=body))
    path = tmp_path / "events.csv.gz"
    with pytest.raises(ingest.DownloadValidationError):
        ingest._download_with_resume(URL, path, "test", max_retries=1)
    assert not path.exists()


def test_stream_interruption_resumes_with_range_and_if_range(tmp_path, monkeypatch):
    split = 12
    calls = mock_responses(
        monkeypatch,
        FakeResponse(
            body=PAYLOAD[:split],
            headers={"ETag": '"version-1"', "Content-Length": str(len(PAYLOAD))},
            error=requests.ConnectionError("interrupted"),
        ),
        FakeResponse(
            status=206,
            body=PAYLOAD[split:],
            headers={
                "ETag": '"version-1"',
                "Content-Range": f"bytes {split}-{len(PAYLOAD) - 1}/{len(PAYLOAD)}",
                "Content-Length": str(len(PAYLOAD) - split),
            },
        ),
    )
    path = tmp_path / "events.csv.gz"
    assert ingest._download_with_resume(URL, path, "test") == len(PAYLOAD)
    assert calls[1]["headers"]["Range"] == f"bytes={split}-"
    assert calls[1]["headers"]["If-Range"] == '"version-1"'
    assert calls[0]["headers"]["Accept-Encoding"] == "identity"
    assert path.read_bytes() == PAYLOAD


def test_network_failure_preserves_partial_download(tmp_path, monkeypatch):
    mock_responses(
        monkeypatch,
        FakeResponse(
            body=PAYLOAD[:12],
            headers={"ETag": '"version-1"'},
            error=requests.ConnectionError("interrupted"),
        ),
    )
    path = tmp_path / "events.csv.gz"
    with pytest.raises(requests.ConnectionError):
        ingest._download_with_resume(URL, path, "test", max_retries=1)
    assert path.read_bytes() == PAYLOAD[:12]
    assert ingest._state_path(path).exists()


def test_416_only_accepts_exact_size_and_matching_source(tmp_path, monkeypatch):
    path = tmp_path / "events.csv.gz"
    partial_cache(path, PAYLOAD, len(PAYLOAD))
    mock_responses(
        monkeypatch,
        FakeResponse(
            status=416, headers={"Content-Range": f"bytes */{len(PAYLOAD)}", "ETag": '"version-1"'}
        ),
    )
    assert ingest._download_with_resume(URL, path, "test", max_retries=1) == len(PAYLOAD)


@pytest.mark.parametrize("size_delta,etag", [(1, '"version-1"'), (0, '"version-2"'), (0, None)])
def test_416_never_accepts_oversized_or_changed_cache(tmp_path, monkeypatch, size_delta, etag):
    path = tmp_path / "events.csv.gz"
    partial_cache(path, PAYLOAD, len(PAYLOAD))
    headers = {"Content-Range": f"bytes */{len(PAYLOAD) - size_delta}"}
    if etag:
        headers["ETag"] = etag
    mock_responses(monkeypatch, FakeResponse(status=416, headers=headers))
    with pytest.raises(ingest.DownloadValidationError):
        ingest._download_with_resume(URL, path, "test", max_retries=1)
    assert not path.exists()


@pytest.mark.parametrize("start,etag", [(11, '"version-1"'), (12, '"version-2"')])
def test_partial_response_must_match_offset_and_source(tmp_path, monkeypatch, start, etag):
    path = tmp_path / "events.csv.gz"
    partial_cache(path, PAYLOAD[:12], len(PAYLOAD))
    mock_responses(
        monkeypatch,
        FakeResponse(
            status=206,
            body=PAYLOAD[start:],
            headers={
                "Content-Range": f"bytes {start}-{len(PAYLOAD) - 1}/{len(PAYLOAD)}",
                "ETag": etag,
            },
        ),
    )
    with pytest.raises(ingest.DownloadValidationError):
        ingest._download_with_resume(URL, path, "test", max_retries=1)


def test_200_after_range_replaces_old_partial_data(tmp_path, monkeypatch):
    path = tmp_path / "events.csv.gz"
    partial_cache(path, b"old-partial", 100)
    mock_responses(monkeypatch, FakeResponse(headers={"ETag": '"version-2"'}))
    assert ingest._download_with_resume(URL, path, "test") == len(PAYLOAD)
    assert path.read_bytes() == PAYLOAD


@pytest.mark.parametrize("validator", [None, ["ETag"], ["ETag", "W/weak"]])
def test_cache_without_valid_validator_is_restarted(tmp_path, monkeypatch, validator):
    path = tmp_path / "events.csv.gz"
    path.write_bytes(b"untrusted-partial")
    ingest._save_download_state(path, {"url": URL, "validator": validator})
    calls = mock_responses(monkeypatch, FakeResponse())
    ingest._download_with_resume(URL, path, "test")
    assert "Range" not in calls[0]["headers"]
    assert path.read_bytes() == PAYLOAD


def test_short_body_is_not_marked_complete(tmp_path, monkeypatch):
    path = tmp_path / "events.csv.gz"
    mock_responses(
        monkeypatch,
        FakeResponse(
            body=PAYLOAD[:12], headers={"ETag": '"version-1"', "Content-Length": str(len(PAYLOAD))}
        ),
    )
    with pytest.raises(requests.ConnectionError):
        ingest._download_with_resume(URL, path, "test", max_retries=1)
    assert not ingest._load_download_state(path, URL).get("complete")


def test_missing_manifest_is_distinct_from_permission_failure(monkeypatch):
    client = FakeS3()
    assert load_manifest(client, "test-bucket", MANIFEST_KEY) is None
    monkeypatch.setattr(
        client, "get_object", lambda **_: (_ for _ in ()).throw(api_error("AccessDenied"))
    )
    with pytest.raises(ClientError):
        load_manifest(client, "test-bucket", MANIFEST_KEY)


def test_invalid_manifest_propagates_and_closes_body():
    client = FakeS3()
    client.objects[MANIFEST_KEY] = b"not-json"
    with pytest.raises(ValidationError):
        load_manifest(client, "test-bucket", MANIFEST_KEY)
    assert client.bodies[-1].closed


def test_head_only_suppresses_not_found(monkeypatch):
    client = FakeS3()
    assert head_object_or_none(client, "test-bucket", RAW_KEY) is None
    monkeypatch.setattr(
        client,
        "head_object",
        lambda **_: (_ for _ in ()).throw(api_error("AccessDenied", "HeadObject")),
    )
    with pytest.raises(ClientError):
        head_object_or_none(client, "test-bucket", RAW_KEY)


@pytest.mark.parametrize("raw", [None, b"short", PAYLOAD[:-1] + bytes([PAYLOAD[-1] ^ 1])])
def test_missing_or_corrupted_object_is_not_skipped(raw):
    client = FakeS3()
    client.objects[MANIFEST_KEY] = make_manifest().model_dump_json().encode()
    if raw is not None:
        client.objects[RAW_KEY] = raw
    assert not ingest._is_raw_already_ingested(client, "test-bucket", MANIFEST_KEY, URL, RAW_KEY)


def test_skip_requires_real_remote_checksum_match():
    client = FakeS3()
    client.objects[MANIFEST_KEY] = make_manifest().model_dump_json().encode()
    client.objects[RAW_KEY] = PAYLOAD
    assert ingest._is_raw_already_ingested(client, "test-bucket", MANIFEST_KEY, URL, RAW_KEY)
    assert all(body.closed for body in client.bodies)
    assert is_batch_completed(client, "test-bucket", MANIFEST_KEY, "test-commit", "1.0.0")
    assert not is_batch_completed(client, "test-bucket", MANIFEST_KEY, "other-commit")


def test_ingest_commits_structured_manifest_after_readback_and_cleans_cache(tmp_path, monkeypatch):
    client = FakeS3()
    mock_responses(monkeypatch, FakeResponse())
    run_ingest(client, tmp_path)
    manifest = load_manifest(client, "test-bucket", MANIFEST_KEY)
    assert manifest.output_files[0].sha256 == hashlib.sha256(PAYLOAD).hexdigest()
    assert manifest.row_count is None
    assert client.objects[RAW_KEY] == PAYLOAD
    assert list(tmp_path.iterdir()) == []
    run_ingest(client, tmp_path)
    assert client.uploads == 1


def test_upload_failure_keeps_verified_cache(tmp_path, monkeypatch):
    client = FakeS3()
    client.upload_error = RuntimeError("upload interrupted")
    mock_responses(monkeypatch, FakeResponse())
    with pytest.raises(RuntimeError, match="upload interrupted"):
        run_ingest(client, tmp_path)
    assert list(tmp_path.glob("*.csv.gz"))
    assert MANIFEST_KEY not in client.objects


def test_manifest_failure_can_retry_without_redownload_or_reupload(tmp_path, monkeypatch):
    client = FakeS3()
    client.commit_error = RuntimeError("commit interrupted")
    calls = mock_responses(monkeypatch, FakeResponse())
    with pytest.raises(RuntimeError, match="commit interrupted"):
        run_ingest(client, tmp_path)
    assert list(tmp_path.glob("*.csv.gz"))
    client.commit_error = None
    run_ingest(client, tmp_path)
    assert len(calls) == 1
    assert client.uploads == 1
    assert MANIFEST_KEY in client.objects


def test_same_size_corrupt_upload_never_commits_manifest(tmp_path, monkeypatch):
    client = FakeS3()
    client.corrupt_upload = True
    mock_responses(monkeypatch, FakeResponse())
    with pytest.raises(RuntimeError, match="SHA-256"):
        run_ingest(client, tmp_path)
    assert MANIFEST_KEY not in client.objects
    assert list(tmp_path.glob("*.csv.gz"))


def test_conflicting_raw_object_requires_force(tmp_path, monkeypatch):
    client = FakeS3()
    client.objects[RAW_KEY] = b"existing-data"
    mock_responses(monkeypatch, FakeResponse(), FakeResponse())
    with pytest.raises(RuntimeError, match="--force"):
        run_ingest(client, tmp_path)
    assert client.objects[RAW_KEY] == b"existing-data"
    assert client.uploads == 0
    run_ingest(client, tmp_path, force=True)
    assert client.objects[RAW_KEY] == PAYLOAD


def test_legacy_manifest_is_upgraded_without_overwriting_matching_raw(tmp_path, monkeypatch):
    client = FakeS3()
    legacy = make_manifest().model_dump()
    legacy["output_files"] = [f"{RAW_KEY} (bytes:{len(PAYLOAD)})"]
    legacy["row_count"] = -1
    client.objects[MANIFEST_KEY] = json.dumps(legacy).encode()
    client.objects[RAW_KEY] = PAYLOAD
    mock_responses(monkeypatch, FakeResponse())
    run_ingest(client, tmp_path)
    assert client.uploads == 0
    assert isinstance(
        load_manifest(client, "test-bucket", MANIFEST_KEY).output_files[0], OutputArtifact
    )


@pytest.mark.parametrize("content", ["", "[]", "contract_version: 1", "dataset: test"])
def test_invalid_contract_does_not_silently_default(tmp_path, content):
    path = tmp_path / "contract.yaml"
    path.write_text(content)
    with pytest.raises((TypeError, ValueError)):
        ingest._get_contract_version(path)


def test_missing_contract_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        ingest._get_contract_version(tmp_path / "missing.yaml")


def test_git_provenance_marks_dirty_tree(monkeypatch):
    outputs = iter([b"abc123\n", b" M src/ingestion/ingest_from_url.py\n"])
    monkeypatch.setattr(ingest.subprocess, "check_output", lambda *args, **kwargs: next(outputs))
    assert ingest._get_git_commit() == "abc123-dirty"


def test_r2_configuration_fails_before_client_creation_if_missing(monkeypatch):
    for name in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValueError, match="R2_ACCOUNT_ID"):
        get_r2_client()


def test_r2_client_uses_explicit_endpoint_and_retry_configuration(monkeypatch):
    for name in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "test-value")
    monkeypatch.delenv("R2_ENDPOINT_URL", raising=False)
    captured = {}
    monkeypatch.setattr(boto3, "client", lambda **kwargs: captured.update(kwargs) or captured)
    client = get_r2_client()
    assert client["endpoint_url"] == "https://test-value.r2.cloudflarestorage.com"
    assert client["config"].retries["total_max_attempts"] == 5


def test_cli_rejects_conflicting_targets_without_creating_client(monkeypatch):
    monkeypatch.setattr(ingest, "load_dotenv", lambda *args: None)
    monkeypatch.setattr(ingest.sys, "argv", ["ingest", "--all", "--year", "2020"])
    with pytest.raises(SystemExit) as error:
        ingest.main()
    assert error.value.code == 2

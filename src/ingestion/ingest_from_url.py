import argparse
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import zlib
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import requests
import yaml
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv

from src.common.manifest import (
    BatchManifest,
    OutputArtifact,
    commit_manifest,
    head_object_or_none,
    load_manifest,
)
from src.common.r2_client import get_r2_client, get_transfer_config

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BASE_URL = "https://data.rees46.com/datasets/marketplace"
CHUNK_SIZE = 8 * 1024 * 1024
RAW_ARCHIVE_SOURCES: dict[tuple[int, int], str] = {
    (2019, 10): f"{BASE_URL}/2019-Oct.csv.gz",
    (2019, 11): f"{BASE_URL}/2019-Nov.csv.gz",
    (2019, 12): f"{BASE_URL}/2019-Dec.csv.gz",
    (2020, 1): f"{BASE_URL}/2020-Jan.csv.gz",
    (2020, 2): f"{BASE_URL}/2020-Feb.csv.gz",
    (2020, 3): f"{BASE_URL}/2020-Mar.csv.gz",
    (2020, 4): f"{BASE_URL}/2020-Apr.csv.gz",
}


class DownloadValidationError(ValueError):
    """Downloaded bytes cannot safely be used or combined with cached bytes."""


def _get_git_commit() -> str:
    try:
        commit = (
            subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=PROJECT_ROOT, stderr=subprocess.DEVNULL
            )
            .decode()
            .strip()
        )
        dirty = subprocess.check_output(
            ["git", "status", "--porcelain"], cwd=PROJECT_ROOT, stderr=subprocess.DEVNULL
        ).strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return "unversioned"
    return f"{commit}-dirty" if dirty else commit


def _get_contract_version(contract_path: Path) -> str:
    with contract_path.open(encoding="utf-8") as stream:
        data = yaml.safe_load(stream)
    if not isinstance(data, dict):
        raise TypeError(f"Contract must be a YAML mapping: {contract_path}")
    version = data.get("contract_version")
    if not isinstance(version, str) or not version.strip():
        raise ValueError(f"Contract requires a non-empty string contract_version: {contract_path}")
    return version.strip()


def _compute_file_sha256(file_path: Path) -> str:
    hasher = hashlib.sha256()
    with file_path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(CHUNK_SIZE), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _remote_sha256(s3_client, bucket: str, key: str, head: dict) -> tuple[str, int]:
    kwargs = {"Bucket": bucket, "Key": key}
    if head.get("ETag"):
        kwargs["IfMatch"] = head["ETag"]
    obj = s3_client.get_object(**kwargs)
    hasher = hashlib.sha256()
    size = 0
    with closing(obj["Body"]) as body:
        for chunk in iter(lambda: body.read(CHUNK_SIZE), b""):
            hasher.update(chunk)
            size += len(chunk)
    return hasher.hexdigest(), size


def _is_raw_already_ingested(
    s3_client, bucket: str, manifest_key: str, expected_url: str, target_key: str
) -> bool:
    manifest = load_manifest(s3_client, bucket, manifest_key)
    if manifest is None or manifest.status != "COMPLETED" or manifest.stage != "raw":
        return False
    if not manifest.input_files or manifest.input_files[0].get("path") != expected_url:
        return False
    artifact = next(
        (
            item
            for item in manifest.output_files
            if isinstance(item, OutputArtifact) and item.key == target_key
        ),
        None,
    )
    if artifact is None or manifest.input_files[0].get("sha256") != artifact.sha256:
        return False  # Upgrade legacy manifests after validating the original archive.
    head = head_object_or_none(s3_client, bucket, target_key)
    if head is None or head["ContentLength"] != artifact.size_bytes:
        return False
    checksum, size = _remote_sha256(s3_client, bucket, target_key, head)
    return checksum == artifact.sha256 and size == artifact.size_bytes


def _state_path(dest_path: Path) -> Path:
    return dest_path.with_name(dest_path.name + ".download.json")


def _load_download_state(dest_path: Path, url: str) -> dict:
    path = _state_path(dest_path)
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    if not isinstance(data, dict) or data.get("url") != url:
        return {}
    validator = data.get("validator")
    if validator is not None and not (
        isinstance(validator, list)
        and len(validator) == 2
        and validator[0] == "ETag"
        and isinstance(validator[1], str)
        and validator[1].startswith('"')
        and validator[1].endswith('"')
    ):
        return {}
    total = data.get("total_bytes")
    if total is not None and (type(total) is not int or total < 1):
        return {}
    if data.get("complete") and not (
        type(data.get("size_bytes")) is int
        and data["size_bytes"] > 0
        and isinstance(data.get("sha256"), str)
        and re.fullmatch(r"[0-9a-f]{64}", data["sha256"])
    ):
        return {}
    return data


def _save_download_state(dest_path: Path, state: dict) -> None:
    path = _state_path(dest_path)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(state), encoding="utf-8")
    temporary.replace(path)


def _discard_download(dest_path: Path) -> None:
    dest_path.unlink(missing_ok=True)
    _state_path(dest_path).unlink(missing_ok=True)


def _validator(headers) -> tuple[str, str] | None:
    etag = headers.get("ETag")
    if etag and etag.startswith('"') and etag.endswith('"'):
        return "ETag", etag
    return None


def _validate_gzip_archive(path: Path) -> None:
    if not path.exists() or path.stat().st_size == 0:
        raise DownloadValidationError("Downloaded archive is empty")
    try:
        with path.open("rb") as stream:
            if stream.read(2) != b"\x1f\x8b":
                raise DownloadValidationError("Downloaded file does not have a gzip header")
        with gzip.open(path, "rb") as stream:
            if not stream.read(1):
                raise DownloadValidationError("Gzip archive has no uncompressed data")
            while stream.read(CHUNK_SIZE):
                pass  # Read to EOF to validate gzip trailers, CRC and all members.
    except (gzip.BadGzipFile, EOFError, zlib.error) as error:
        raise DownloadValidationError(f"Invalid or truncated gzip archive: {error}") from error


def _finish_download(dest_path: Path, state: dict, size: int) -> int:
    _validate_gzip_archive(dest_path)
    _save_download_state(
        dest_path,
        {**state, "complete": True, "size_bytes": size, "sha256": _compute_file_sha256(dest_path)},
    )
    return size


def _download_with_resume(url: str, dest_path: Path, partition: str, max_retries: int = 5) -> int:
    """Resume only validated ranges of the same representation; retain cache on I/O failure."""
    if max_retries < 1:
        raise ValueError("max_retries must be positive")
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    state = _load_download_state(dest_path, url)
    if dest_path.exists() and state.get("complete"):
        if dest_path.stat().st_size == state.get("size_bytes") and _compute_file_sha256(
            dest_path
        ) == state.get("sha256"):
            return dest_path.stat().st_size
        _discard_download(dest_path)

    for attempt in range(1, max_retries + 1):
        state = _load_download_state(dest_path, url)
        downloaded = dest_path.stat().st_size if dest_path.exists() else 0
        validator = state.get("validator")
        if downloaded and not validator:
            # Bytes without a source validator cannot be safely resumed.
            _discard_download(dest_path)
            downloaded = 0
        headers = {"User-Agent": "CustomerRetentionIngestion/1.0", "Accept-Encoding": "identity"}
        if downloaded:
            headers.update({"Range": f"bytes={downloaded}-", "If-Range": validator[1]})
            print(f"[RESUME] {partition}: {downloaded} bytes; attempt {attempt}", flush=True)

        try:
            with requests.get(url, headers=headers, stream=True, timeout=(15, 120)) as response:
                response_validator = _validator(response.headers)
                if response.status_code == 416:
                    match = re.fullmatch(
                        r"bytes \*/(\d+)", response.headers.get("Content-Range", "")
                    )
                    if (
                        downloaded > 0
                        and match
                        and int(match[1]) == downloaded
                        and response_validator is not None
                        and list(response_validator) == validator
                        and state.get("total_bytes") in (None, downloaded)
                    ):
                        return _finish_download(dest_path, state, downloaded)
                    raise DownloadValidationError("416 does not prove the cached file is complete")

                response.raise_for_status()
                if response.status_code not in {200, 206}:
                    raise DownloadValidationError(f"Unexpected HTTP status: {response.status_code}")
                if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                    raise DownloadValidationError("Source ignored Accept-Encoding: identity")

                raw_length = response.headers.get("Content-Length")
                if raw_length is not None and not raw_length.isdigit():
                    raise DownloadValidationError("Invalid Content-Length")
                response_length = int(raw_length) if raw_length is not None else None
                if response.status_code == 206:
                    match = re.fullmatch(
                        r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("Content-Range", "")
                    )
                    if not downloaded or not match:
                        raise DownloadValidationError("Unexpected or malformed partial response")
                    start, end, total = map(int, match.groups())
                    if (
                        start != downloaded
                        or end != total - 1
                        or end < start
                        or state.get("total_bytes") not in (None, total)
                        or (response_length is not None and response_length != end - start + 1)
                        or (
                            response_validator is not None and list(response_validator) != validator
                        )
                    ):
                        raise DownloadValidationError(
                            "Range or source version does not match cache"
                        )
                    mode = "ab"
                    next_validator = validator
                else:
                    downloaded = 0  # Server ignored Range or If-Range detected a changed source.
                    total = response_length
                    mode = "wb"
                    next_validator = list(response_validator) if response_validator else None

                state = {"url": url, "validator": next_validator, "total_bytes": total}
                _save_download_state(dest_path, state)
                received = 0
                last_reported = downloaded
                with dest_path.open(mode) as stream:
                    for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                        if not chunk:
                            continue
                        stream.write(chunk)
                        received += len(chunk)
                        if downloaded + received - last_reported >= 250 * 1024 * 1024:
                            last_reported = downloaded + received
                            print(f"[DOWNLOAD] {partition}: {last_reported} bytes", flush=True)
                downloaded += received
                if (response_length is not None and received != response_length) or (
                    total is not None and downloaded != total
                ):
                    raise requests.ConnectionError("Response length does not match advertised size")
                return _finish_download(dest_path, state, downloaded)

        except DownloadValidationError:
            _discard_download(dest_path)  # Never append to a known-invalid archive.
            if attempt == max_retries:
                raise
        except requests.HTTPError as error:
            status = error.response.status_code if error.response is not None else None
            if status not in {408, 429, 500, 502, 503, 504} or attempt == max_retries:
                raise
        except requests.RequestException:
            if attempt == max_retries:
                raise
        print(f"[RETRY] {partition}: attempt {attempt + 1}/{max_retries}", flush=True)
        time.sleep(2**attempt)

    raise RuntimeError("Download attempts exhausted")


class UploadProgressTracker:
    def __init__(self, total_bytes: int, label: str):
        self._total = total_bytes
        self._seen = 0
        self._label = label
        self._last_pct = -1
        self._lock = threading.Lock()

    def __call__(self, bytes_amount: int):
        with self._lock:
            self._seen += bytes_amount
            if self._total > 0:
                pct = int((self._seen / self._total) * 100)
                if pct >= self._last_pct + 10 or pct == 100:
                    self._last_pct = pct
                    print(f"[UPLOAD] {self._label}: {pct}%", flush=True)


def ingest_single_month(
    year: int,
    month: int,
    bucket: str,
    contract_version: str,
    git_commit: str,
    force: bool = False,
    *,
    s3_client=None,
    cache_dir: Path | None = None,
) -> None:
    if (year, month) not in RAW_ARCHIVE_SOURCES:
        raise ValueError(f"No URL configured for {year}-{month:02d}")
    url = RAW_ARCHIVE_SOURCES[(year, month)]
    s3 = s3_client if s3_client is not None else get_r2_client()
    partition = f"year={year}/month={month:02d}"
    target_key = f"raw/{partition}/events.csv.gz"
    manifest_key = f"manifests/raw/{partition}/manifest.json"
    if not force and _is_raw_already_ingested(s3, bucket, manifest_key, url, target_key):
        print(f"[SKIP] {partition}: manifest and R2 object verified", flush=True)
        return

    cache_dir = cache_dir or Path(tempfile.gettempdir()) / "customer-retention-ingestion"
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache_id = hashlib.sha256(f"{bucket}:{url}".encode()).hexdigest()[:16]
    tmp_file = cache_dir / f"{year}_{month:02d}_{cache_id}.csv.gz"
    if force:
        _discard_download(tmp_file)
    succeeded = False
    try:
        print(f"[DOWNLOAD] {url} -> {tmp_file}", flush=True)
        total_bytes = _download_with_resume(url, tmp_file, partition)
        file_sha256 = _compute_file_sha256(tmp_file)
        head = head_object_or_none(s3, bucket, target_key)
        already_matches = False
        if head is not None:
            checksum, size = _remote_sha256(s3, bucket, target_key, head)
            already_matches = checksum == file_sha256 and size == total_bytes
            if not already_matches and not force:
                raise RuntimeError(
                    f"Existing R2 object differs: {target_key}. Review it before using --force."
                )
        if not already_matches:
            s3.upload_file(
                Filename=str(tmp_file),
                Bucket=bucket,
                Key=target_key,
                ExtraArgs={
                    "ContentType": "application/gzip",
                    "Metadata": {"sha256": file_sha256},
                },
                Config=get_transfer_config(),
                Callback=UploadProgressTracker(total_bytes, partition),
            )
            head = head_object_or_none(s3, bucket, target_key)
            if head is None or head["ContentLength"] != total_bytes:
                raise RuntimeError(f"Missing object or size mismatch after upload: {target_key}")
            print(f"[VERIFY] Reading R2 object to compare SHA-256: {target_key}", flush=True)
            checksum, size = _remote_sha256(s3, bucket, target_key, head)
            if checksum != file_sha256 or size != total_bytes:
                raise RuntimeError(f"SHA-256 or size mismatch after upload: {target_key}")

        manifest = BatchManifest(
            batch_id=f"raw_{year}_{month:02d}",
            stage="raw",
            contract_version=contract_version,
            git_commit=git_commit,
            created_at_utc=datetime.now(UTC).isoformat(),
            input_files=[{"path": url, "sha256": file_sha256}],
            output_prefix=f"raw/{partition}/",
            output_files=[
                OutputArtifact(
                    key=target_key,
                    size_bytes=total_bytes,
                    sha256=file_sha256,
                    verification="sha256-readback",
                )
            ],
        )
        commit_manifest(s3, bucket, manifest_key, manifest)
        succeeded = True
        print(f"[DONE] {partition}: {manifest_key}", flush=True)
    finally:
        if succeeded:
            _discard_download(tmp_file)
        elif tmp_file.exists():
            print(f"[CACHE] Retained for retry: {tmp_file}", flush=True)


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    parser = argparse.ArgumentParser(description="Ingest raw eCommerce archives to Cloudflare R2")
    parser.add_argument("--year", type=int, help="Target year")
    parser.add_argument("--month", type=int, help="Target month (1-12)")
    parser.add_argument(
        "--all", action="store_true", help="Ingest all configured months sequentially"
    )
    parser.add_argument(
        "--force", action="store_true", help="Allow replacement of existing raw data"
    )
    parser.add_argument(
        "--bucket", default=os.environ.get("R2_BUCKET_NAME", "customer-retention-lake")
    )
    parser.add_argument(
        "--contract", type=Path, default=PROJECT_ROOT / "src/configs/data_contract.yaml"
    )
    parser.add_argument("--cache-dir", type=Path, help="Directory for resumable download files")
    parser.add_argument("--commit", help="Git commit override")
    args = parser.parse_args()
    if args.all and (args.year is not None or args.month is not None):
        parser.error("Use --all or --year/--month, not both.")
    if not args.all and (args.year is None or args.month is None):
        parser.error("Specify --year and --month, or --all.")
    targets = sorted(RAW_ARCHIVE_SOURCES) if args.all else [(args.year, args.month)]
    if any(target not in RAW_ARCHIVE_SOURCES for target in targets):
        parser.error("Requested month is not present in RAW_ARCHIVE_SOURCES.")
    if not args.bucket.strip():
        parser.error("Bucket name must not be empty.")
    try:
        contract_version = _get_contract_version(args.contract)
        git_commit = args.commit or _get_git_commit()
        s3 = get_r2_client()
        for year, month in targets:
            ingest_single_month(
                year,
                month,
                args.bucket,
                contract_version,
                git_commit,
                force=args.force,
                s3_client=s3,
                cache_dir=args.cache_dir,
            )
    except (
        ClientError,
        BotoCoreError,
        S3UploadFailedError,
        requests.RequestException,
        OSError,
        TypeError,
        ValueError,
        RuntimeError,
        yaml.YAMLError,
    ) as error:
        print(f"[ERROR] {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("[STOPPED] Download cache retained for retry.", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())

from datetime import datetime, timezone
import hashlib
from pathlib import Path
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.common.manifest import BatchManifest, commit_manifest, is_batch_completed
from src.common.r2_client import get_r2_client


# Map tên phân vùng với URL copy từ description của Kaggle
RAW_ARCHIVE_SOURCES = {
    (2019, 10): "https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz",
    (2019, 11): "https://data.rees46.com/datasets/marketplace/2019-Nov.csv.gz",
    (2019, 12): "https://data.rees46.com/datasets/marketplace/2019-Dec.csv.gz",
    (2020, 1): "https://data.rees46.com/datasets/marketplace/2020-Jan.csv.gz",
    (2020, 2): "https://data.rees46.com/datasets/marketplace/2020-Feb.csv.gz",
    (2020, 3): "https://data.rees46.com/datasets/marketplace/2020-Mar.csv.gz",
    (2020, 4): "https://data.rees46.com/datasets/marketplace/2020-Apr.csv.gz",
}


def _build_retry_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    session.mount("https://", HTTPAdapter(max_retries=retries))
    session.mount("http://", HTTPAdapter(max_retries=retries))
    return session


def ingest_url_to_r2(
    url: str,
    bucket: str,
    year: int,
    month: int,
    contract_version: str,
    git_commit: str,
    force: bool = False,
) -> None:
    s3 = get_r2_client()
    partition = f"year={year}/month={month:02d}"
    target_key = f"raw/{partition}/events.csv.gz"
    manifest_key = f"manifests/raw/{partition}/manifest.json"

    # 1. Bỏ qua nếu batch này đã hoàn tất với đúng phiên bản code
    if not force and is_batch_completed(s3, bucket, manifest_key, git_commit):
        print(f"[SKIP] {partition} already completed for commit {git_commit}.")
        return

    # Lưu tạm ở /tmp để không chạm giới hạn 20GB của /kaggle/working
    tmp_file = Path(f"/tmp/events_{year}_{month:02d}.csv.gz")
    sha256_hasher = hashlib.sha256()
    total_bytes = 0

    try:
        print(f"[DOWNLOAD] Streaming {partition} from source URL...")
        session = _build_retry_session()
        with session.get(url, stream=True, timeout=(15, 300)) as resp:
            resp.raise_for_status()
            with tmp_file.open("wb") as f_out:
                for chunk in resp.iter_content(chunk_size=8 * 1024 * 1024):
                    if chunk:
                        f_out.write(chunk)
                        sha256_hasher.update(chunk)
                        total_bytes += len(chunk)

        file_sha256 = sha256_hasher.hexdigest()
        print(f"[UPLOAD] Uploading {total_bytes / (1024**3):.2f} GB to s3://{bucket}/{target_key}...")

        # 2. Upload nguyên file .csv.gz lên Cloudflare R2 (boto3 tự động dùng multipart upload)
        s3.upload_file(str(tmp_file), bucket, target_key)

        # 3. Chỉ ghi manifest sau khi upload thành công
        manifest = BatchManifest(
            batch_id=f"raw_{year}_{month:02d}",
            stage="raw",
            contract_version=contract_version,
            git_commit=git_commit,
            created_at_utc=datetime.now(timezone.utc).isoformat(),
            input_files=[{"path": url, "sha256": file_sha256}],
            output_prefix=f"raw/{partition}/",
            output_files=[f"{target_key} (bytes:{total_bytes})"],
            row_count=-1,  # Được cập nhật chính xác khi PySpark đọc sang tầng silver
        )
        commit_manifest(s3, bucket, manifest_key, manifest)
        print(f"[DONE] Committed manifest at {manifest_key}")

    finally:
        # 4. Giải phóng ổ đĩa tạm /tmp trước khi chạy tháng tiếp theo
        if tmp_file.exists():
            tmp_file.unlink()
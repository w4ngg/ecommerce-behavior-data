"""Read committed Silver inputs for EDA without publishing or deleting R2 data."""

import hashlib
import json
import re
import shutil
from contextlib import closing
from datetime import date, timedelta
from functools import reduce
from pathlib import Path, PurePosixPath

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from src.common.manifest import OutputArtifact, head_object_or_none, load_manifest
from src.common.r2_client import get_transfer_config

EDA_COLUMNS = (
    "event_time",
    "event_date",
    "event_type",
    "user_id",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_session",
    "is_valid_purchase",
    "warning_codes",
)


def month_bounds(month: str) -> tuple[date, date]:
    if not re.fullmatch(r"\d{4}-\d{2}", month):
        raise ValueError(f"Month must use YYYY-MM: {month}")
    start = date.fromisoformat(month + "-01")
    end = date(start.year + (start.month == 12), start.month % 12 + 1, 1)
    return start, end


def resolve_window(months, start=None, end=None, mode="train") -> tuple[list[str], date, date]:
    months = sorted(months)
    if not months or len(set(months)) != len(months):
        raise ValueError("Select at least one month, without duplicates")
    bounds = [month_bounds(month) for month in months]
    start = date.fromisoformat(start) if start else bounds[0][0]
    end = date.fromisoformat(end) if end else bounds[-1][1]
    if start >= end or start < bounds[0][0] or end > bounds[-1][1]:
        raise ValueError("Analysis window must be non-empty and inside the selected month span")
    if mode not in {"train", "descriptive"}:
        raise ValueError("ANALYSIS_MODE must be train or descriptive")
    if mode == "train" and end > date(2020, 2, 15):
        raise ValueError(
            "Train EDA must end by 2020-02-15 exclusive. Set an earlier end date; "
            "descriptive mode permits hold-out data for descriptive reporting only."
        )
    return months, start, end


def _read_report(client, bucket: str, artifact: OutputArtifact) -> dict:
    if artifact.size_bytes > 5 * 1024 * 1024:
        raise ValueError(f"Quality report exceeds 5 MiB: {artifact.key}")
    with closing(client.get_object(Bucket=bucket, Key=artifact.key)["Body"]) as body:
        payload = body.read(5 * 1024 * 1024 + 1)
    if (
        len(payload) != artifact.size_bytes
        or hashlib.sha256(payload).hexdigest() != artifact.sha256
    ):
        raise ValueError(f"Quality report checksum differs from manifest: {artifact.key}")
    report = json.loads(payload)
    if not isinstance(report, dict):
        raise ValueError(f"Quality report must be a JSON object: {artifact.key}")
    return report


def plan_silver_inputs(client, bucket, months, start, end, cache_dir: Path) -> list[dict]:
    """Freeze current monthly pointers; include event Parquet only, never old runs."""
    plans = []
    cache_dir = cache_dir.resolve()
    for month in months:
        month_start, month_end = month_bounds(month)
        if month_end <= start or month_start >= end:
            continue
        partition = f"year={month_start.year}/month={month_start.month:02d}"
        manifest_key = f"manifests/silver/{partition}/manifest.json"
        manifest = load_manifest(client, bucket, manifest_key)
        if manifest is None or manifest.stage != "silver" or manifest.status != "COMPLETED":
            raise ValueError(f"Silver month is not completed: {manifest_key}")
        if manifest.row_count is None or manifest.row_count < 0:
            raise ValueError(f"Silver manifest requires a non-negative row_count: {manifest_key}")
        prefix = manifest.output_prefix
        expected = f"silver/events/{partition}/run_id="
        if not prefix.startswith(expected) or not prefix.endswith("/"):
            raise ValueError(f"Unexpected Silver output prefix: {prefix}")
        run_id = prefix[len(expected) : -1]
        if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
            raise ValueError(f"Invalid run ID in output prefix: {prefix}")
        if manifest.metadata.get("run_id") != run_id:
            raise ValueError(f"Run ID differs between manifest and prefix: {manifest_key}")
        root = (cache_dir / prefix).resolve()
        if not root.is_relative_to(cache_dir):
            raise ValueError("Cache path escapes CACHE_DIR")
        artifacts = []
        all_event_files = []
        for output in manifest.output_files:
            key = output if isinstance(output, str) else output.key
            if not key.startswith(prefix) or not key.endswith(".parquet"):
                continue
            if not isinstance(output, OutputArtifact):
                raise ValueError(f"EDA requires structured artifacts with checksums: {key}")
            relative = PurePosixPath(key[len(prefix) :])
            if not relative.parts or ".." in relative.parts or relative.is_absolute():
                raise ValueError(f"Unsafe artifact key: {key}")
            if not (root / str(relative)).resolve().is_relative_to(root):
                raise ValueError(f"Artifact path escapes run cache: {key}")
            all_event_files.append(output)
            partition_dates = [
                part[11:] for part in relative.parts[:-1] if part.startswith("event_date=")
            ]
            if len(partition_dates) > 1:
                raise ValueError(f"Repeated event_date partition in {key}")
            if partition_dates:
                day = date.fromisoformat(partition_dates[0])
                if not month_start <= day < month_end:
                    raise ValueError(f"event_date partition is outside source month: {key}")
                if not start <= day < end:
                    continue
            artifacts.append(output)
        if not all_event_files or len({x.key for x in all_event_files}) != len(all_event_files):
            raise ValueError(f"Missing or repeated event artifacts: {manifest_key}")
        # An empty date slice still belongs to a completed month; it may have no files.
        report_key = manifest.metadata.get("quality_report_key")
        reports = [
            x
            for x in manifest.output_files
            if isinstance(x, OutputArtifact) and x.key == report_key
        ]
        if len(reports) != 1 or not report_key.startswith(
            f"silver/reports/{partition}/run_id={run_id}/"
        ):
            raise ValueError(f"Missing or inconsistent quality report artifact: {manifest_key}")
        report = _read_report(client, bucket, reports[0])
        if report.get("run_id") != run_id or report.get("silver_row_count") != manifest.row_count:
            raise ValueError(f"Quality report differs from manifest: {manifest_key}")
        raw_rows = report.get("raw_row_count")
        quarantine_rows = report.get("quarantine_row_count")
        if not isinstance(raw_rows, int) or not isinstance(quarantine_rows, int):
            raise ValueError(f"Quality report requires integer row counts: {manifest_key}")
        if raw_rows <= 0 or quarantine_rows < 0 or raw_rows != manifest.row_count + quarantine_rows:
            raise ValueError(f"Quality report row reconciliation failed: {manifest_key}")
        if manifest.row_count == 0:
            raise ValueError(
                f"No accepted Silver rows in {month}; investigate quarantine before EDA or cohort labeling"
            )
        plans.append(
            {
                "month": month,
                "manifest_key": manifest_key,
                "manifest": manifest,
                "run_id": run_id,
                "cache_root": root,
                "artifacts": artifacts,
                "report": report,
                "start": max(start, month_start),
                "end": min(end, month_end),
                "whole_month": start <= month_start and end >= month_end,
            }
        )
    if not plans:
        raise ValueError("No selected month overlaps the analysis window")
    versions = {plan["manifest"].contract_version for plan in plans}
    if len(versions) != 1:
        raise ValueError("Selected Silver months use different contract versions")
    return plans


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download_silver_inputs(client, bucket, plans, cache_dir, max_download_gib, reserve_gib) -> None:
    """Download manifest-selected files atomically; verify local bytes, with no readback GET."""
    if max_download_gib <= 0 or reserve_gib < 0:
        raise ValueError("Download budget must be positive and scratch reserve non-negative")
    cache_dir.mkdir(parents=True, exist_ok=True)
    files = [
        (artifact, plan["cache_root"] / artifact.key[len(plan["manifest"].output_prefix) :])
        for plan in plans
        for artifact in plan["artifacts"]
    ]
    total = sum(artifact.size_bytes for artifact, _ in files)
    if total > max_download_gib * 1024**3:
        raise ValueError(
            f"Selected files require {total / 1024**3:.2f} GiB; raise MAX_DOWNLOAD_GIB deliberately"
        )
    missing_bytes = sum(
        artifact.size_bytes
        for artifact, path in files
        if not path.is_file() or path.stat().st_size != artifact.size_bytes
    )
    if shutil.disk_usage(cache_dir).free < missing_bytes + reserve_gib * 1024**3:
        raise OSError("Insufficient scratch for selected files plus MIN_FREE_AFTER_DOWNLOAD_GIB")
    transfer = get_transfer_config()
    for index, (artifact, path) in enumerate(files, 1):
        if path.is_file() and path.stat().st_size == artifact.size_bytes:
            if _file_sha256(path) == artifact.sha256:
                print(f"[CACHE {index}/{len(files)}] {artifact.key}", flush=True)
                continue
        path.parent.mkdir(parents=True, exist_ok=True)
        if shutil.disk_usage(cache_dir).free < artifact.size_bytes + reserve_gib * 1024**3:
            raise OSError(f"Insufficient scratch before downloading {artifact.key}")
        head = head_object_or_none(client, bucket, artifact.key)
        if head is None or head["ContentLength"] != artifact.size_bytes:
            raise ValueError(f"Remote object size differs from manifest: {artifact.key}")
        remote_hash = head.get("Metadata", {}).get("sha256")
        if remote_hash and remote_hash != artifact.sha256:
            raise ValueError(f"Remote SHA-256 metadata differs from manifest: {artifact.key}")
        partial = path.with_name(path.name + ".partial")
        partial.unlink(missing_ok=True)
        print(
            f"[DOWNLOAD {index}/{len(files)}] {artifact.key} | {artifact.size_bytes / 1024**2:.1f} MiB",
            flush=True,
        )
        client.download_file(bucket, artifact.key, str(partial), Config=transfer)
        if (
            partial.stat().st_size != artifact.size_bytes
            or _file_sha256(partial) != artifact.sha256
        ):
            partial.unlink(missing_ok=True)
            raise ValueError(f"Downloaded Parquet checksum differs from manifest: {artifact.key}")
        partial.replace(path)


def read_silver_inputs(spark: SparkSession, plans: list[dict], start: date, end: date) -> DataFrame:
    frames = []
    for plan in plans:
        paths = [
            str(plan["cache_root"] / artifact.key[len(plan["manifest"].output_prefix) :])
            for artifact in plan["artifacts"]
        ]
        if not paths:
            continue
        frame = spark.read.option("basePath", str(plan["cache_root"])).parquet(*paths)
        if "event_date" not in frame.columns:
            frame = frame.withColumn("event_date", F.to_date("event_time"))
        missing = sorted(set(EDA_COLUMNS) - set(frame.columns))
        if missing:
            raise ValueError(f"Silver schema is missing {missing}: {plan['month']}")
        schema = {field.name: field.dataType for field in frame.schema}
        if not isinstance(schema["event_time"], T.TimestampType):
            raise TypeError("Silver event_time must be TimestampType in a UTC Spark session")
        if not isinstance(schema["price"], T.DecimalType) or not isinstance(
            schema["is_valid_purchase"], T.BooleanType
        ):
            raise TypeError("Silver requires decimal price and boolean is_valid_purchase")
        frame = frame.select(*EDA_COLUMNS).withColumn(
            "event_date", F.col("event_date").cast("date")
        )
        frame = frame.filter(
            (F.col("event_date") >= F.lit(start))
            & (F.col("event_date") < F.lit(end))
            & (F.col("event_time") >= F.to_timestamp(F.lit(start.isoformat())))
            & (F.col("event_time") < F.to_timestamp(F.lit(end.isoformat())))
        ).withColumn("_eda_month", F.lit(plan["month"]))
        frames.append(frame)
    if not frames:
        raise ValueError("The selected date partitions contain no Silver files")
    return reduce(lambda left, right: left.unionByName(right), frames)


def coverage_gaps(plans: list[dict], start: date, end: date) -> list[str]:
    """Check committed calendar coverage, including days with legitimately zero events."""
    intervals = [(plan["start"], plan["end"]) for plan in plans]
    gaps = []
    day = start
    while day < end:
        if not any(left <= day < right for left, right in intervals):
            gaps.append(day.isoformat())
        day += timedelta(days=1)
    return gaps


def input_provenance(plans: list[dict]) -> list[dict]:
    return [
        {
            "month": plan["month"],
            "manifest_key": plan["manifest_key"],
            "run_id": plan["run_id"],
            "contract_version": plan["manifest"].contract_version,
            "silver_git_commit": plan["manifest"].git_commit,
            "transform_fingerprint": plan["manifest"].metadata.get("transform_fingerprint"),
            "selected_files": [artifact.model_dump() for artifact in plan["artifacts"]],
            "coverage_start": plan["start"].isoformat(),
            "coverage_end_exclusive": plan["end"].isoformat(),
            "whole_month": plan["whole_month"],
        }
        for plan in plans
    ]

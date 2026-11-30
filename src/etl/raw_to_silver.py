"""Convert one committed raw archive at a time into versioned Silver Parquet."""

import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
import yaml

from src.common.manifest import (
    BatchManifest,
    OutputArtifact,
    commit_manifest,
    head_object_or_none,
    load_manifest,
)
from src.common.r2_client import get_r2_client, get_transfer_config
from src.ingestion.ingest_from_url import RAW_ARCHIVE_SOURCES, _get_git_commit

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CHUNK_SIZE = 8 * 1024 * 1024
INPUT_COLUMNS = (
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session",
)
RAW_SCHEMA = T.StructType(
    [T.StructField(name, T.StringType(), True) for name in INPUT_COLUMNS]
    + [T.StructField("_corrupt_record", T.StringType(), True)]
)
SILVER_COLUMNS = list(INPUT_COLUMNS) + [
    "event_date",
    "is_valid_purchase",
    "warning_codes",
    "raw_price",
    "raw_category_id",
    "_source_key",
    "_source_sha256",
    "_contract_version",
    "_run_id",
    "_processed_at_utc",
]


def load_contract(path: Path) -> dict:
    with path.open(encoding="utf-8") as stream:
        contract = yaml.safe_load(stream)
    if not isinstance(contract, dict):
        raise TypeError("Data contract must be a YAML mapping")
    if not isinstance(contract.get("contract_version"), str):
        raise ValueError("Data contract requires contract_version")
    rules = contract.get("silver")
    if not isinstance(rules, dict):
        raise TypeError("Data contract requires a silver mapping")
    events = rules.get("allowed_event_types")
    if not isinstance(events, list) or not events or not all(isinstance(x, str) for x in events):
        raise ValueError("silver.allowed_event_types must be a non-empty list of strings")
    if rules.get("price_type") != "decimal(20,2)":
        raise ValueError("This transform expects silver.price_type=decimal(20,2)")
    if rules.get("deduplication_policy") != "preserve_events":
        raise ValueError(
            "Business-event deduplication requires a separate, reliable event identity"
        )
    if rules.get("partition_column") != "event_date" or rules.get("order_by") != "event_time":
        raise ValueError("Silver requires event_date partitions ordered by event_time")
    if not isinstance(rules.get("timestamp_format"), str) or not rules["timestamp_format"]:
        raise ValueError("silver.timestamp_format must be a non-empty string")
    return contract


def configure_java_runtime() -> Path:
    """Select a Java 17/21 runtime containing Spark 4's required vector module."""
    candidates = []
    if os.environ.get("JAVA_HOME"):
        candidates.append(Path(os.environ["JAVA_HOME"]).expanduser())
    java_on_path = shutil.which("java")
    if java_on_path:
        candidates.append(Path(java_on_path).resolve().parent.parent)
    candidates.extend(path.parent.parent for path in sorted(Path("/usr/lib/jvm").glob("*/bin/java")))
    candidates.extend(
        path.parent.parent
        for path in sorted(Path("/Library/Java/JavaVirtualMachines").glob("*/Contents/Home/bin/java"))
    )
    seen = set()
    failures = []
    for candidate in candidates:
        home = candidate.resolve()
        if home in seen:
            continue
        seen.add(home)
        java = home / "bin" / "java"
        if not java.is_file() or not os.access(java, os.X_OK):
            failures.append(f"{home}: bin/java is missing or not executable")
            continue
        try:
            result = subprocess.run(
                [str(java), "--list-modules"],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            failures.append(f"{home}: {error}")
            continue
        if result.returncode:
            detail = (result.stderr or result.stdout).strip()[:500]
            failures.append(f"{home}: java exited {result.returncode}: {detail}")
            continue
        modules = {
            name: version
            for line in result.stdout.splitlines()
            for name, separator, version in [line.strip().partition("@")]
            if separator
        }
        version = modules.get("java.base", "unknown")
        if version.split(".", 1)[0] not in {"17", "21"}:
            failures.append(f"{home}: Java {version}; Spark 4.0 requires Java 17 or 21")
            continue
        if "jdk.incubator.vector" not in modules:
            failures.append(f"{home}: Java {version} is missing jdk.incubator.vector")
            continue
        os.environ["JAVA_HOME"] = str(home)
        print(f"[JAVA] version={version} | JAVA_HOME={home} | vector module OK", flush=True)
        return home
    detail = "\n".join(failures) or "No Java installation was found."
    raise RuntimeError(
        "No compatible full Java runtime found. Install OpenJDK 17/21 and set JAVA_HOME. "
        "Trimmed jdk4py runtimes can omit jdk.incubator.vector, required by Spark 4. "
        "On Kaggle, rerun the updated notebook's environment setup cell.\n" + detail
    )


def create_spark_session(scratch: Path, memory: str, master: str, partitions: int) -> SparkSession:
    configure_java_runtime()

    scratch.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()
    # Driver heap must be configured before PySpark launches its JVM.
    submit = shlex.split(os.environ.get("PYSPARK_SUBMIT_ARGS", "pyspark-shell"))
    if "--driver-memory" in submit:
        index = submit.index("--driver-memory")
        if index + 1 >= len(submit):
            raise ValueError("Invalid PYSPARK_SUBMIT_ARGS: missing driver memory value")
        submit[index + 1] = memory
    else:
        submit = ["--driver-memory", memory, *submit]
    os.environ["PYSPARK_SUBMIT_ARGS"] = shlex.join(submit)
    spark = (
        SparkSession.builder.appName("CustomerRetentionRawToSilver")
        .master(master)
        .config("spark.driver.memory", memory)
        .config("spark.local.dir", str(scratch))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest()


def artifact_matches(client, bucket: str, artifact: OutputArtifact) -> bool:
    head = head_object_or_none(client, bucket, artifact.key)
    if head is None or head["ContentLength"] != artifact.size_bytes:
        return False
    kwargs = {"Bucket": bucket, "Key": artifact.key}
    if head.get("ETag"):
        kwargs["IfMatch"] = head["ETag"]
    digest = hashlib.sha256()
    size = 0
    with closing(client.get_object(**kwargs)["Body"]) as body:
        for chunk in iter(lambda: body.read(CHUNK_SIZE), b""):
            digest.update(chunk)
            size += len(chunk)
    return size == artifact.size_bytes and digest.hexdigest() == artifact.sha256


def raw_artifact(client, bucket: str, year: int, month: int) -> tuple[str, OutputArtifact]:
    key = f"manifests/raw/year={year}/month={month:02d}/manifest.json"
    manifest = load_manifest(client, bucket, key)
    if manifest is None or manifest.stage != "raw" or manifest.status != "COMPLETED":
        raise ValueError(f"Raw batch is not completed: {key}")
    expected_key = f"raw/year={year}/month={month:02d}/events.csv.gz"
    matches = [
        x for x in manifest.output_files if isinstance(x, OutputArtifact) and x.key == expected_key
    ]
    if len(matches) != 1:
        raise ValueError(f"Raw manifest needs one structured archive entry: {key}")
    artifact = matches[0]
    if not manifest.input_files or manifest.input_files[0].get("sha256") != artifact.sha256:
        raise ValueError(f"Raw manifest has inconsistent checksums: {key}")
    return key, artifact


def download_raw(client, bucket: str, artifact: OutputArtifact, path: Path) -> None:
    if path.exists():
        if path.stat().st_size == artifact.size_bytes and file_sha256(path) == artifact.sha256:
            print(f"[CACHE] Reusing verified raw archive: {path}", flush=True)
            return
        path.unlink()
    head = head_object_or_none(client, bucket, artifact.key)
    if head is None or head["ContentLength"] != artifact.size_bytes:
        raise ValueError(f"Raw object missing or size differs from manifest: {artifact.key}")
    print(f"[DOWNLOAD_RAW] s3://{bucket}/{artifact.key} -> {path}", flush=True)
    client.download_file(bucket, artifact.key, str(path), Config=get_transfer_config())
    if path.stat().st_size != artifact.size_bytes or file_sha256(path) != artifact.sha256:
        path.unlink(missing_ok=True)
        raise ValueError(f"Raw SHA-256 verification failed: {artifact.key}")
    print("[RAW_VERIFIED] Size and SHA-256 match raw manifest", flush=True)


def check_header(path: Path) -> None:
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as stream:
        header = next(csv.reader(stream), [])
    if tuple(header) != INPUT_COLUMNS:
        raise ValueError(f"Unexpected CSV header: {header}; expected {list(INPUT_COLUMNS)}")


def read_raw(spark: SparkSession, path: Path) -> DataFrame:
    return (
        spark.read.schema(RAW_SCHEMA)
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("maxColumns", str(len(INPUT_COLUMNS)))
        .option("escape", '"')
        .option("multiLine", "false")
        .csv(str(path))
    )


def classify_events(
    raw: DataFrame,
    year: int,
    month: int,
    source: OutputArtifact,
    contract: dict,
    run_id: str,
) -> DataFrame:
    rules = contract["silver"]
    frame = raw.select(
        *[F.col(name).alias(f"raw_{name}") for name in INPUT_COLUMNS],
        "_corrupt_record",
    )

    def text(name):
        value = F.trim(F.col(f"raw_{name}"))
        return F.when(F.length(value) > 0, value).otherwise(F.lit(None).cast("string"))

    def identifier(name):
        value = text(name)
        return F.when(value.rlike(r"^[0-9]+$"), value.try_cast("long"))

    for name in ("user_id", "product_id", "category_id"):
        frame = frame.withColumn(name, identifier(name))
    frame = (
        frame.withColumn(
            "event_time", F.try_to_timestamp(text("event_time"), F.lit(rules["timestamp_format"]))
        )
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("event_type", F.lower(text("event_type")))
        .withColumn("category_code", text("category_code"))
        .withColumn("brand", F.lower(text("brand")))
        .withColumn("user_session", text("user_session"))
        .withColumn(
            "price",
            F.when(
                text("price").rlike(r"^[+-]?(?:\d+(?:\.\d{0,2})?|\.\d{1,2})$"),
                text("price").try_cast("decimal(20,2)"),
            ),
        )
    )
    start = f"{year}-{month:02d}-01 00:00:00"
    next_year, next_month = (year + 1, 1) if month == 12 else (year, month + 1)
    end = f"{next_year}-{next_month:02d}-01 00:00:00"
    errors = F.array_compact(
        F.array(
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_csv")),
            F.when(F.col("event_time").isNull(), F.lit("invalid_event_time")),
            F.when(
                F.col("event_time").isNotNull()
                & (
                    (F.col("event_time") < F.to_timestamp(F.lit(start)))
                    | (F.col("event_time") >= F.to_timestamp(F.lit(end)))
                ),
                F.lit("event_outside_source_month"),
            ),
            F.when(F.col("user_id").isNull() | (F.col("user_id") <= 0), F.lit("invalid_user_id")),
            F.when(
                F.col("product_id").isNull() | (F.col("product_id") <= 0),
                F.lit("invalid_product_id"),
            ),
            F.when(
                F.col("event_type").isNull()
                | ~F.col("event_type").isin(rules["allowed_event_types"]),
                F.lit("invalid_event_type"),
            ),
        )
    )
    warnings = F.array_compact(
        F.array(
            F.when(text("price").isNull(), F.lit("missing_price")),
            F.when(text("price").isNotNull() & F.col("price").isNull(), F.lit("invalid_price")),
            F.when(F.col("price") <= 0, F.lit("non_positive_price")),
            F.when(
                text("category_id").isNotNull()
                & (F.col("category_id").isNull() | (F.col("category_id") <= 0)),
                F.lit("invalid_category_id"),
            ),
        )
    )
    return (
        frame.withColumn("error_reasons", errors)
        .withColumn("warning_codes", warnings)
        .withColumn("is_valid_record", F.size("error_reasons") == 0)
        .withColumn("category_id", F.when(F.col("category_id") > 0, F.col("category_id")))
        .withColumn(
            "is_valid_purchase",
            F.coalesce(
                (F.col("event_type") == "purchase")
                & (F.col("price") > 0)
                & F.col("user_id").isNotNull(),
                F.lit(False),
            ),
        )
        .withColumn("_source_key", F.lit(source.key))
        .withColumn("_source_sha256", F.lit(source.sha256))
        .withColumn("_contract_version", F.lit(contract["contract_version"]))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_processed_at_utc", F.lit(datetime.now(UTC).isoformat()))
    )


def _json_value(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(f"Unsupported report value: {type(value).__name__}")


def process_archive(
    spark: SparkSession,
    archive: Path,
    work_dir: Path,
    year: int,
    month: int,
    source: OutputArtifact,
    contract: dict,
    run_id: str,
    max_records: int,
    preview_rows: int,
) -> tuple[dict, Path, Path, Path]:
    check_header(archive)
    classified_path = work_dir / "classified"
    silver_path = work_dir / "silver"
    quarantine_path = work_dir / "quarantine"
    print("[NORMALIZE] Parse schema, UTC timestamps and quality flags", flush=True)
    classified = classify_events(read_raw(spark, archive), year, month, source, contract, run_id)
    # Materialize once so quality checks and both outputs do not repeatedly decompress CSV.gz.
    classified.write.mode("errorifexists").option("compression", "snappy").parquet(
        str(classified_path)
    )
    frame = spark.read.parquet(str(classified_path))
    valid = frame.filter("is_valid_record").select(*SILVER_COLUMNS)
    invalid = frame.filter("NOT is_valid_record")
    counts = (
        frame.agg(
            F.count("*").alias("raw_row_count"),
            F.sum(F.col("is_valid_record").cast("long")).alias("silver_row_count"),
            F.sum((~F.col("is_valid_record")).cast("long")).alias("quarantine_row_count"),
        )
        .first()
        .asDict()
    )
    counts = {name: int(value or 0) for name, value in counts.items()}
    if counts["raw_row_count"] == 0:
        raise ValueError("Raw archive contains no data rows")
    if counts["raw_row_count"] != counts["silver_row_count"] + counts["quarantine_row_count"]:
        raise RuntimeError("Row reconciliation failed")
    report = {
        **counts,
        "duplicates_removed_count": 0,
        "timezone": "UTC",
        "deduplication_policy": "preserve_events",
        "order_by": ["event_time"],
        "partition_by": ["event_date"],
        "run_id": run_id,
        "source_key": source.key,
        "source_sha256": source.sha256,
        "contract_version": contract["contract_version"],
        "spark_version": spark.version,
        "error_counts": {
            row.reason: row["count"]
            for row in frame.select(F.explode("error_reasons").alias("reason"))
            .groupBy("reason")
            .count()
            .collect()
        },
        "warning_counts": {
            row.reason: row["count"]
            for row in frame.select(F.explode("warning_codes").alias("reason"))
            .groupBy("reason")
            .count()
            .collect()
        },
        "event_type_counts": {
            row.event_type: row["count"] for row in valid.groupBy("event_type").count().collect()
        },
        "event_date_counts": {
            row.event_date.isoformat(): row["count"]
            for row in valid.groupBy("event_date").count().collect()
        },
        "event_time_range": valid.agg(
            F.min("event_time").alias("min_utc"), F.max("event_time").alias("max_utc")
        )
        .first()
        .asDict(),
        "silver_null_counts": valid.agg(
            *[
                F.sum(F.col(name).isNull().cast("long")).alias(name)
                for name in ("category_id", "category_code", "brand", "price", "user_session")
            ]
        )
        .first()
        .asDict(),
    }
    print(f"[COUNTS] {counts}", flush=True)
    if preview_rows:
        print("[SILVER_SAMPLE] Typed events in UTC, ordered by event_time", flush=True)
        valid.printSchema()
        valid.orderBy("event_time").select(
            "event_time",
            "event_type",
            "user_id",
            "product_id",
            "price",
            "is_valid_purchase",
            "warning_codes",
        ).show(preview_rows, truncate=100)
        if counts["quarantine_row_count"]:
            print("[QUARANTINE_SAMPLE]", flush=True)
            invalid.select("raw_event_time", "raw_user_id", "raw_product_id", "error_reasons").show(
                preview_rows, truncate=100
            )
    print("[WRITE_SILVER] ORDER BY event_time; partition by UTC event_date", flush=True)
    # ORDER BY supplies time ranges; local ordering starts with the writer's partition key
    # so partitionBy does not introduce a date-only sort that can scramble event times.
    ordered = valid.orderBy(
        "event_time", "user_id", "product_id", "event_type"
    ).sortWithinPartitions("event_date", "event_time", "user_id", "product_id", "event_type")
    writer = (
        ordered.write.mode("errorifexists")
        .option("compression", "snappy")
        .option("maxRecordsPerFile", max_records)
    )
    if counts["silver_row_count"]:
        writer.partitionBy("event_date").parquet(str(silver_path))
    else:
        writer.parquet(str(silver_path))  # Preserve the schema for an empty accepted set.
    invalid.write.mode("errorifexists").option("compression", "snappy").option(
        "maxRecordsPerFile", max_records
    ).parquet(str(quarantine_path))
    if spark.read.parquet(str(silver_path)).count() != counts["silver_row_count"]:
        raise RuntimeError("Silver Parquet row count differs from classified data")
    if spark.read.parquet(str(quarantine_path)).count() != counts["quarantine_row_count"]:
        raise RuntimeError("Quarantine Parquet row count differs from classified data")
    report_path = work_dir / "quality.json"
    report_path.write_text(json.dumps(report, indent=2, default=_json_value), encoding="utf-8")
    return report, silver_path, quarantine_path, report_path


def upload_artifact(client, bucket: str, path: Path, key: str) -> OutputArtifact:
    checksum = file_sha256(path)
    artifact = OutputArtifact(
        key=key, size_bytes=path.stat().st_size, sha256=checksum, verification="sha256-readback"
    )
    print(f"[UPLOAD] {key}", flush=True)
    client.upload_file(
        str(path),
        bucket,
        key,
        Config=get_transfer_config(),
        ExtraArgs={
            "Metadata": {"sha256": checksum},
            "ContentType": "application/json"
            if path.suffix == ".json"
            else "application/octet-stream",
        },
    )
    if not artifact_matches(client, bucket, artifact):
        raise RuntimeError(f"Output SHA-256 verification failed: {key}")
    return artifact


def preview_month(spark, client, bucket, year, month, contract, scratch, rows):
    _, source = raw_artifact(client, bucket, year, month)
    head = head_object_or_none(client, bucket, source.key)
    if head is None or head["ContentLength"] != source.size_bytes:
        raise ValueError("Raw object does not match manifest size")
    kwargs = {"Bucket": bucket, "Key": source.key}
    if head.get("ETag"):
        kwargs["IfMatch"] = head["ETag"]
    with tempfile.TemporaryDirectory(prefix="silver-preview-", dir=scratch) as directory:
        sample = Path(directory) / "sample.csv.gz"
        with closing(client.get_object(**kwargs)["Body"]) as body:
            with gzip.GzipFile(fileobj=body) as compressed:
                with io.TextIOWrapper(compressed, encoding="utf-8-sig", newline="") as text:
                    reader = csv.reader(text)
                    header = next(reader, [])
                    if tuple(header) != INPUT_COLUMNS:
                        raise ValueError(f"Unexpected source header: {header}")
                    with gzip.open(sample, "wt", encoding="utf-8", newline="") as output:
                        writer = csv.writer(output)
                        writer.writerow(header)
                        for _, record in zip(range(rows), reader):
                            if len(record) != len(INPUT_COLUMNS):
                                raise ValueError(
                                    f"Source record has {len(record)} columns, expected {len(INPUT_COLUMNS)}"
                                )
                            writer.writerow(record)
        raw = read_raw(spark, sample)
        print(
            "[RAW_SAMPLE] First source records; preview does not verify the full archive",
            flush=True,
        )
        raw.show(rows, truncate=80)
        classified = classify_events(raw, year, month, source, contract, "preview")
        classified.select(*SILVER_COLUMNS, "is_valid_record", "error_reasons").printSchema()
        classified.orderBy("event_time").select(
            "event_time",
            "event_type",
            "user_id",
            "product_id",
            "price",
            "is_valid_purchase",
            "warning_codes",
            "error_reasons",
        ).show(rows, truncate=100)
    print("[PREVIEW_DONE] No output or manifest was written to R2", flush=True)


def process_month(
    spark,
    client,
    bucket,
    year,
    month,
    contract,
    scratch,
    git_commit,
    max_records,
    preview_rows,
    force=False,
    keep_local=False,
):
    raw_manifest_key, source = raw_artifact(client, bucket, year, month)
    signature = {
        "source_key": source.key,
        "source_sha256": source.sha256,
        "contract": {
            "contract_version": contract["contract_version"],
            "silver": contract["silver"],
        },
        "transform_sha256": file_sha256(Path(__file__)),
        "spark_version": spark.version,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "max_records_per_file": max_records,
    }
    fingerprint = hashlib.sha256(json.dumps(signature, sort_keys=True).encode()).hexdigest()
    partition = f"year={year}/month={month:02d}"
    manifest_key = f"manifests/silver/{partition}/manifest.json"
    previous = None if force else load_manifest(client, bucket, manifest_key)
    if (
        not force
        and previous is not None
        and previous.stage == "silver"
        and previous.status == "COMPLETED"
        and previous.metadata.get("transform_fingerprint") == fingerprint
    ):
        if previous.output_files and all(
            isinstance(x, OutputArtifact) and artifact_matches(client, bucket, x)
            for x in previous.output_files
        ):
            print(
                f"[SKIP] Silver {partition}: fingerprint and all output files verified", flush=True
            )
            return
    month_dir = scratch / f"{year}_{month:02d}_{fingerprint[:16]}"
    month_dir.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "_" + uuid4().hex[:12]
    work_dir = month_dir / run_id
    work_dir.mkdir()
    succeeded = False
    try:
        archive = month_dir / "events.csv.gz"
        download_raw(client, bucket, source, archive)
        report, silver_path, quarantine_path, report_path = process_archive(
            spark,
            archive,
            work_dir,
            year,
            month,
            source,
            contract,
            run_id,
            max_records,
            preview_rows,
        )
        silver_prefix = f"silver/events/{partition}/run_id={run_id}"
        quarantine_prefix = f"quarantine/events/{partition}/run_id={run_id}"
        outputs = []
        for directory, prefix in (
            (silver_path, silver_prefix),
            (quarantine_path, quarantine_prefix),
        ):
            for path in sorted(directory.rglob("*.parquet")):
                key = f"{prefix}/{path.relative_to(directory).as_posix()}"
                outputs.append(upload_artifact(client, bucket, path, key))
        report_key = f"silver/reports/{partition}/run_id={run_id}/quality.json"
        outputs.append(upload_artifact(client, bucket, report_path, report_key))
        manifest = BatchManifest(
            batch_id=f"silver_{year}_{month:02d}",
            stage="silver",
            contract_version=contract["contract_version"],
            git_commit=git_commit,
            created_at_utc=datetime.now(UTC).isoformat(),
            input_files=[{"path": source.key, "sha256": source.sha256}],
            output_prefix=silver_prefix + "/",
            output_files=outputs,
            row_count=report["silver_row_count"],
            metadata={
                "run_id": run_id,
                "transform_fingerprint": fingerprint,
                "raw_manifest_key": raw_manifest_key,
                "quality_report_key": report_key,
                "quarantine_prefix": quarantine_prefix + "/",
                "raw_row_count": report["raw_row_count"],
                "quarantine_row_count": report["quarantine_row_count"],
                "duplicates_removed_count": 0,
                "order_by": ["event_time"],
                "partition_by": ["event_date"],
                "spark_version": spark.version,
            },
        )
        # All files are versioned. Publish the monthly pointer only after all uploads verify.
        commit_manifest(
            client, bucket, f"manifests/silver/{partition}/runs/{run_id}.json", manifest
        )
        commit_manifest(client, bucket, manifest_key, manifest)
        succeeded = True
        print(f"[DONE] {partition}: {manifest_key}", flush=True)
    finally:
        if succeeded and not keep_local:
            shutil.rmtree(month_dir)
        else:
            print(f"[LOCAL_FILES] Retained at {month_dir}", flush=True)


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    parser = argparse.ArgumentParser(
        description="Convert committed R2 raw archives into sorted Silver Parquet"
    )
    parser.add_argument("--year", type=int)
    parser.add_argument("--month", type=int)
    parser.add_argument("--all", action="store_true")
    parser.add_argument(
        "--bucket", default=os.environ.get("R2_BUCKET_NAME", "customer-retention-lake")
    )
    parser.add_argument(
        "--contract", type=Path, default=PROJECT_ROOT / "src/configs/data_contract.yaml"
    )
    parser.add_argument(
        "--scratch-dir",
        type=Path,
        default=Path(tempfile.gettempdir()) / "customer-retention-silver",
    )
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument("--max-records-per-file", type=int, default=1_000_000)
    parser.add_argument("--preview-rows", type=int, default=5)
    parser.add_argument(
        "--preview-only",
        action="store_true",
        help="Read a small source sample and print typed rows; no R2 writes",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Create a new run even if a matching Silver batch exists",
    )
    parser.add_argument("--keep-local", action="store_true")
    parser.add_argument("--commit")
    args = parser.parse_args()
    if args.all and (args.year is not None or args.month is not None):
        parser.error("Use --all or --year/--month, not both")
    if not args.all and (args.year is None or args.month is None):
        parser.error("Specify --year and --month, or --all")
    targets = sorted(RAW_ARCHIVE_SOURCES) if args.all else [(args.year, args.month)]
    if any(target not in RAW_ARCHIVE_SOURCES for target in targets):
        parser.error("Requested month is not configured")
    if args.preview_only and (args.all or args.preview_rows < 1):
        parser.error("--preview-only requires one month and --preview-rows >= 1")
    if args.shuffle_partitions < 1 or args.max_records_per_file < 1 or args.preview_rows < 0:
        parser.error("Partition/file limits must be positive; preview rows must be non-negative")
    if not re.fullmatch(r"[1-9]\d*[mMgG]", args.driver_memory):
        parser.error("Driver memory must look like 4g or 1024m")
    if not re.fullmatch(r"local\[(?:[1-9]\d*|\*)\]", args.master):
        parser.error("This launcher supports a local Spark master such as local[4]")
    spark = None
    try:
        contract = load_contract(args.contract)
        args.scratch_dir.mkdir(parents=True, exist_ok=True)
        client = get_r2_client()
        spark = create_spark_session(
            args.scratch_dir / "spark", args.driver_memory, args.master, args.shuffle_partitions
        )
        commit = args.commit or _get_git_commit()
        for year, month in targets:
            if args.preview_only:
                preview_month(
                    spark,
                    client,
                    args.bucket,
                    year,
                    month,
                    contract,
                    args.scratch_dir,
                    args.preview_rows,
                )
            else:
                process_month(
                    spark,
                    client,
                    args.bucket,
                    year,
                    month,
                    contract,
                    args.scratch_dir,
                    commit,
                    args.max_records_per_file,
                    args.preview_rows,
                    args.force,
                    args.keep_local,
                )
    except (
        ClientError,
        BotoCoreError,
        S3UploadFailedError,
        OSError,
        ValueError,
        TypeError,
        RuntimeError,
        yaml.YAMLError,
    ) as error:
        print(f"[ERROR] {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print(
            "[STOPPED] Raw and local work files retained; no incomplete monthly manifest is published",
            file=sys.stderr,
        )
        return 130
    finally:
        if spark is not None:
            spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

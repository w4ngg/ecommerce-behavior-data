# Customer retention data pipeline

Run commands from the repository root with Python 3.11 or newer.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

If `.env` does not exist, create it from `.env.example`. Preserve an existing
`.env` and fill in credentials scoped to your R2 bucket. Credentials
are not needed for the offline tests. A missing or invalid contract is an error;
the default contract is `src/configs/data_contract.yaml`.

To ingest a single month, when you are ready to transfer data:

```bash
.venv/bin/python -m src.ingestion.ingest_from_url --year 2020 --month 1
```

Use `--all` to process all seven configured months sequentially. Run only one
ingestion process for a given month and bucket at a time. `--cache-dir PATH`
selects the download cache directory; otherwise a subdirectory of the operating
system's temporary directory is used. Ensure that it has space for one compressed
archive. Retained temporary files survive process restarts, but the operating
system or a restarted Kaggle session may remove temporary storage.

Downloads resume using a strong ETag and validated HTTP ranges. Sources without
a strong ETag restart from the beginning after interruption. Empty or corrupted
gzip archives are rejected. Validated downloads are retained if upload, remote
verification, or manifest commit fails, and removed only after successful commit.

Each R2 object is streamed back and checked against the local SHA-256 before a
structured manifest is committed. Skipping an existing batch also reads the R2
object to verify its checksum. This uses additional network traffic and time.
SHA-256 identifies the downloaded archive; it is not an independently published
source checksum. Matching raw objects are reused after a failed manifest commit.
Different existing contents require the explicit `--force` option.

Old manifests using string output paths remain readable and are upgraded after
archive validation. Row counts are unknown (`null`) at ingestion and belong in
the silver-stage manifest. Git provenance has a `-dirty` suffix for uncommitted
changes; commit the source before a run when exact reproducibility is needed.

## Kaggle notebook

Import [notebooks/01_ingest_r2_kaggle.ipynb](notebooks/01_ingest_r2_kaggle.ipynb)
into a Kaggle Notebook. Select CPU and enable Internet in Settings.

1. Commit and push all local ingestion files before cloning the repository on Kaggle.
2. In Add-ons > Secrets, add and enable `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, and
   `R2_SECRET_ACCESS_KEY` for this notebook.
3. Review the first code cell: repository URL/ref, bucket, cache and target month.
   The default target is October 2019; set `RUN_ALL_MONTHS=True` for all months.
4. If the GitHub repository is private, set `PRIVATE_REPO=True` and enable a
   `GITHUB_TOKEN` secret with read access to that repository.
5. Run cells in order. The notebook installs runtime requirements, performs a
   read-only R2 preflight, streams ingestion logs, and reads the resulting manifests.

No `.env` is needed on Kaggle. Logs, run metadata and manifest summaries are saved
under `/kaggle/working/ingestion_logs/`; secrets are not written to these files.
Temporary download cache may be lost when the Kaggle runtime ends. The notebook
does not allocate GPU resources; select the CPU environment in Kaggle yourself.
For a reproducible batch, pin `GIT_REF` to a commit and use Save & Run All after
checking the configuration.

## Raw to Silver

The Silver entry point is `src/etl/raw_to_silver.py`. It reads completed raw
manifests and processes one monthly archive at a time using local PySpark. Install
the Silver Python dependencies:

```bash
.venv/bin/python -m pip install -r requirements-silver.txt
```

Install a full Java 17 or 21 runtime and set `JAVA_HOME`, or make its `java`
executable available on `PATH`. The script checks the version and required
`jdk.incubator.vector` module before starting Spark. It also discovers Linux
OpenJDK installations under `/usr/lib/jvm` and macOS JDK bundles. A trimmed
`jdk4py` runtime can omit this module and cause `JAVA_GATEWAY_EXITED`, so Silver
no longer forces that runtime. The Kaggle notebook installs OpenJDK 17 when
no compatible Java runtime is available.

For a small read-only diagnostic, inspect five source records and their typed
values. This reads only the beginning of the gzip stream, prints schema and data
quality flags, and does not publish anything to R2:

```bash
.venv/bin/python -m src.etl.raw_to_silver --year 2019 --month 10 --preview-only --preview-rows 5
```

To process one month, or all configured months:

```bash
.venv/bin/python -m src.etl.raw_to_silver --year 2019 --month 10
.venv/bin/python -m src.etl.raw_to_silver --all
```

Import `notebooks/02_raw_to_silver_kaggle.ipynb` on Kaggle for the same workflow.
It includes a small diagnostic cell before the full conversion cell. Commit and
push the Silver source, contract and requirements before running the notebook.
The environment setup cell prints the selected Java version and home. Preview
output, including JVM startup errors, is streamed to the notebook and saved
under `/kaggle/working/silver_logs/` before any full-month job is started.

The default Spark settings are `--master local[4]`, `--driver-memory 4g`,
`--shuffle-partitions 16` and `--max-records-per-file 1000000`. Driver memory is
configured before the JVM starts; it is not a total process RAM quota. Set
`--scratch-dir` to storage with room for the compressed archive, temporary
classified Parquet, outputs and Spark shuffle. Compressed archive size alone is
not sufficient for estimating required disk space.

### Data rules

- Read the nine known CSV columns as strings, then create typed values.
- Parse source timestamps in UTC and create `event_date`.
- Quarantine malformed records, invalid timestamps, non-positive/invalid user or
  product IDs, unsupported event types, and events outside the source month.
- Preserve optional missing brand/category/session values. Invalid category IDs
  or prices generate warning codes; their original strings remain available.
- Represent price as `decimal(20,2)`. Values not exactly representable by the
  configured parser are flagged rather than silently rounded.
- Keep zero/negative-price events, with `is_valid_purchase=False`. Only purchase
  events with positive price and a known user qualify as valid purchases.
- Preserve repeated business events. No global `dropDuplicates` is applied
  without a reliable event/order identity. Completed source batches are skipped
  by their input/transform fingerprint and verified outputs.

### Sorting and publication

Silver uses `orderBy("event_time", ...)` followed by a local sort beginning with
`event_date, event_time` before writing day-partitioned Snappy Parquet. No
repartition is performed after this sort. Each part file is written in time
order. Reading a directory of Parquet files still requires `orderBy("event_time")`
when downstream code needs a globally ordered DataFrame.

Each successful run writes versioned paths:

```text
silver/events/year=YYYY/month=MM/run_id=.../event_date=YYYY-MM-DD/*.parquet
quarantine/events/year=YYYY/month=MM/run_id=.../*.parquet
silver/reports/year=YYYY/month=MM/run_id=.../quality.json
manifests/silver/year=YYYY/month=MM/runs/<run_id>.json
manifests/silver/year=YYYY/month=MM/manifest.json
```

The quality report includes row reconciliation, error/warning counts, null
counts, event type/date counts and time bounds. Output Parquet row counts are
checked before upload; uploaded files are read back to compare SHA-256.
The current monthly manifest is published last, only after every file verifies.
Downstream jobs must use that manifest's `output_prefix` for Silver events, not
glob all historical `run_id` directories or all artifacts (which also include
quarantine/report files).

`--force` creates a new run and republishes the current manifest; old run files
are retained. On failure, local files and any incomplete remote run remain for
inspection. A rerun can reuse its verified raw archive but recomputes Spark
outputs in a new run. `--keep-local` also retains files after success. Raw data
is never overwritten by this stage.

## Silver EDA on Kaggle

Import [notebooks/03_eda_silver_kaggle.ipynb](notebooks/03_eda_silver_kaggle.ipynb).
Commit and push `requirements-eda.txt`, `src/eda/silver_inputs.py` and
`src/eda/extended_analysis.py` together
with the notebook before its repository checkout cell. Use the CPU runtime,
enable Internet and attach the same three R2 Secrets as the Silver notebook.
The environment cell installs the EDA libraries and selects a full Java 17/21
runtime using the existing Spark helper.

The default configuration selects `SILVER_MONTHS = ["2019-10"]`, JVM heap `8g`,
`local[4]` and 16 shuffle partitions. Change the month list to completed Silver
months you want to explore. Optional start/end dates use UTC half-open windows;
without explicit dates the notebook uses the selected month span. Train mode
requires an exclusive end no later than `2020-02-15`. Descriptive mode permits
later data for descriptive reporting; keep those findings out of feature/model
selection on the training split.

The input helper reads current monthly manifests, selects event Parquet only,
and downloads selected date partitions to a versioned local cache. It preserves
Hive date paths, checks downloaded bytes against manifest SHA-256, and reuses
verified cache files. It reads small quality reports separately. It does not
upload to R2, update manifests, delete old runs, or require Spark S3A jars.
Set `MAX_DOWNLOAD_GIB` and `MIN_FREE_AFTER_DOWNLOAD_GIB` for your scratch budget;
the reserve is an initial guard rather than a guaranteed upper bound on Spark
shuffle or temporary aggregate storage.

The notebook prints schema and five example events, reconciles full-month row
counts, and covers missing values, event mix, daily activity, weekday/hour
patterns, purchase prices/value, top products/categories/brands, customer
frequency/recency, observed purchase-time gaps, and daily anomaly candidates.
Large operations stay in Spark SQL; only bounded aggregates reach Pandas for
Seaborn/Matplotlib charts. User and cohort aggregates remain in scratch.
Anomaly flags are prompts for investigation, not automatic data-cleaning rules.

Historical-buyer cohort analysis runs only when the full `[T0-90d, T0+30d)`
window is covered by selected completed months. With October alone it is
explicitly skipped. For the two Train snapshots, select October 2019 through
February 2020 and set `ANALYSIS_END_EXCLUSIVE = "2020-02-15"`. Missing input
days remain unknown; covered days without events are zero. The notebook does
not manufacture negative repurchase labels from incomplete future windows.

Aggregate CSV tables, PNG charts and `run_info.json` are saved under
`/kaggle/working/eda_silver/<run_id>/`. Provenance records source manifests,
run IDs, selected artifact checksums, code commit and analysis window.
Restart the notebook kernel before changing JVM memory after Spark has started.

### Extended EDA questions

The expanded notebook includes price-zero and missing-session diagnostics,
session-to-user consistency, category-code mapping, numeric ID-band profiles,
observed event-type coverage, ordered conversion funnels, purchase context,
consideration depth, traffic versus purchase value, and price bands at cart.
ID ranges are diagnostic only; missing category codes remain unknown.

Funnel units are first-view or first-cart anchors per
`(user_id, user_session, product_id)`. The default follow-up horizon is 24 hours.
The notebook reports incomplete context, multi-user sessions and ambiguous
stage timestamp ties separately. Only anchors with continuous input coverage
from `anchor-H` through `anchor+H` enter funnel denominators. Product-stage
matches use strict chronological order. Raw event-count ratios and purchase
value per view remain distinct from conversion rates.

Consideration compares both converted and unconverted cart anchors and adds a
fixed 30-minute feature landmark for view-depth analysis. Retention extensions
keep Historical Buyers, measure intent in the preceding seven days, and check
14/30/90-day outcomes independently. First-observed purchase and tenure remain
limited by the selected input window; they do not establish first-ever purchase
or registration age. Insufficient history/future is recorded as SKIP.

`RUN_EXTENDED_ANALYSIS`, `RUN_PURCHASE_CONTEXT`, `RUN_CONSIDERATION` and
`RUN_LIFECYCLE_EXTENSIONS` control the added sections. The heavier optional
`RUN_PRICE_ASSOCIATION` defaults to `False`. It uses one first eligible cart
per user/product, a six-hour landmark, and subsequent purchase follow-up across
sessions. Features use only complete post-cart hourly view/cart price quotes
available before the landmark, compared with the cart anchor price. It reports
unadjusted associations and comparisons within product/day strata, not causal
price elasticity; actual user quote exposure and basket state are unknown.

Large session/journey tables stay in scratch Parquet. They need additional disk
and shuffle space beyond the downloaded Silver. Only bounded aggregate results
reach Pandas. `run_info.json` includes metric definitions, configuration,
per-section progress and lifecycle coverage statuses; CSV/PNG remain local.

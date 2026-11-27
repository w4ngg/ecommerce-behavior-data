# Customer retention: raw ingestion

Run commands from the repository root with Python 3.11 or newer.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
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

Offline verification:

```bash
.venv/bin/python -m pytest -q
.venv/bin/ruff check src tests
```

All HTTP and S3 requests in tests are mocked; tests never access your bucket.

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
checking the configuration. Notebook tests mock Git, package installation, Kaggle
Secrets, the ingestion subprocess and R2; they do not run real transfers.

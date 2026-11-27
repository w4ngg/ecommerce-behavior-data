import io
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import nbformat
import pytest
import requests
from botocore.client import BaseClient
from botocore.exceptions import ClientError

from src.common import r2_client
from src.common.manifest import BatchManifest, OutputArtifact
from src.ingestion.ingest_from_url import RAW_ARCHIVE_SOURCES

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK_PATH = ROOT / "notebooks/01_ingest_r2_kaggle.ipynb"
COMMIT = "a" * 40
SECRET_VALUES = {
    "R2_ACCOUNT_ID": "notebook-test-account",
    "R2_ACCESS_KEY_ID": "notebook-test-access-key",
    "R2_SECRET_ACCESS_KEY": "notebook-test-secret-key",
    "GITHUB_TOKEN": "notebook-test-github-token",
}


def notebook_cells():
    notebook = nbformat.read(NOTEBOOK_PATH, as_version=4)
    return {cell.id: cell.source for cell in notebook.cells if cell.cell_type == "code"}


@pytest.fixture(autouse=True)
def disable_network(monkeypatch):
    def blocked(*args, **kwargs):
        raise AssertionError("Notebook tests must not access the network")

    monkeypatch.setattr(requests.sessions.Session, "request", blocked)
    monkeypatch.setattr(BaseClient, "_make_api_call", blocked)


class NoSuchKey(ClientError):
    pass


class NotebookS3:
    exceptions = SimpleNamespace(NoSuchKey=NoSuchKey)

    def __init__(self):
        self.manifests = {}
        self.list_calls = 0

    def list_objects_v2(self, **kwargs):
        self.list_calls += 1
        assert kwargs["MaxKeys"] == 1
        return {"Contents": []}

    def get_object(self, Bucket, Key):
        if Key not in self.manifests:
            raise NoSuchKey({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.manifests[Key])}

    def complete(self, year, month):
        key = f"raw/year={year}/month={month:02d}/events.csv.gz"
        manifest = BatchManifest(
            batch_id=f"raw_{year}_{month:02d}",
            stage="raw",
            contract_version="1.0.0",
            git_commit=COMMIT,
            created_at_utc="2026-11-27T00:00:00+00:00",
            input_files=[{"path": RAW_ARCHIVE_SOURCES[(year, month)], "sha256": "b" * 64}],
            output_prefix=f"raw/year={year}/month={month:02d}/",
            output_files=[
                OutputArtifact(
                    key=key,
                    size_bytes=100,
                    sha256="b" * 64,
                    verification="sha256-readback",
                )
            ],
        )
        self.manifests[f"manifests/raw/year={year}/month={month:02d}/manifest.json"] = (
            manifest.model_dump_json().encode()
        )


def install_secret_client(monkeypatch, failure=False):
    class BackendError(RuntimeError):
        pass

    class CredentialError(RuntimeError):
        pass

    class SecretValidationError(ValueError):
        pass

    class UserSecretsClient:
        def get_secret(self, name):
            if failure:
                raise BackendError("Backend lookup failed")
            return SECRET_VALUES[name]

    module = ModuleType("kaggle_secrets")
    module.UserSecretsClient = UserSecretsClient
    module.ValidationError = SecretValidationError
    monkeypatch.setitem(sys.modules, "kaggle_secrets", module)
    web_module = ModuleType("kaggle_web_client")
    web_module.BackendError = BackendError
    web_module.CredentialError = CredentialError
    monkeypatch.setitem(sys.modules, "kaggle_web_client", web_module)


def run_cell(cells, name, namespace):
    # Execute the repository's own notebook cells with every external operation mocked.
    exec(compile(cells[name], f"{NOTEBOOK_PATH.name}:{name}", "exec"), namespace)  # noqa: S102


def test_notebook_schema_and_python_cells_are_valid():
    notebook = nbformat.read(NOTEBOOK_PATH, as_version=4)
    nbformat.validate(notebook)
    assert len(notebook.cells) == 14
    for cell in notebook.cells:
        if cell.cell_type == "code":
            compile(cell.source, f"notebook:{cell.id}", "exec")
            assert cell.execution_count is None
            assert cell.outputs == []


@pytest.mark.parametrize("all_months", [False, True])
@pytest.mark.parametrize("private_repo", [False, True])
def test_notebook_orchestration_offline(tmp_path, monkeypatch, capsys, all_months, private_repo):
    cells = notebook_cells()
    namespace = {"__name__": "__main__"}
    run_cell(cells, "settings", namespace)
    namespace.update(
        PROJECT_DIR=tmp_path / "repository",
        CACHE_DIR=tmp_path / "cache",
        LOG_DIR=tmp_path / "logs",
        RUN_ALL_MONTHS=all_months,
        PRIVATE_REPO=private_repo,
        MIN_FREE_DISK_GIB=0,
    )
    install_secret_client(monkeypatch)
    for key in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME"):
        monkeypatch.setenv(key, "test-placeholder")
    monkeypatch.setenv("R2_ENDPOINT_URL", "https://stale.invalid")
    client = NotebookS3()
    monkeypatch.setattr(r2_client, "get_r2_client", lambda: client)
    git_calls = []
    ingestion_commands = []

    def fake_run(command, cwd=None, env=None, **kwargs):
        if command[0] == "git":
            git_calls.append((command, env))
            if command[1] == "clone":
                destination = Path(command[-1])
                (destination / ".git").mkdir(parents=True)
                for relative in (
                    "requirements.txt",
                    "src/ingestion/ingest_from_url.py",
                    "src/common/r2_client.py",
                    "src/common/manifest.py",
                    "src/configs/data_contract.yaml",
                ):
                    target = destination / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(ROOT / relative, target)
            output = COMMIT if command[1:3] == ["rev-parse", "HEAD"] else ""
            return subprocess.CompletedProcess(command, 0, stdout=output, stderr="")
        if command[1:3] == ["-m", "pip"]:
            return subprocess.CompletedProcess(command, 0)
        if command[1:3] == ["-u", "-c"]:
            with patch.dict(os.environ, env, clear=True):
                # Test the notebook's own child-process snippets without spawning them.
                exec(compile(command[-1], "mock-notebook-child", "exec"), {"__name__": "__main__"})  # noqa: S102
            return subprocess.CompletedProcess(command, 0)
        raise AssertionError(f"Unexpected subprocess: {command[0]}")

    class FakeProcess:
        def __init__(self, command, **kwargs):
            ingestion_commands.append(command)
            assert "--force" not in command
            assert command[command.index("--commit") + 1] == COMMIT
            targets = (
                sorted(RAW_ARCHIVE_SOURCES)
                if "--all" in command
                else [
                    (
                        int(command[command.index("--year") + 1]),
                        int(command[command.index("--month") + 1]),
                    )
                ]
            )
            for year, month in targets:
                client.complete(year, month)
            self.stdout = io.StringIO("[DOWNLOAD] mock archive\n[DONE] mock manifest\n")

        def wait(self, timeout=None):
            return 0

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(subprocess, "Popen", FakeProcess)
    for name in ("repository", "dependencies", "secrets", "preflight", "run-ingestion", "summary"):
        run_cell(cells, name, namespace)

    assert len(ingestion_commands) == 1
    assert ("--all" in ingestion_commands[0]) == all_months
    assert client.list_calls == 1
    assert "R2_ENDPOINT_URL" not in os.environ
    assert namespace["RESOLVED_COMMIT"] == COMMIT
    metadata = json.loads(namespace["RUN_METADATA_PATH"].read_text())
    assert metadata["status"] == "COMPLETED"
    assert metadata["exit_code"] == 0
    rows = json.loads(namespace["SUMMARY_PATH"].read_text())
    assert len(rows) == (7 if all_months else 1)
    assert rows[0]["month"] == "2019-10"
    captured = capsys.readouterr()
    artifacts = captured.out + captured.err
    for path in namespace["LOG_DIR"].iterdir():
        artifacts += path.read_text()
    assert all(value not in artifacts for value in SECRET_VALUES.values())
    for command, git_env in git_calls:
        assert SECRET_VALUES["GITHUB_TOKEN"] not in " ".join(command)
        assert ("GIT_CONFIG_VALUE_0" in git_env) == private_repo


def test_notebook_secret_failure_is_reported_without_credentials(monkeypatch):
    cells = notebook_cells()
    namespace = {"__name__": "__main__"}
    run_cell(cells, "settings", namespace)
    namespace["os"] = os
    install_secret_client(monkeypatch, failure=True)
    with pytest.raises(RuntimeError, match="R2_ACCOUNT_ID"):
        run_cell(cells, "secrets", namespace)


def test_notebook_rejects_low_disk_before_r2_probe(tmp_path, monkeypatch):
    cells = notebook_cells()
    namespace = {"__name__": "__main__"}
    run_cell(cells, "settings", namespace)
    namespace.update(CACHE_DIR=tmp_path / "cache", LOG_DIR=tmp_path / "logs")
    monkeypatch.setattr(shutil, "disk_usage", lambda path: SimpleNamespace(free=0))
    with pytest.raises(RuntimeError, match="MIN_FREE_DISK_GIB"):
        run_cell(cells, "preflight", namespace)

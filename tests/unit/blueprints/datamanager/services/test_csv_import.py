import os
import time
import zipfile
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

import pytest
from flask import session
from werkzeug.exceptions import RequestEntityTooLarge

from application.blueprints.datamanager.controllers import flagged_resources
from application.blueprints.datamanager.services import csv_import as imports

pytestmark = pytest.mark.usefixtures("csv_cache")

HEADER = "dataset,resource,organisation,reference,status,entities_created,error_code,message\n"
ROW = "tree,res,org,ref,assigned,1,,\n"


def csv_form(contents, upload):
    if upload:
        return {"csv_file": (BytesIO(contents.encode()), "data.csv")}
    return {"csv_data": contents}


@pytest.mark.parametrize("url", ["/datamanager/import", "/assign-entities/import"])
@pytest.mark.parametrize("upload", [False, True])
def test_import_size_applies_before_form_parsing(client, monkeypatch, url, upload):
    monkeypatch.setattr(imports, "MAX_FILE_BYTES", 32)
    assert client.post(url, data=csv_form("x" * 70000, upload)).status_code == 413


def test_upload_reads_only_one_byte_past_limit():
    limit = 20 * 1024 * 1024
    data = BytesIO(b"x" * (limit + 2))
    with pytest.raises(RequestEntityTooLarge):
        imports.read_upload(data)
    assert data.tell() == limit + 1
    data.seek(0)
    data.truncate(limit)
    assert len(imports.read_upload(data)) == limit


@pytest.mark.parametrize("upload", [False, True])
def test_assign_rows_are_bounded_before_storage(client, monkeypatch, upload):
    monkeypatch.setattr(imports, "MAX_ROWS", 1)
    url = "/assign-entities/import"
    response = client.post(url, data=csv_form(HEADER + ROW * 2, upload))
    assert b"Too many data rows. Maximum allowed is 1." in response.data
    assert not list(imports.CACHE_DIR.glob("*.json"))
    assert client.post(url, data=csv_form(HEADER + ROW, upload)).status_code == 302


def test_single_row_import_stops_at_second_record(client):
    rows = iter([{"first": "row"}, {"second": "row"}, {"third": "row"}])
    with patch(
        "application.blueprints.datamanager.controllers.form.csv.DictReader",
        return_value=rows,
    ):
        response = client.post(
            "/datamanager/import", data={"mode": "parse", "csv_data": "sample"}
        )
    assert b"only one row" in response.data
    assert next(rows) == {"third": "row"}


def test_invalid_csv_encoding_preserves_decode_error():
    with pytest.raises(ValueError, match="UTF-8 encoded CSV") as error:
        flagged_resources._read_csv_upload(BytesIO(b"\xff"))
    assert isinstance(error.value.__cause__, UnicodeDecodeError)


def test_cache_failure_is_reported_for_manual_and_artifact_imports(client):
    imports.CACHE_DIR.touch()  # A file prevents the cache directory being created.
    manual = client.post("/assign-entities/import", data=csv_form(HEADER + ROW, True))
    archive = BytesIO()
    with zipfile.ZipFile(archive, "w") as zipped:
        zipped.writestr("batch_assign_summary.csv", HEADER + ROW)
    with patch.object(
        flagged_resources,
        "download_batch_assign_artifact",
        return_value=archive.getvalue(),
    ), patch.object(
        flagged_resources, "get_latest_batch_assign_artifacts", return_value=[]
    ):
        artifact = client.post("/assign-entities/artifacts/123/assign")
    for response in (manual, artifact):
        assert response.status_code == 200
        assert b"Could not store this import. Try again later." in response.data


def test_cache_scan_skips_files_removed_before_stat(app):
    with app.test_request_context():
        imports.store_rows([{"data": "kept"}])
        existing = next(imports.CACHE_DIR.glob("*.json"))
        missing = imports.CACHE_DIR / "removed.json"
        with patch.object(Path, "glob", return_value=[missing, existing]):
            assert imports.load_rows() == [{"data": "kept"}]


def test_expired_imports_are_removed_across_sessions(app):
    with app.test_request_context():
        imports.store_rows([{"data": "old"}])
        key = session["flagged_resource_cache_key"]
    expired = time.time() - imports.CACHE_SECONDS - 1
    path = imports.CACHE_DIR / f"{key}.json"
    os.utime(path, (expired, expired))
    with app.test_request_context():
        imports.store_rows([{"data": "new"}])
        assert not path.exists()
        assert imports.load_rows() == [{"data": "new"}]
        session["flagged_resource_cache_key"] = key
        assert imports.load_rows() == []


@pytest.mark.parametrize("limit", ["CACHE_BYTES", "CACHE_FILES"])
def test_cache_quota_is_shared_between_sessions(app, monkeypatch, limit):
    with app.test_request_context():
        imports.store_rows([{"data": "first"}])
        path = next(imports.CACHE_DIR.glob("*.json"))
    monkeypatch.setattr(
        imports, limit, 1 if limit == "CACHE_FILES" else path.stat().st_size
    )
    with app.test_request_context(), pytest.raises(ValueError, match="storage is full"):
        imports.store_rows([{"data": "second"}])
    assert list(imports.CACHE_DIR.glob("*.json")) == [path]

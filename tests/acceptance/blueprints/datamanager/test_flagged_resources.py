import json
import re
import zipfile
from datetime import datetime
from io import BytesIO
from unittest.mock import patch

from tests.reviews import reviewed_comparison

import pytest
import responses as rsps

from application.blueprints.base.views import ADD_DATA_LOCK, ASSIGN_ENTITIES_LOCK
from application.db.models import AssignEntityResource, RequestMeta, ServiceLock
from application.extensions import db
from application.utils import utcnow
from config.config import get_request_api_endpoint
from application.blueprints.datamanager.services.github import GitHubArtifactError

pytestmark = pytest.mark.usefixtures("csv_cache")

ASYNC_BASE = f"{get_request_api_endpoint()}/requests"


def _selected_entity_checkbox(response_data, reference):
    response_text = response_data.decode()
    match = re.search(
        rf'<input\b[^>]*name="selected_entity_references"[^>]*value="{re.escape(reference)}"[^>]*>',
        response_text,
    )
    assert match, f"Could not find selected_entity_references checkbox for {reference}"
    return match.group(0)


CSV_INPUT = (
    "dataset,resource,organisation,reference,status,entities_created,error_code,message\n"
    # resource-a is warn-only (missing_organisation no longer blocks promotion) - it must
    # not appear in the flagged list below, since there's nothing left for a reviewer to do.
    "tree,resource-a,local-authority:ABC,ref-1,warn,12%,MISSING_ORGANISATION,Missing organisation\n"
    "tree,resource-a,local-authority:ABC,ref-2,assigned,1,,\n"
    # resource-b mixes every other blocking code with a failed and a skipped row, neither of
    # which should surface as a tag (failed pages an engineer elsewhere; skipped is a no-op).
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-3,failed,0,CURRENT_RESOURCE_EMPTY,Resource empty\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-4,skipped,0,"
    "CURRENT_RESOURCE_NO_NEW_ENTITIES,No new entities\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-5,blocked,0,"
    "DUPLICATE_ENTITY_ALL_FIELDS,Duplicate entities\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-6,blocked,0,"
    "DUPLICATE_REFERENCE_ORGANISATION_IN_NEW_RESOURCE,Duplicate new resource\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-7,blocked,0,"
    "DUPLICATE_REFERENCE_ORGANISATION,Duplicate existing\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-8,blocked,0,"
    "MISSING_REFERENCE,Missing reference\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-9,blocked,0,"
    "INVALID_URI_ISSUE,Invalid URI\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-10,blocked,0,"
    "PREVIOUS_RESOURCE_NOT_FOUND,Previous resource not found\n"
    "article-4-direction-area,resource-b,local-authority:XYZ,ref-11,blocked,0,"
    "PREVIOUS_RESOURCE_EMPTY,Previous resource is empty\n"
    "tree,resource-c,local-authority:ABC,ref-4,assigned,0,,Success\n"
    # resource-d's only blocking row is low_entity_retention (sort order 0, ahead of every
    # code on resource-b) - its warn row (fuzzy match) must not add a tag either.
    "tree,resource-d,local-authority:ABC,ref-5,warn,12%,POSSIBLE_REFERENCE_CHURN_FUZZY_MATCH,Possible match\n"
    "tree,resource-d,local-authority:ABC,ref-6,blocked,0,LOW_ENTITY_RETENTION,Low entity retention\n"
)


def test_flagged_resources_start_page_loads(client):
    response = client.get("/assign-entities")

    assert response.status_code == 200
    assert b"Assign entities" in response.data
    assert b"Upload the CSV output to see grouped resources" in response.data
    assert (
        b"Use CSV upload when you have a simple batch assign output file"
        in response.data
    )
    assert b"Upload CSV file" in response.data
    assert b"Import from CSV" not in response.data
    assert b"autocomplete-container" not in response.data
    assert b"accessible-autocomplete.min.js" not in response.data


def test_flagged_resources_start_lists_latest_github_artifacts(client):
    artifacts = [
        {
            "id": 123,
            "name": "batch-assign-odp-output",
            "created_at": "2026-08-10T09:30:00Z",
            "size_in_bytes": 12 * 1024 * 1024,
            "workflow_run": {"id": 456},
        }
    ]
    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.get_latest_batch_assign_artifacts",
        return_value=artifacts,
    ):
        response = client.get("/assign-entities")

    assert response.status_code == 200
    assert b"Latest batch assign outputs" in response.data
    assert b"batch-assign-odp-output" in response.data
    assert b"10 August 2026 at 09:30 UTC" in response.data
    assert b"Size" in response.data
    assert b"12.0 MB" in response.data
    assert b"https://github.com/digital-land/config/actions/runs/456" in response.data
    assert b'target="_blank"' in response.data
    assert b"/assign-entities/artifacts/123/assign" in response.data
    assert b'class="govuk-link app-link-button"' in response.data
    assert b'data-artifact-too-large="false"' in response.data
    assert b"govuk-button--secondary" not in response.data


def test_flagged_resources_start_lists_single_source_csv_files_as_rows(client):
    archive = BytesIO()
    with zipfile.ZipFile(archive, "w") as artifact_zip:
        artifact_zip.writestr("single_source_output_batch_1.csv", "a\n")
        artifact_zip.writestr("single_source_output_batch_2.csv", "b" * 1024)
        artifact_zip.writestr("readme.txt", "not a CSV")
    artifacts = [
        {
            "id": 123,
            "name": "batch-assign-single-source-output",
            "created_at": "2026-08-10T09:30:00Z",
            "size_in_bytes": len(archive.getvalue()),
            "workflow_run": {"id": 456},
        }
    ]
    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.get_latest_batch_assign_artifacts",
        return_value=artifacts,
    ), patch(
        "application.blueprints.datamanager.controllers.flagged_resources.download_batch_assign_artifact",
        return_value=archive.getvalue(),
    ):
        response = client.get("/assign-entities")

    assert response.status_code == 200
    assert response.data.count(b"single_source_output_batch_1.csv") == 2
    assert response.data.count(b"single_source_output_batch_2.csv") == 2
    assert (
        b'name="csv_member" value="single_source_output_batch_1.csv"' in response.data
    )
    assert (
        b'name="csv_member" value="single_source_output_batch_2.csv"' in response.data
    )
    assert b"2 bytes" in response.data
    assert b"1.0 KB" in response.data
    assert (
        response.data.count(b"https://github.com/digital-land/config/actions/runs/456")
        == 2
    )


def test_oversized_github_artifact_is_marked_for_client_side_error(client):
    artifacts = [
        {
            "id": 123,
            "name": "batch-assign-odp-output",
            "created_at": "2026-08-10T09:30:00Z",
            "size_in_bytes": 20 * 1024 * 1024,
            "workflow_run": {"id": 456},
        }
    ]
    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.get_latest_batch_assign_artifacts",
        return_value=artifacts,
    ):
        response = client.get("/assign-entities")

    assert response.status_code == 200
    assert b'data-artifact-too-large="true"' in response.data
    assert b'id="artifact-size-error"' in response.data
    assert (
        b"Download the ZIP, extract the CSV and split it if needed before uploading."
        in response.data
    )
    assert b"Split the CSV if it exceeds 20 MB or 50,000 data rows." in response.data


def test_assign_entities_from_github_artifact_processes_compatible_csv(client):
    archive = BytesIO()
    with zipfile.ZipFile(archive, "w") as artifact_zip:
        artifact_zip.writestr("unrelated.csv", "name,value\nexample,1\n")
        artifact_zip.writestr("batch_assign_summary-output.csv", CSV_INPUT)

    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.download_batch_assign_artifact",
        return_value=archive.getvalue(),
    ):
        response = client.post("/assign-entities/artifacts/123/assign")

    assert response.status_code == 302
    assert response.headers["Location"].endswith("/assign-entities/resources")

    summary = client.get(response.headers["Location"])
    assert summary.status_code == 200
    # resource-a is warn-only (missing_organisation no longer blocks), so it never appears.
    assert b"resource-a" not in summary.data
    assert b"resource-b" in summary.data


def test_assign_entities_from_single_source_artifact_processes_selected_csv(client):
    archive = BytesIO()
    with zipfile.ZipFile(archive, "w") as artifact_zip:
        artifact_zip.writestr("output_batch_1.csv", CSV_INPUT)
        artifact_zip.writestr(
            "output_batch_2.csv",
            CSV_INPUT.replace("resource-d", "resource-selected"),
        )

    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.download_batch_assign_artifact",
        return_value=archive.getvalue(),
    ):
        response = client.post(
            "/assign-entities/artifacts/123/assign",
            data={"csv_member": "output_batch_2.csv"},
        )

    assert response.status_code == 302
    summary = client.get(response.headers["Location"])
    assert summary.status_code == 200
    assert b"resource-selected" in summary.data
    assert b"resource-d" not in summary.data


def test_assign_entities_from_github_artifact_requires_batch_assign_summary_csv(client):
    archive = BytesIO()
    with zipfile.ZipFile(archive, "w") as artifact_zip:
        artifact_zip.writestr("other-output.csv", CSV_INPUT)

    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.download_batch_assign_artifact",
        return_value=archive.getvalue(),
    ):
        response = client.post("/assign-entities/artifacts/123/assign")

    assert response.status_code == 200
    assert b"does not contain a batch_assign_summary CSV file" in response.data


def test_assign_entities_from_github_artifact_shows_download_error(client):
    artifacts = [
        {
            "id": 123,
            "name": "batch-assign-odp-output",
            "created_at": "2026-08-10T09:30:00Z",
            "workflow_run": {"id": 456},
        }
    ]
    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.download_batch_assign_artifact",
        side_effect=GitHubArtifactError("That GitHub artifact has expired."),
    ), patch(
        "application.blueprints.datamanager.controllers.flagged_resources.get_latest_batch_assign_artifacts",
        return_value=artifacts,
    ):
        response = client.post("/assign-entities/artifacts/123/assign")

    assert response.status_code == 200
    assert b"That GitHub artifact has expired." in response.data


def test_flagged_resources_import_page_loads(client):
    response = client.get("/assign-entities/import")

    assert response.status_code == 200
    assert b"Import simple assign CSV" in response.data
    assert b"CSV format example" in response.data
    assert b"CSV data" in response.data
    assert (
        b"upload a CSV file up to 20 MB with at most 50,000 data rows." in response.data
    )


def test_assign_entities_tile_links_to_start_page(client):
    db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
    db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
    db.session.commit()

    response = client.get("/")

    assert response.status_code == 200
    assert b"Assign entities" in response.data
    assert b"/assign-entities" in response.data
    assert response.data.count(b"Lock this process") == 2


def test_add_data_lock_does_not_block_assign_entities(client):
    db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
    db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
    db.session.add(
        ServiceLock(
            name=ADD_DATA_LOCK,
            locked_by="someone",
            locked_at=utcnow(),
        )
    )
    db.session.commit()

    try:
        response = client.get("/assign-entities")
    finally:
        db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
        db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
        db.session.commit()

    assert response.status_code == 200


def test_assign_entities_uses_assign_entities_process_lock(client):
    db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
    db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
    db.session.add(
        ServiceLock(
            name=ASSIGN_ENTITIES_LOCK,
            locked_by="someone",
            locked_at=utcnow(),
        )
    )
    db.session.commit()

    try:
        response = client.get("/assign-entities")
    finally:
        db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
        db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
        db.session.commit()

    assert response.status_code == 302
    assert "assign_entities_blocked_by=someone" in response.headers["Location"]


def _register_preview_request(request_id, params):
    """Register an async request the entities-preview page can render."""
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/{request_id}",
        json={
            "status": "COMPLETE",
            "params": params,
            "response": {
                "data": {
                    "pipeline-summary": {},
                    "endpoint-summary": {},
                    "source-summary": {},
                }
            },
        },
        status=200,
    )


def _seed_source_flow(request_id, source_flow):
    """Record which flow created a request, as submission does."""
    db.session.merge(RequestMeta(request_id=request_id, source_flow=source_flow))
    db.session.commit()


def _clear_locks_and_meta(*request_ids):
    db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
    db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
    for request_id in request_ids:
        db.session.query(RequestMeta).filter_by(request_id=request_id).delete()
    db.session.commit()


@rsps.activate
def test_add_data_lock_does_not_block_assign_entities_preview(client):
    # The entities preview lives under /datamanager but is shared with the
    # assign-entities flow. Locking Add Data must not block it for that flow.
    _register_preview_request(
        "assign-preview-1",
        {
            "dataset": "tree",
            "organisation": "local-authority:ABC",
            "resource": "resource-a",
        },
    )
    _clear_locks_and_meta("assign-preview-1")
    _seed_source_flow("assign-preview-1", "assign_entities")
    db.session.add(
        ServiceLock(name=ADD_DATA_LOCK, locked_by="someone", locked_at=utcnow())
    )
    db.session.commit()

    try:
        response = client.get("/datamanager/add-data/assign-preview-1/entities")
    finally:
        _clear_locks_and_meta("assign-preview-1")

    assert response.status_code == 200
    assert b"/assign-entities/check-results/assign-preview-1" in response.data
    assert b'id="confirm-form"' not in response.data


@rsps.activate
def test_assign_entities_lock_blocks_assign_entities_preview(client):
    _clear_locks_and_meta("assign-preview-2")
    _seed_source_flow("assign-preview-2", "assign_entities")
    db.session.add(
        ServiceLock(name=ASSIGN_ENTITIES_LOCK, locked_by="someone", locked_at=utcnow())
    )
    db.session.commit()

    try:
        response = client.get("/datamanager/add-data/assign-preview-2/entities")
    finally:
        _clear_locks_and_meta("assign-preview-2")

    assert response.status_code == 302
    assert "assign_entities_blocked_by=someone" in response.headers["Location"]


@rsps.activate
def test_add_data_lock_still_blocks_add_data_preview(client):
    # An add-data request must remain gated by Add Data.
    _clear_locks_and_meta("add-preview-1")
    _seed_source_flow("add-preview-1", "add_data")
    db.session.add(
        ServiceLock(name=ADD_DATA_LOCK, locked_by="someone", locked_at=utcnow())
    )
    db.session.commit()

    try:
        response = client.get("/datamanager/add-data/add-preview-1/entities")
    finally:
        _clear_locks_and_meta("add-preview-1")

    assert response.status_code == 302
    assert "add_data_blocked_by=someone" in response.headers["Location"]


def test_assign_entities_card_can_unlock_assign_entities_process(client):
    db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
    db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
    db.session.add(
        ServiceLock(
            name=ASSIGN_ENTITIES_LOCK,
            locked_by="someone",
            locked_at=utcnow(),
        )
    )
    db.session.commit()

    try:
        response = client.get("/")
    finally:
        db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
        db.session.query(ServiceLock).filter_by(name=ASSIGN_ENTITIES_LOCK).delete()
        db.session.commit()

    assert response.status_code == 200
    assert response.data.count(b"Unlock this process") == 1
    assert response.data.count(b"Lock this process") == 1
    assert b"Locked by <strong>someone</strong>" in response.data
    assert b"/process-lock/assign-entities/toggle" in response.data


def test_unknown_process_lock_redirects_home(client):
    response = client.post("/process-lock/unknown/toggle")

    assert response.status_code == 302
    assert response.headers["Location"] == "/index"


def test_process_lock_toggle_allows_authenticated_non_admin(
    client, app, logged_in_user
):
    previous_authentication_on = app.config["AUTHENTICATION_ON"]
    app.config["AUTHENTICATION_ON"] = True
    db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
    db.session.commit()

    try:
        response = client.post("/process-lock/add-data/toggle")
        assert response.status_code == 302
        assert response.headers["Location"] == "/index"
        assert db.session.get(ServiceLock, ADD_DATA_LOCK).locked_by == "test-user"
    finally:
        app.config["AUTHENTICATION_ON"] = previous_authentication_on
        db.session.query(ServiceLock).filter_by(name=ADD_DATA_LOCK).delete()
        db.session.commit()


def test_csv_upload_groups_resource_dataset_combinations(client):
    redirect_response = client.post(
        "/assign-entities/import",
        data={"mode": "parse", "csv_data": CSV_INPUT},
    )

    assert redirect_response.status_code == 302
    assert "/assign-entities/resources" in redirect_response.headers["Location"]
    with client.session_transaction() as sess:
        assert sess.get("flagged_resource_cache_key")

    response = client.post(
        "/assign-entities/import",
        data={"mode": "parse", "csv_data": CSV_INPUT},
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Assign Entities - Flagged Resources" in response.data
    assert b"CSV import results" not in response.data
    # resource-a is warn-only and resource-c is assigned-only - neither blocked promotion,
    # so neither needs a reviewer and neither is shown.
    assert b"resource-a" not in response.data
    assert b"resource-c" not in response.data
    assert b"resource-b" in response.data
    assert b">resource-d</button>" in response.data
    # resource-d's only blocking code is low_entity_retention (sort order 0), ahead of every
    # code on resource-b (whose lowest is duplicate_entity_all_fields, order 1).
    assert response.data.index(b">resource-d</button>") < response.data.index(
        b"resource-b"
    )
    assert b"Tree" not in response.data
    assert b"Organisation ABC" not in response.data
    assert b"local-authority:ABC" in response.data
    assert b"Dataset" in response.data
    assert b"Organisation" in response.data
    assert b"Resource" in response.data
    assert b"Errors" in response.data
    assert b"No." in response.data
    assert b"govuk-tag--red" in response.data
    assert b"govuk-tag--yellow" not in response.data
    assert b"govuk-tag--grey" in response.data
    assert b'name="errors" value="LOW_ENTITY_RETENTION"' in response.data
    assert b">LER</strong>" in response.data
    assert b">DEAF</strong>" in response.data
    assert b">DRON</strong>" in response.data
    assert b">DRO</strong>" in response.data
    assert b">MR</strong>" in response.data
    assert b">IUI</strong>" in response.data
    assert b">PRE</strong>" in response.data
    assert b">PRNF</strong>" in response.data
    # failed (current_resource_empty), skipped (current_resource_no_new_entities) and warn
    # (missing_organisation, possible_reference_churn_fuzzy_match) rows never block
    # promotion, so none of them should surface as a tag here.
    assert b">CRE</strong>" not in response.data
    assert b">NNE</strong>" not in response.data
    assert b">MO</strong>" not in response.data
    assert b">PRCFM</strong>" not in response.data
    assert (
        b"Too few of the previous resource&#39;s entities are still present"
        in response.data
    )
    assert (
        b"Resource contains duplicates with existing entities (all fields)"
        in response.data
    )
    assert (
        b"Resource contains duplicate entities (organisation and reference)"
        in response.data
    )
    assert (
        b"Resource contains duplicates with existing entities "
        b"(Reference and organisation only)" in response.data
    )
    assert b"Resource contain entities with missing reference values" in response.data
    assert b"Resource has known issues with invalid URIs" in response.data
    assert b"Previous resource is empty" in response.data
    assert b"Previous resource not found" in response.data
    assert b"Error key" in response.data
    error_key_html = response.data[response.data.index(b"Error key") :]
    assert error_key_html.index(b">LER</strong>") < error_key_html.index(
        b">DEAF</strong>"
    )
    # Every flagged resource is now a hard block (red) - the old lenient entity-growth-only
    # and growth-mixed (yellow) stat boxes are retired along with large_number_of_new_entities,
    # leaving a single "Needs review" category (see _group_resources).
    assert b"background-color: #ffd8b0" in response.data
    assert b"background-color: #fff7bf" not in response.data
    assert b'aria-label="Error summary"' in response.data
    assert b"Entity growth" not in response.data
    assert b"Needs review" in response.data
    assert b"Other errors" not in response.data
    assert b"Multiple errors" not in response.data
    assert b"No code" not in response.data


def test_csv_import_rejects_error_rows_without_error_code(client):
    csv_input = (
        "dataset,resource,organisation,reference,status,entities_created,error_code,message\n"
        "tree,resource-a,local-authority:ABC,ref-1,blocked,0,,Low entity retention\n"
    )

    response = client.post(
        "/assign-entities/import",
        data={"mode": "parse", "csv_data": csv_input},
    )

    assert response.status_code == 200
    assert (
        b"Rows with status &#39;blocked&#39; must include an error_code"
        in response.data
    )


def test_csv_import_preserves_na_error_code(client):
    csv_input = (
        "dataset,resource,organisation,reference,status,entities_created,error_code,message\n"
        "tree,resource-a,local-authority:ABC,ref-1,blocked,0,NA,Missing thing\n"
    )

    response = client.post(
        "/assign-entities/import",
        data={"mode": "parse", "csv_data": csv_input},
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b">NA</strong>" in response.data
    assert b"No code" not in response.data


def test_pasted_csv_import_handles_request_entity_too_large(client, app):
    previous_limit = app.config.get("MAX_CONTENT_LENGTH")
    app.config["MAX_CONTENT_LENGTH"] = 10

    try:
        response = client.post(
            "/assign-entities/import",
            data={"mode": "parse", "csv_data": CSV_INPUT},
        )
    finally:
        app.config["MAX_CONTENT_LENGTH"] = previous_limit

    assert response.status_code == 413
    assert b"The pasted CSV is too large. Upload the CSV file instead." in response.data


def test_uploaded_csv_import_handles_request_entity_too_large(client, app):
    previous_limit = app.config.get("MAX_CONTENT_LENGTH")
    app.config["MAX_CONTENT_LENGTH"] = 10

    try:
        response = client.post(
            "/assign-entities/import",
            data={
                "mode": "upload",
                "csv_file": (BytesIO(CSV_INPUT.encode("utf-8")), "flagged.csv"),
            },
            content_type="multipart/form-data",
        )
    finally:
        app.config["MAX_CONTENT_LENGTH"] = previous_limit

    assert response.status_code == 413
    assert b"The uploaded CSV is too large. Upload a file smaller than 10MB." in (
        response.data
    )


def test_uploaded_csv_groups_resource_dataset_combinations(client):
    response = client.post(
        "/assign-entities/import",
        data={
            "mode": "parse",
            "csv_file": (BytesIO(CSV_INPUT.encode("utf-8")), "flagged.csv"),
        },
        content_type="multipart/form-data",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Select a resource" in response.data
    # resource-a is warn-only (missing_organisation no longer blocks), so it never appears.
    assert b"resource-a" not in response.data
    assert response.data.count(b">resource-d</button>") == 1
    assert b"resource-b" in response.data


@rsps.activate
def test_assign_entities_check_results_does_not_show_retire_endpoints(client):
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-id-1",
        json={
            "status": "COMPLETE",
            "params": {
                "dataset": "tree",
                "organisation": "local-authority:ABC",
                "resource": "resource-a",
            },
            "response": {
                "data": {
                    "source-summary": {
                        "existing_endpoint_for_organisation_dataset": ["endpoint-a"]
                    },
                    "pipeline-summary": {
                        "new-in-resource": 2,
                        "new-entities": [
                            {
                                "organisation": "local-authority:ABC",
                                "reference": "ref-1",
                            },
                            {
                                "organisation": "local-authority:ABC",
                                "reference": "ref-2",
                            },
                        ],
                    },
                }
            },
        },
        status=200,
    )
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-id-1/response-details",
        json=[
            {
                "entry_number": 1,
                "transformed_row": [
                    {"entity": "1", "field": "reference", "value": "ref-1"},
                    {"entity": "1", "field": "name", "value": "Name 1"},
                ],
                "issue_logs": [],
            },
            {
                "entry_number": 2,
                "transformed_row": [
                    {"entity": "2", "field": "reference", "value": "ref-2"},
                    {"entity": "2", "field": "name", "value": "Name 2"},
                ],
                "issue_logs": [],
            },
        ],
        status=200,
    )

    transform_controller = "application.blueprints.datamanager.controllers.transform"

    with patch(
        f"{transform_controller}.get_endpoint_info_for_hashes",
        return_value={
            "endpoint-a": {
                "endpoint_url": "https://example.com/data.csv",
                "entry_date": "2026-01-01",
                "end_date": "",
            }
        },
    ), patch(
        f"{transform_controller}.get_endpoint_log_summary_for_hashes",
        return_value={},
    ):
        with patch(f"{transform_controller}.get_org_entity", return_value=90):
            with patch(f"{transform_controller}.get_organisation_name"):
                with patch(
                    f"{transform_controller}.get_dataset_name", return_value="Tree"
                ):
                    with patch(
                        f"{transform_controller}.get_entity_count_for_organisation_and_dataset",
                        return_value=1,
                    ):
                        with patch(
                            f"{transform_controller}.get_entities_for_organisation_and_dataset",
                            return_value=[],
                        ):
                            response = client.get(
                                "/assign-entities/check-results/assign-id-1"
                                "?entity_search=Name+2"
                                "&errors=low_entity_retention,"
                                "previous_resource_empty"
                            )

    assert response.status_code == 200
    assert b"Assign Entities - Resource Details" in response.data
    assert b"Search entities" in response.data
    assert b'name="entity_search"' in response.data
    assert b'value="Name 2"' in response.data
    entities_panel = response.data[
        response.data.index(b'id="entities-table"') : response.data.index(
            b'id="transformed-table"'
        )
    ]
    assert b"Name 2" in entities_panel
    assert b"Name 1" not in entities_panel
    assert b"Resource hash" in response.data
    assert b"resource-a" in response.data
    assert b"Endpoints" in response.data
    assert b"https://example.com/data.csv" in response.data
    assert b"endpoint-a" in response.data
    assert b"Errors" in response.data
    # Jinja autoescapes the apostrophe in "resource's" to &#39; in rendered HTML.
    assert (
        b"Too few of the previous resource&#39;s entities are still present in the "
        b"current resource (below the retention threshold), Previous resource is empty"
        in response.data
    )
    assert b"Retire endpoints" not in response.data
    assert b"retire_endpoints" not in response.data
    assert b'action="/assign-entities/check-results/assign-id-1"' in response.data
    assert b'form="duplicate-redirect-form"' in response.data
    assert b"entity-select-all" in response.data
    assert b'name="selected_entity_references"' in response.data
    assert b'value="ref-2" form="duplicate-redirect-form" checked' in response.data
    assert b"1 of 1 entity selected for assignment" in response.data


@rsps.activate
def test_assign_entities_check_results_uses_excluded_references_param(client):
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-selected-id",
        json={
            "status": "COMPLETE",
            "params": {
                "dataset": "tree",
                "organisation": "local-authority:ABC",
                "resource": "resource-a",
                "excluded_references": ["ref-1"],
            },
            "response": {
                "data": {
                    "source-summary": {},
                    "pipeline-summary": {
                        "new-in-resource": 2,
                        "new-entities": [
                            {
                                "entity": "2",
                                "organisation": "local-authority:ABC",
                                "reference": "ref-2",
                            }
                        ],
                    },
                }
            },
        },
        status=200,
    )
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-selected-id/response-details",
        json=[
            {
                "entry_number": 1,
                "transformed_row": [
                    {"entity": "1", "field": "reference", "value": "ref-1"},
                    {"entity": "1", "field": "name", "value": "Name 1"},
                ],
                "issue_logs": [],
            },
            {
                "entry_number": 2,
                "transformed_row": [
                    {"entity": "2", "field": "reference", "value": "ref-2"},
                    {"entity": "2", "field": "name", "value": "Name 2"},
                ],
                "issue_logs": [],
            },
            {
                "entry_number": 3,
                "transformed_row": [
                    {"entity": "3", "field": "reference", "value": "existing-ref"},
                    {"entity": "3", "field": "name", "value": "Existing"},
                ],
                "issue_logs": [],
            },
        ],
        status=200,
    )

    transform_controller = "application.blueprints.datamanager.controllers.transform"
    with patch(f"{transform_controller}.get_org_entity", return_value=90):
        with patch(f"{transform_controller}.get_organisation_name"):
            with patch(f"{transform_controller}.get_dataset_name", return_value="Tree"):
                with patch(
                    f"{transform_controller}.get_entity_count_for_organisation_and_dataset",
                    return_value=1,
                ):
                    with patch(
                        f"{transform_controller}.get_entities_for_organisation_and_dataset",
                        return_value=[
                            {
                                "entity": "3",
                                "reference": "existing-ref",
                                "name": "Existing",
                            }
                        ],
                    ):
                        response = client.get(
                            "/assign-entities/check-results/assign-selected-id"
                        )

    assert response.status_code == 200
    ref_1_checkbox = _selected_entity_checkbox(response.data, "ref-1")
    ref_2_checkbox = _selected_entity_checkbox(response.data, "ref-2")
    existing_checkbox = _selected_entity_checkbox(response.data, "existing-ref")
    assert "checked" not in ref_1_checkbox
    assert "disabled" not in ref_1_checkbox
    assert "checked" in ref_2_checkbox
    assert "disabled" in existing_checkbox
    assert b"1 of 2 entities selected for assignment" in response.data


@rsps.activate
def test_assign_entities_check_results_hides_entity_pagination_when_empty(client):
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-empty-id",
        json={
            "status": "COMPLETE",
            "params": {
                "dataset": "tree",
                "organisation": "local-authority:ABC",
            },
            "response": {
                "data": {
                    "source-summary": {},
                    "pipeline-summary": {"new-in-resource": 0},
                }
            },
        },
        status=200,
    )
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-empty-id/response-details",
        json=[],
        status=200,
    )

    transform_controller = "application.blueprints.datamanager.controllers.transform"

    with patch(f"{transform_controller}.get_org_entity", return_value=90):
        with patch(f"{transform_controller}.get_organisation_name"):
            with patch(f"{transform_controller}.get_dataset_name", return_value="Tree"):
                with patch(
                    f"{transform_controller}.get_entity_count_for_organisation_and_dataset",
                    return_value=0,
                ):
                    with patch(
                        f"{transform_controller}.get_entities_for_organisation_and_dataset",
                        return_value=[],
                    ):
                        response = client.get(
                            "/assign-entities/check-results/assign-empty-id"
                        )

    assert response.status_code == 200
    entities_panel = response.data[
        response.data.index(b'id="entities-table"') : response.data.index(
            b'id="transformed-table"'
        )
    ]
    assert b"Showing entities" not in entities_panel
    assert b'aria-label="Pagination"' not in entities_panel


@rsps.activate
def test_assign_entities_check_results_shows_duplicate_candidates(client):
    geometry = "POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))"
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-duplicates-id",
        json={
            "status": "COMPLETE",
            "params": {
                "dataset": "conservation-area",
                "organisation": "local-authority:ABC",
                "resource": "resource-a",
                "selected_redirects": [
                    {
                        "reference": "new-redirect-ref",
                        "old_entity_number": "101",
                        "status": "410",
                    }
                ],
            },
            "response": {
                "data": {
                    "source-summary": {},
                    "pipeline-summary": {
                        "new-in-resource": 1,
                        "new-entities": [{"entity": "200", "reference": "new-ref"}],
                        "existing-entities": [
                            {
                                "entity": "201",
                                "reference": "new-redirect-ref",
                            }
                        ],
                        "old-entity": [
                            {
                                "old-entity": "100",
                                "status": "301",
                                "entity": "200",
                            }
                        ],
                        "duplicate-candidates": [
                            {
                                "old_entity": "100",
                                "entity": "200",
                                "dataset": "conservation-area",
                                "old_reference": "old-ref",
                                "new_reference": "new-ref",
                                "match_type": "complete_match",
                                "notes": (
                                    "Redirect duplicate entity selected in "
                                    "Assign Entities"
                                ),
                                "old_name": "Old Tree",
                                "new_name": "New Tree",
                                "old_entry_date": "2020-01-01",
                                "new_entry_date": "2026-01-01",
                                "old_end_date": "",
                                "new_end_date": "",
                                "name_similarity": 62,
                                "evidence": "name similarity 62%",
                            },
                            {
                                "old_entity": "101",
                                "entity": "201",
                                "dataset": "conservation-area",
                                "old_reference": "old-redirect-ref",
                                "new_reference": "new-redirect-ref",
                                "match_type": "complete_match",
                                "old_entity_redirects": [
                                    {
                                        "old-entity": "101",
                                        "entity": "300",
                                        "status": "301",
                                    }
                                ],
                            },
                        ],
                    },
                }
            },
        },
        status=200,
    )
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-duplicates-id/response-details",
        json=[
            {
                "entry_number": 1,
                "transformed_row": [
                    {"entity": "200", "field": "reference", "value": "new-ref"},
                    {"entity": "200", "field": "name", "value": "New Tree"},
                    {"entity": "200", "field": "geometry", "value": geometry},
                ],
                "issue_logs": [],
            }
        ],
        status=200,
    )

    transform_controller = "application.blueprints.datamanager.controllers.transform"

    with patch(f"{transform_controller}.get_org_entity", return_value=90):
        with patch(f"{transform_controller}.get_organisation_name"):
            with patch(f"{transform_controller}.get_dataset_name", return_value="Tree"):
                with patch(
                    f"{transform_controller}.get_dataset_typology",
                    return_value="entity",
                ):
                    with patch(
                        f"{transform_controller}.get_entity_count_for_organisation_and_dataset",
                        return_value=1,
                    ):
                        with patch(
                            f"{transform_controller}.get_entities_for_organisation_and_dataset",
                            return_value=[],
                        ):
                            response = client.get(
                                "/assign-entities/check-results/assign-duplicates-id"
                            )

    assert response.status_code == 200
    assert b"Dedup" in response.data
    assert b"Match type" not in response.data
    assert b"Entry date" in response.data
    assert b"End date" in response.data
    assert b"Current redirects" in response.data
    assert b">Status</th>" in response.data
    assert b"Retire (410)" in response.data
    assert b"Redirect (301)" in response.data
    assert response.data.index(b"Redirect (301)") < response.data.index(b"Retire (410)")
    assert re.search(
        rb'<button[^>]*type="button"[^>]*class="[^"]*govuk-button--secondary'
        rb'[^"]*"[^>]*data-redirect-status-choice="410"[^>]*>'
        rb"\s*Retire \(410\)\s*</button>",
        response.data,
    )
    assert b'name="redirect_status"' not in response.data
    assert b"redirectStatusButtons.forEach" in response.data
    assert b"redirect.status = status" in response.data
    assert b"setRedirectStatus(checkbox, '')" in response.data
    assert b"function enforceOneActionPerOldEntity(preferredCheckbox)" in response.data
    assert b'data-old-entity="100"' in response.data
    assert b"selectedOldEntities[oldEntity]" in response.data
    assert response.data.index(b">Old entity</th>") < response.data.index(
        b">New Entity</th>"
    )
    assert b'data-redirect-status="301"' in response.data
    assert b'data-redirect-status="410"' in response.data
    assert b"<code>200</code> (301)" not in response.data
    assert b"unstatedSelectedCount" in response.data
    assert (
        b"redirectStatusActions.hidden = unstatedSelectedCount === 0" in response.data
    )
    assert b"#redirect-status-actions[hidden]" in response.data
    assert b"old-ref" in response.data
    assert b"new-ref" in response.data
    assert b"300 (301)" in response.data
    assert b"2020-01-01" in response.data
    assert b"2026-01-01" in response.data
    assert (
        b'href="/assign-entities/check-results/assign-duplicates-id?'
        b'entity_search=200#entities-table"'
    ) in response.data
    assert b'type="hidden" name="entity_redirects"' not in response.data
    assert (
        b'id="entity-redirect-1" name="entity_redirects" type="checkbox"'
        in response.data
    )
    assert (
        b'id="entity-redirect-2" name="entity_redirects" type="checkbox"'
        in response.data
    )
    assert (
        b'id="entity-redirect-2" name="entity_redirects" type="checkbox"'
        b" value=" in response.data
    )
    assert (
        b'id="entity-redirect-2" name="entity_redirects" type="checkbox"'
        b" value="
        b" checked disabled" not in response.data
    )
    assert b"old_entity" in response.data
    first_checkbox = re.search(
        rb'<input[^>]*id="entity-redirect-1"[^>]*>', response.data
    ).group(0)
    second_checkbox = re.search(
        rb'<input[^>]*id="entity-redirect-2"[^>]*>', response.data
    ).group(0)
    assert b"checked" in first_checkbox
    assert b"disabled" in first_checkbox
    assert b'data-target-requires-assignment="true"' in first_checkbox
    assert b"checked" in second_checkbox
    assert b"disabled" not in second_checkbox
    assert b'data-target-requires-assignment="false"' in second_checkbox
    assert b"entity-redirect-select-all" in response.data
    assert b"2 of 2 entities selected for redirection" in response.data
    assert b"JSON.parse(checkbox.value" in response.data
    assert b"function entitySelectionReference(checkbox)" in response.data
    assert b"entitySelectAllCheckbox.addEventListener" in response.data


@pytest.mark.parametrize("typology", ["entity", "geography"])
@rsps.activate
def test_assign_entities_check_results_shows_dynamic_field_based_dedup(
    client, typology
):
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-tree-id",
        json={
            "status": "COMPLETE",
            "params": {
                "dataset": "tree",
                "organisation": "local-authority:ABC",
                "resource": "resource-a",
            },
            "response": {
                "data": {
                    "source-summary": {},
                    "pipeline-summary": {
                        "new-in-resource": 1,
                        "duplicate-candidates": [
                            {
                                "old_entity": "100",
                                "entity": "200",
                                "dataset": "tree",
                                "old_reference": "old-ref",
                                "new_reference": "new-ref",
                                "old_name": "Old tree",
                                "new_name": "New tree",
                                "match_type": "all_fields_match",
                                "evidence": "all comparable fields match",
                                "old_fields": {
                                    "reference": "old-ref",
                                    "name": "Old tree",
                                    "category": 123,
                                },
                                "new_fields": {
                                    "reference": "new-ref",
                                    "name": "New tree",
                                    "category": 456,
                                },
                            }
                        ],
                    },
                }
            },
        },
        status=200,
    )
    rsps.add(
        rsps.GET,
        f"{ASYNC_BASE}/assign-tree-id/response-details",
        json=[],
        status=200,
    )

    transform_controller = "application.blueprints.datamanager.controllers.transform"
    with patch(f"{transform_controller}.get_org_entity", return_value=90):
        with patch(f"{transform_controller}.get_organisation_name"):
            with patch(f"{transform_controller}.get_dataset_name", return_value="Tree"):
                with patch(
                    f"{transform_controller}.get_dataset_typology",
                    return_value=typology,
                ):
                    with patch(
                        f"{transform_controller}.get_entity_count_for_organisation_and_dataset",
                        return_value=1,
                    ):
                        with patch(
                            f"{transform_controller}.get_entities_for_organisation_and_dataset",
                            return_value=[],
                        ):
                            response = client.get(
                                "/assign-entities/check-results/assign-tree-id"
                            )

    assert response.status_code == 200
    assert b"Dedup" in response.data
    assert b'href="#duplicates-table"' in response.data
    assert b">category</th>" in response.data
    assert b"Old tree" in response.data
    assert b"New tree" in response.data
    assert b"123" in response.data
    assert b"456" in response.data
    assert b"all comparable fields match" in response.data


def test_assign_entities_check_results_post_continues_without_storing_redirects(client):
    request_id = "assign-post-id"
    reviewed_comparison(client, request_id)
    with patch(
        "application.blueprints.datamanager.router.fetch_request",
        return_value={
            "response": {
                "data": {
                    "pipeline-summary": {
                        "duplicate-candidates": [
                            {
                                "old_entity": "100",
                                "entity": "200",
                                "dataset": "tree",
                            }
                        ]
                    }
                }
            }
        },
    ):
        response = client.post(
            f"/assign-entities/check-results/{request_id}",
            data={
                "entity_redirects": [
                    json.dumps(
                        {
                            "old_entity": "100",
                            "entity": "200",
                            "dataset": "tree",
                            "old_reference": "old-ref",
                            "new_reference": "new-ref",
                            "match_type": "complete_match",
                            "notes": (
                                "Redirect duplicate entity selected in Assign Entities"
                            ),
                        }
                    ),
                    json.dumps(
                        {
                            "old_entity": "999",
                            "entity": "200",
                            "dataset": "tree",
                        }
                    ),
                ]
            },
        )

    assert response.status_code == 302
    assert response.headers["Location"].endswith(
        f"/datamanager/add-data/{request_id}/entities"
    )


def test_assign_entities_check_results_post_resubmits_changed_entity_selection(client):
    request_id = "assign-selection-id"
    reviewed_comparison(client, request_id)
    selected_value = "ref-2"
    selected_redirect = json.dumps(
        {
            "old_entity": "100",
            "entity": "200",
            "dataset": "tree",
            "old_reference": "old-ref",
            "new_reference": "ref-2",
            "match_type": "complete_match",
        }
    )
    excluded_redirect = json.dumps(
        {
            "old_entity": "101",
            "entity": "201",
            "dataset": "tree",
            "old_reference": "old-ref-1",
            "new_reference": "ref-1",
            "match_type": "complete_match",
        }
    )
    with patch(
        "application.blueprints.datamanager.router.fetch_request",
        return_value={
            "params": {
                "dataset": "tree",
                "resource": "resource-a",
                "organisation": "local-authority:ABC",
                "return_endpoint": "assign_entities.flagged_resources_summary",
            },
            "response": {
                "data": {
                    "pipeline-summary": {
                        "new-entities": [
                            {
                                "organisation": "local-authority:ABC",
                                "reference": "ref-2",
                            },
                        ],
                        "duplicate-candidates": [
                            {
                                "old_entity": "100",
                                "entity": "200",
                                "dataset": "tree",
                                "new_reference": "ref-2",
                            },
                            {
                                "old_entity": "101",
                                "entity": "201",
                                "dataset": "tree",
                                "new_reference": "ref-1",
                            },
                        ],
                    }
                }
            },
        },
    ):
        with patch(
            "application.blueprints.datamanager.router._submit_assign_entities_request",
            return_value="replacement-id",
        ) as submit_request:
            response = client.post(
                f"/assign-entities/check-results/{request_id}",
                data={
                    "entity_selection_changed": "true",
                    "visible_entity_references": [
                        "ref-1",
                        selected_value,
                    ],
                    "selected_entity_references": [selected_value],
                    "entity_redirects": [
                        selected_redirect,
                        excluded_redirect,
                        json.dumps(
                            {
                                "old_entity": "999",
                                "entity": "200",
                                "dataset": "tree",
                                "new_reference": "ref-2",
                            }
                        ),
                    ],
                },
            )

    assert response.status_code == 302
    assert response.headers["Location"].endswith(
        "/assign-entities/check-results/replacement-id"
    )
    submit_request.assert_called_once_with(
        "tree",
        "resource-a",
        organisation="local-authority:ABC",
        return_endpoint="assign_entities.flagged_resources_summary",
        excluded_references=["ref-1"],
        selected_redirects=[
            {
                "reference": "ref-2",
                "old_entity_number": "100",
                "status": "301",
            }
        ],
    )


def test_assign_entities_check_results_post_continues_for_unchanged_entity_selection(
    client,
):
    request_id = "assign-unchanged-id"
    reviewed_comparison(client, request_id)
    selected_values = ["ref-1", "ref-2"]
    with patch(
        "application.blueprints.datamanager.router.fetch_request",
        return_value={
            "params": {
                "dataset": "tree",
                "resource": "resource-a",
                "organisation": "local-authority:ABC",
            },
            "response": {
                "data": {
                    "pipeline-summary": {
                        "new-entities": [
                            {
                                "organisation": "local-authority:ABC",
                                "reference": "ref-1",
                            },
                            {
                                "organisation": "local-authority:ABC",
                                "reference": "ref-2",
                            },
                        ],
                        "duplicate-candidates": [],
                    }
                }
            },
        },
    ):
        with patch(
            "application.blueprints.datamanager.router._submit_assign_entities_request"
        ) as submit_request:
            response = client.post(
                f"/assign-entities/check-results/{request_id}",
                data={"selected_entity_references": selected_values},
            )

    assert response.status_code == 302
    assert response.headers["Location"].endswith(
        f"/datamanager/add-data/{request_id}/entities"
    )
    submit_request.assert_not_called()


def test_assign_entities_check_results_post_resubmits_changed_redirect_selection(
    client,
):
    request_id = "assign-redirect-selection-id"
    reviewed_comparison(client, request_id)
    selected_values = ["ref-1", "ref-2"]
    selected_redirect = json.dumps(
        {
            "old_entity": "100",
            "dataset": "tree",
            "new_reference": "ref-1",
            "status": "410",
        }
    )
    with patch(
        "application.blueprints.datamanager.router.fetch_request",
        return_value={
            "params": {
                "dataset": "tree",
                "resource": "resource-a",
                "organisation": "local-authority:ABC",
            },
            "response": {
                "data": {
                    "pipeline-summary": {
                        "new-entities": [
                            {
                                "organisation": "local-authority:ABC",
                                "reference": "ref-1",
                            },
                            {
                                "organisation": "local-authority:ABC",
                                "reference": "ref-2",
                            },
                        ],
                        "duplicate-candidates": [
                            {
                                "old_entity": "100",
                                "entity": "200",
                                "dataset": "tree",
                            }
                        ],
                    }
                }
            },
        },
    ):
        with patch(
            "application.blueprints.datamanager.router._submit_assign_entities_request",
            return_value="replacement-id",
        ) as submit_request:
            response = client.post(
                f"/assign-entities/check-results/{request_id}",
                data={
                    "entity_selection_changed": "true",
                    "visible_entity_references": selected_values,
                    "selected_entity_references": selected_values,
                    "entity_redirects": [selected_redirect],
                },
            )

    assert response.status_code == 302
    assert response.headers["Location"].endswith(
        "/assign-entities/check-results/replacement-id"
    )
    submit_request.assert_called_once_with(
        "tree",
        "resource-a",
        organisation="local-authority:ABC",
        return_endpoint="assign_entities.flagged_resources_start",
        excluded_references=[],
        selected_redirects=[
            {
                "old_entity_number": "100",
                "status": "410",
            }
        ],
    )


@rsps.activate
def test_resource_link_submits_assign_entities_request(client):
    with client.session_transaction() as sess:
        sess["user"] = {"login": "test-user", "is_admin": False}
    import_response = client.post(
        "/assign-entities/import",
        data={"csv_data": CSV_INPUT},
    )
    assert import_response.status_code == 302
    expired_at = datetime(2020, 1, 1, 0, 0)
    db.session.merge(
        AssignEntityResource(
            resource="resource-a",
            dataset="tree",
            organisation="local-authority:ABC",
            status="in_progress",
            actor_username="expired-user",
            updated_at=expired_at,
        )
    )
    db.session.commit()
    rsps.add(rsps.POST, ASYNC_BASE, json={"id": "assign-id-1"}, status=202)

    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.get_dataset_id",
        return_value=None,
    ), patch(
        "application.blueprints.datamanager.controllers.flagged_resources.record_branch_baseline"
    ) as record_branch_baseline:
        with patch(
            "application.blueprints.datamanager.controllers.flagged_resources.get_dataset_name",
            return_value="Tree",
        ):
            with patch(
                "application.blueprints.datamanager.controllers.flagged_resources.get_collection_id",
                return_value="tree",
            ):
                with patch(
                    "application.blueprints.datamanager.controllers.flagged_resources.get_resource",
                    return_value=[
                        {
                            "pipeline": "tree",
                            "organisation": "local-authority:ABC",
                        }
                    ],
                ):
                    response = client.post(
                        "/assign-entities/resource",
                        data={
                            "dataset": "tree",
                            "resource": "resource-a",
                            "organisation": "local-authority:ABC",
                            "errors": "low_entity_retention,previous_resource_empty",
                        },
                    )

    assert response.status_code == 302
    location = response.headers["Location"]
    assert "/assign-entities/check-results/assign-id-1" in location
    assert "errors=low_entity_retention,previous_resource_empty" in location
    record_branch_baseline.assert_called_once_with(
        "assign-id-1", "config-manager-update"
    )
    status = db.session.get(
        AssignEntityResource, ("resource-a", "tree", "local-authority:ABC")
    )
    assert status.status == "in_progress"
    assert status.actor_username == "test-user"
    assert status.updated_at > expired_at
    assert len(rsps.calls) == 1
    assert rsps.calls[0].request.url == ASYNC_BASE
    assert rsps.calls[0].request.headers["Content-Type"] == "application/json"
    assert json.loads(rsps.calls[0].request.body) == {
        "params": {
            "type": "add_data",
            "service": "manage",
            "detect_duplicates": True,
            "resource": "resource-a",
            "dataset": "tree",
            "collection": "tree",
            "authoritative": True,
            "github_branch": "config-manager-update",
            "organisationName": "local-authority:ABC",
            "organisation": "local-authority:ABC",
            "return_endpoint": "assign_entities.flagged_resources_summary",
        }
    }


def test_flagged_resources_summary_shows_persisted_and_expired_processing_status(
    client,
):
    import_response = client.post(
        "/assign-entities/import",
        data={"csv_data": CSV_INPUT},
    )
    assert import_response.status_code == 302
    # resource-d, not resource-a - resource-a is warn-only (missing_organisation no longer
    # blocks) and never appears in this summary, so a status badge on it would never render.
    db.session.merge(
        AssignEntityResource(
            resource="resource-d",
            dataset="tree",
            organisation="local-authority:ABC",
            status="processed",
            actor_username="test-user",
            updated_at=datetime(2026, 8, 12, 14, 30),
        )
    )
    db.session.commit()

    response = client.get("/assign-entities/resources")

    assert response.status_code == 200
    assert b'<th scope="col" class="govuk-table__header">Status</th>' in response.data
    assert b"Processed" in response.data
    assert b"(test-user)" in response.data

    record = db.session.get(
        AssignEntityResource, ("resource-d", "tree", "local-authority:ABC")
    )
    record.status = "in_progress"
    record.actor_username = "expired-user"
    record.updated_at = datetime(2020, 1, 1, 0, 0)
    db.session.commit()

    response = client.get("/assign-entities/resources")

    assert response.status_code == 200
    assert b"Not started" in response.data
    assert b"(expired-user)" not in response.data


@rsps.activate
def test_direct_dataset_resource_skips_summary_page(client, logged_in_user):
    rsps.add(rsps.POST, ASYNC_BASE, json={"id": "assign-id-1"}, status=202)

    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.get_dataset_id",
        return_value="tree",
    ):
        with patch(
            "application.blueprints.datamanager.controllers.flagged_resources.get_dataset_name",
            return_value="Tree",
        ):
            with patch(
                "application.blueprints.datamanager.controllers.flagged_resources.get_collection_id",
                return_value="tree",
            ):
                with patch(
                    "application.blueprints.datamanager.controllers.flagged_resources.get_resource",
                    return_value=[
                        {
                            "pipeline": "tree",
                            "organisation": "local-authority:ABC",
                        }
                    ],
                ):
                    response = client.post(
                        "/assign-entities",
                        data={"dataset": "Tree", "resource": "resource-a"},
                    )

    assert response.status_code == 302
    assert "/assign-entities/check-results/assign-id-1" in response.headers["Location"]
    params = json.loads(rsps.calls[0].request.body)["params"]
    assert params["detect_duplicates"] is True
    assert params["github_branch"] == "config-manager-update"
    assert params["return_endpoint"] == "assign_entities.flagged_resources_start"


@rsps.activate
def test_resource_submit_uses_selected_organisation(client, logged_in_user):
    rsps.add(rsps.POST, ASYNC_BASE, json={"id": "assign-id-1"}, status=202)

    with patch(
        "application.blueprints.datamanager.controllers.flagged_resources.get_dataset_id",
        return_value=None,
    ):
        with patch(
            "application.blueprints.datamanager.controllers.flagged_resources.get_dataset_name",
            return_value="Tree",
        ):
            with patch(
                "application.blueprints.datamanager.controllers.flagged_resources.get_collection_id",
                return_value="tree",
            ):
                with patch(
                    "application.blueprints.datamanager.controllers.flagged_resources.get_resource"
                ) as get_resource:
                    response = client.post(
                        "/assign-entities/resource",
                        data={
                            "dataset": "tree",
                            "resource": "resource-a",
                            "organisation": "local-authority:XYZ",
                        },
                    )

    assert response.status_code == 302
    get_resource.assert_not_called()
    assert json.loads(rsps.calls[0].request.body)["params"]["github_branch"] == (
        "config-manager-update"
    )
    assert json.loads(rsps.calls[0].request.body)["params"]["organisation"] == (
        "local-authority:XYZ"
    )
    assert json.loads(rsps.calls[0].request.body)["params"]["return_endpoint"] == (
        "assign_entities.flagged_resources_summary"
    )

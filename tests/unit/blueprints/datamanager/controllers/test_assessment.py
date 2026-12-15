import json
from unittest.mock import patch

import pytest

from application.blueprints.datamanager.controllers import ControllerError
from application.blueprints.datamanager.controllers.assessment import (
    endpoint_changes,
    selection_signature,
)
from application.blueprints.datamanager.router import add_data_confirm_async
from application.db.models import RequestMeta
from application.extensions import db
from tests.assessments import completed, enrolled
from werkzeug.datastructures import MultiDict

CONTROLLERS = "application.blueprints.datamanager.controllers"
CONFIRM = f"{CONTROLLERS}.confirm"


def confirm(client, req, **posted):
    with patch(f"{CONFIRM}.fetch_request", return_value=req), patch(
        f"{CONFIRM}.trigger_add_data_async_workflow",
        return_value={"success": True, "message": "ok"},
    ) as dispatch:
        with client.application.test_request_context(method="POST", data=posted):
            add_data_confirm_async("secure-id")
    return dispatch


@pytest.fixture(autouse=True)
def clear_assessment(client):
    db.session.query(RequestMeta).filter_by(request_id="secure-id").delete()
    db.session.commit()


@pytest.mark.parametrize(
    "change",
    [
        {"id": "other"},
        {"type": "check_url"},
        {"status": "PROCESSING"},
        {"status": "FAILED"},
        {"response": None},
        {"response": {"error": {"errMsg": "failed"}, "data": {}}},
        {"params": {"collection": "tree", "github_branch": "other"}},
    ],
)
def test_invalid_assessment_keeps_slot_available(client, change):
    req = {**enrolled("secure-id"), **change}
    confirm(client, req).assert_not_called()
    assert db.session.get(RequestMeta, "secure-id").dispatched_at is None
    confirm(client, completed("secure-id")).assert_called_once()


def test_missing_enrolment_is_not_dispatched(client):
    req = completed("secure-id")
    confirm(client, req).assert_not_called()
    assert db.session.get(RequestMeta, "secure-id") is None


def with_endpoints():
    req = completed("secure-id")
    req["params"]["url"] = "https://example.org/data"
    req["response"]["data"]["source-summary"] = {
        "existing_endpoint_for_organisation_dataset": ["active", "retired"]
    }
    return req


@pytest.mark.parametrize(
    "presented, retired",
    [
        (["active", "retired", "other"], ["retired"]),
        (["active", "retired"], []),
    ],
)
def test_form_must_match_assessment_and_status(presented, retired):
    form = MultiDict({"presented_endpoints": presented, "currently_retired": retired})
    with patch(
        f"{CONTROLLERS}.assessment.get_endpoint_info_for_hashes",
        return_value={"active": {}, "retired": {"end_date": "2026-01-01"}},
    ), pytest.raises(ControllerError):
        endpoint_changes(with_endpoints(), form)


@pytest.mark.parametrize("endpoint", ["other", "retired", "active"])
def test_selection_must_be_eligible_and_unchanged_since_preview(client, endpoint):
    enrolled("secure-id")
    meta = db.session.get(RequestMeta, "secure-id")
    with patch(
        f"{CONTROLLERS}.assessment.get_endpoint_info_for_hashes",
        return_value={"active": {}, "retired": {"end_date": "2026-01-01"}},
    ):
        meta.endpoints_to_retire = json.dumps([endpoint])
        db.session.commit()
        confirm(client, with_endpoints()).assert_not_called()
        signature = selection_signature("secure-id", [endpoint], [])
        dispatch = confirm(client, with_endpoints(), endpoint_signature=signature)
        if endpoint == "active":
            assert dispatch.call_args.kwargs["endpoints_to_retire"] == ["active"]
        else:
            dispatch.assert_not_called()

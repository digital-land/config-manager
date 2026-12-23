import re
from html.parser import HTMLParser
from unittest.mock import patch

import pytest

from tests.reviews import reviewed_comparison

from application.blueprints.datamanager.controllers.request_meta import (
    record_source_flow,
)
from application.blueprints.datamanager.services.github import (
    GitHubAppError,
    GitHubWorkflowError,
)
from application.db.models import AssignEntityResource, EntityClaim, RequestMeta
from application.extensions import db
from application.utils import utcnow

from tests.assessments import completed, enrolled

_CONFIRM = "application.blueprints.datamanager.controllers.confirm"

PENDING_ADD_DATA_RESULT = {
    "status": "NEW",
    "response": None,
    "params": {"dataset": "brownfield-land"},
}


class TestEntitiesPreviewRoute:
    @pytest.mark.parametrize(
        "url,linked",
        [("https://example.org/docs?a=1&b=2", True), ("data:text/plain,old", False)],
    )
    @patch("application.blueprints.datamanager.router.fetch_request")
    def test_stored_documentation_link(self, fetch, client, url, linked):
        hrefs, text = [], []

        class Preview(HTMLParser):
            def handle_starttag(self, tag, attrs):
                if tag == "a":
                    hrefs.append(dict(attrs).get("href"))

            def handle_data(self, data):
                text.append(data)

        result = completed("source-link")
        result["response"]["data"]["source-summary"] = {
            "new_source_entry": {"documentation-url": url}
        }
        fetch.return_value = result
        response = client.get("/datamanager/add-data/source-link/entities")
        assert response.status_code == 200
        Preview().feed(response.text)
        assert url in "".join(text)
        assert (url in hrefs) is linked

    def test_renders_loading_template_when_pending(self, client):
        with patch(
            "application.blueprints.datamanager.router.fetch_request",
            return_value=PENDING_ADD_DATA_RESULT,
        ):
            response = client.get("/datamanager/add-data/test-id/entities")
        assert response.status_code == 200
        assert b"Preparing entities preview" in response.data

    def test_renders_old_entity_redirect_table(self, client):
        result = {
            "status": "COMPLETE",
            "params": {
                "dataset": "conservation-area",
                "authoritative": False,
                "resource": "resource-a",
                "excluded_references": ["not-selected", "not-selected", ""],
            },
            "response": {
                "data": {
                    "pipeline-summary": {
                        "new-in-resource": 0,
                        "old-entity": [
                            {
                                "old-entity": "100",
                                "status": "301",
                                "entity": "200",
                            },
                            {
                                "old-entity": "101",
                                "status": "301",
                                "entity": "201",
                            },
                            {
                                "old-entity": "102",
                                "status": "410",
                                "entity": "202",
                            },
                        ],
                        "new-entities": [
                            {"entity": "200", "reference": "new-ref"},
                            {"entity": "201", "reference": "other-ref"},
                        ],
                    },
                    "endpoint-summary": {},
                    "source-summary": {},
                }
            },
        }
        db.session.add(RequestMeta(request_id="test-id", source_flow="assign_entities"))
        db.session.commit()
        with patch(
            "application.blueprints.datamanager.router.fetch_request",
            return_value=result,
        ):
            response = client.get("/datamanager/add-data/test-id/entities")

        assert response.status_code == 200
        assert b"old-entity.csv" in response.data
        assert b'<h3 class="govuk-heading-s">Redirects</h3>' not in response.data
        assert b'<h3 class="govuk-heading-s">Retirements</h3>' not in response.data
        assert b"100" in response.data
        assert b"101" in response.data
        assert b"301" in response.data
        assert b"200" in response.data
        assert b"Number of redirects" in response.data
        assert re.search(
            rb"Number of redirects.*?<dd class=\"govuk-summary-list__value\">2</dd>",
            response.data,
            re.S,
        )
        assert re.search(
            rb"Number of retirements.*?<dd class=\"govuk-summary-list__value\">1</dd>",
            response.data,
            re.S,
        )
        assert b"Rows that will create new entities" in response.data
        assert b'<dd class="govuk-summary-list__value">2</dd>' in response.data
        assert b"Rows that will" in response.data
        assert b"NOT</span> create new entities" in response.data
        assert re.search(
            rb"Rows that will.*?NOT</span> create new entities.*?<dd class=\"govuk-summary-list__value\">1</dd>",
            response.data,
            re.S,
        )


class TestAddDataConfirmRoute:
    def test_renders_success_when_workflow_triggered(self, client):
        reviewed_comparison(client, "confirm-success-id")
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}
        with patch(
            "application.blueprints.datamanager.controllers.confirm.fetch_request",
            return_value=enrolled("confirm-success-id"),
        ), patch(
            "application.blueprints.datamanager.controllers.confirm.trigger_add_data_async_workflow",
            return_value={"success": True, "message": "Workflow triggered"},
        ) as dispatch:
            response = client.post(
                "/datamanager/add-data/confirm-success-id/confirm-async",
                data={
                    "github_branch": "other",
                    "source_flow": "assign_entities",
                    "return_url": "https://untrusted.invalid/",
                },
            )
        assert dispatch.call_args.kwargs["github_branch"] is None
        assert response.status_code == 200
        assert (
            b"triggered" in response.data.lower() or b"success" in response.data.lower()
        )
        assert b'href="/datamanager/"' in response.data
        assert b"Add more data" in response.data
        assert b"untrusted.invalid" not in response.data

    def test_assign_entities_success_ignores_return_url(self, client):
        reviewed_comparison(client, "confirm-assign-linkback")
        db.session.add(
            RequestMeta(
                request_id="confirm-assign-linkback",
                source_flow="assign_entities",
                branch_sha="base-sha",
            )
        )
        db.session.commit()
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}
        with patch(
            "application.blueprints.datamanager.controllers.confirm.trigger_add_data_async_workflow",
            return_value={"success": True, "message": "Workflow triggered"},
        ), patch(
            "application.blueprints.datamanager.controllers.confirm.fetch_request",
            return_value={
                **completed("confirm-assign-linkback"),
                "params": {
                    "collection": "tree",
                    "dataset": "tree",
                    "resource": "resource-a",
                    "github_branch": "config-manager-update",
                },
            },
        ), patch(
            "application.blueprints.datamanager.controllers.confirm.config_branch_changed_for_collection",
            return_value=False,
        ) as compared:
            response = client.post(
                "/datamanager/add-data/confirm-assign-linkback/confirm-async",
                data={
                    "source_flow": "assign_entities",
                    "return_url": "/assign-entities/",
                },
            )
        assert response.status_code == 200
        compared.assert_called_once_with("base-sha", "config-manager-update", "tree")
        assert b'href="/assign-entities/resources"' in response.data
        assert b"Assign more entities" in response.data
        record = db.session.get(AssignEntityResource, ("resource-a", "tree", ""))
        assert record.status == "processed"
        assert record.actor_username == "test-user"

    def test_confirm_blocks_when_branch_changed(self, client):
        db.session.add(
            RequestMeta(
                request_id="stale-id",
                source_flow="add_data",
                branch_sha="base-sha",
                check_request_id="my-check-id",
            )
        )
        db.session.commit()
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}

        with patch(
            f"{_CONFIRM}.config_branch_changed_for_collection", return_value=True
        ), patch(
            f"{_CONFIRM}.fetch_request",
            return_value=completed(
                "stale-id", "conservation-area", "config-manager-update"
            ),
        ), patch(
            f"{_CONFIRM}.trigger_add_data_async_workflow"
        ) as trigger:
            reviewed_comparison(client, "stale-id")
            response = client.post(
                "/datamanager/add-data/stale-id/confirm-async",
                data={"github_branch": "config-manager-update"},
            )

        assert response.status_code == 200
        # blocked: the workflow must not have been triggered
        trigger.assert_not_called()
        # routed back to the check-results page to re-transform
        assert b"/datamanager/check-results/my-check-id" in response.data

    def test_returns_error_when_workflow_raises(self, client):
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}
        with patch(
            "application.blueprints.datamanager.controllers.confirm.fetch_request",
            return_value=enrolled("confirm-error-id"),
        ), patch(
            "application.blueprints.datamanager.controllers.confirm.trigger_add_data_async_workflow",
            side_effect=GitHubWorkflowError("GitHub App credentials not configured"),
        ):
            reviewed_comparison(client, "confirm-error-id")
            response = client.post(
                "/datamanager/add-data/confirm-error-id/confirm-async"
            )
        assert response.status_code == 200
        assert b"govuk-error-summary" in response.data

    def test_confirm_does_not_pass_entity_redirects_to_workflow(self, client):
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}
        with patch(
            "application.blueprints.datamanager.controllers.confirm.fetch_request",
            return_value=enrolled("confirm-redirect-id"),
        ), patch(
            "application.blueprints.datamanager.controllers.confirm.trigger_add_data_async_workflow",
            return_value={"success": True, "message": "Workflow triggered"},
        ) as trigger:
            reviewed_comparison(client, "confirm-redirect-id")
            response = client.post(
                "/datamanager/add-data/confirm-redirect-id/confirm-async"
            )

        assert response.status_code == 200
        assert "entity_redirects" not in trigger.call_args.kwargs

    def test_already_submitted_does_not_redispatch(self, client):
        db.session.add(
            RequestMeta(
                request_id="idem-dispatched",
                source_flow="add_data",
                dispatched_at=utcnow(),
            )
        )
        db.session.commit()
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}
        with patch(f"{_CONFIRM}.trigger_add_data_async_workflow") as trigger:
            reviewed_comparison(client, "idem-dispatched")
            response = client.post(
                "/datamanager/add-data/idem-dispatched/confirm-async",
                data={"return_url": "//untrusted.invalid/"},
            )
        assert response.status_code == 200
        assert b"already" in response.data.lower()
        assert b"untrusted.invalid" not in response.data
        assert b'href="/datamanager/"' in response.data
        trigger.assert_not_called()

    @patch(f"{_CONFIRM}.trigger_add_data_async_workflow")
    @patch(f"{_CONFIRM}.fetch_request")
    def test_stale_assignment_uses_stored_summary(self, fetch, trigger, client):
        record_source_flow("stale-assign", "assign_entities")
        reviewed_comparison(client, "stale-assign")
        fetch.return_value = completed("stale-assign", branch="config-manager-update")
        params = fetch.return_value["params"]
        params["return_endpoint"] = "assign_entities.flagged_resources_summary"
        response = client.post(
            "/datamanager/add-data/stale-assign/confirm-async",
            data={"return_url": "/datamanager/"},
        )
        assert b'href="/assign-entities/resources"' in response.data
        trigger.assert_not_called()

    def test_blocks_when_no_baseline_on_shared_branch(self, client):
        db.session.add(
            RequestMeta(request_id="no-baseline-id", source_flow="add_data")
        )  # branch_sha is None
        db.session.commit()
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}
        with patch(
            f"{_CONFIRM}.fetch_request",
            return_value=completed(
                "no-baseline-id", "local-plan", "config-manager-update"
            ),
        ), patch(f"{_CONFIRM}.trigger_add_data_async_workflow") as trigger:
            reviewed_comparison(client, "no-baseline-id")
            response = client.post(
                "/datamanager/add-data/no-baseline-id/confirm-async",
                data={"github_branch": "config-manager-update"},
            )
        assert response.status_code == 200
        trigger.assert_not_called()

    def test_blocks_on_github_error(self, client):
        db.session.add(
            RequestMeta(
                request_id="gh-error-id", source_flow="add_data", branch_sha="base-sha"
            )
        )
        db.session.commit()
        with client.session_transaction() as sess:
            sess["user"] = {"login": "test-user"}
        with patch(
            f"{_CONFIRM}.fetch_request",
            return_value=completed(
                "gh-error-id", "local-plan", "config-manager-update"
            ),
        ), patch(
            f"{_CONFIRM}.config_branch_changed_for_collection",
            side_effect=GitHubAppError("boom"),
        ), patch(
            f"{_CONFIRM}.trigger_add_data_async_workflow"
        ) as trigger:
            reviewed_comparison(client, "gh-error-id")
            response = client.post(
                "/datamanager/add-data/gh-error-id/confirm-async",
                data={"github_branch": "config-manager-update"},
            )
        assert response.status_code == 200
        trigger.assert_not_called()

    def test_entity_clash_blocks_then_admin_override_dispatches(self, client):
        db.session.add(
            RequestMeta(
                request_id="clash-id", source_flow="add_data", branch_sha="base-sha"
            )
        )
        db.session.add(
            EntityClaim(
                collection="local-plan",
                entity=5111260,
                branch="config-manager-update",
                request_id="other-req",
            )
        )
        db.session.commit()
        resp = {
            **completed("clash-id", "local-plan", "config-manager-update"),
            "response": {
                "data": {"pipeline-summary": {"new-entities": [{"entity": "5111260"}]}}
            },
        }

        # non-admin: blocked with the clashing number shown, no dispatch
        with client.session_transaction() as sess:
            sess["user"] = {"login": "user", "is_admin": False}
        with patch(f"{_CONFIRM}.fetch_request", return_value=resp), patch(
            f"{_CONFIRM}.config_branch_changed_for_collection", return_value=False
        ), patch(f"{_CONFIRM}.trigger_add_data_async_workflow") as trigger:
            reviewed_comparison(client, "clash-id")
            response = client.post(
                "/datamanager/add-data/clash-id/confirm-async",
                data={"github_branch": "config-manager-update"},
            )
        assert response.status_code == 200
        assert b"5111260" in response.data
        trigger.assert_not_called()

        # admin override: dispatches
        with client.session_transaction() as sess:
            sess["user"] = {"login": "admin", "is_admin": True}
        with patch(f"{_CONFIRM}.fetch_request", return_value=resp), patch(
            f"{_CONFIRM}.config_branch_changed_for_collection", return_value=False
        ), patch(
            f"{_CONFIRM}.trigger_add_data_async_workflow",
            return_value={"success": True, "message": "ok"},
        ) as trigger:
            reviewed_comparison(client, "clash-id")
            response = client.post(
                "/datamanager/add-data/clash-id/confirm-async",
                data={
                    "github_branch": "config-manager-update",
                    "override": "true",
                },
            )
        assert response.status_code == 200
        trigger.assert_called_once()

    def test_non_admin_override_flag_is_ignored(self, client):
        db.session.add(
            RequestMeta(
                request_id="clash-nonadmin",
                source_flow="add_data",
                branch_sha="base-sha",
            )
        )
        db.session.add(
            EntityClaim(
                collection="local-plan",
                entity=5111300,
                branch="config-manager-update",
                request_id="other-req-2",
            )
        )
        db.session.commit()
        resp = {
            **completed("clash-nonadmin", "local-plan", "config-manager-update"),
            "response": {
                "data": {"pipeline-summary": {"new-entities": [{"entity": "5111300"}]}}
            },
        }
        # a non-admin sending override=true is still blocked (enforced server-side)
        with client.session_transaction() as sess:
            sess["user"] = {"login": "user", "is_admin": False}
        with patch(f"{_CONFIRM}.fetch_request", return_value=resp), patch(
            f"{_CONFIRM}.config_branch_changed_for_collection", return_value=False
        ), patch(f"{_CONFIRM}.trigger_add_data_async_workflow") as trigger:
            reviewed_comparison(client, "clash-nonadmin")
            response = client.post(
                "/datamanager/add-data/clash-nonadmin/confirm-async",
                data={
                    "github_branch": "config-manager-update",
                    "override": "true",
                },
            )
        assert response.status_code == 200
        assert b"5111300" in response.data
        trigger.assert_not_called()


def test_comparison_is_required_for_the_same_request(client):
    reviewed_comparison(client, "another-id")
    assert (
        client.post(
            "/datamanager/add-data/checked-id/confirm-async", data={"override": "true"}
        ).status_code
        == 403
    )
    assert client.post("/assign-entities/check-results/checked-id").status_code == 403

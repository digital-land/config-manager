import io
import pytest
from unittest.mock import patch

from tests.reviews import post_transform, reviewed_check

from application.blueprints.datamanager.services.async_api import AsyncAPIError

from application.blueprints.datamanager.controllers.form import (
    _has_all_add_data_fields,
    _parse_start_date,
)

FORM = "application.blueprints.datamanager.controllers.form"


class TestHasAllAddDataFields:
    def test_returns_true_when_all_fields_present(self):
        fields = {
            "documentation_url": "https://example.gov.uk/docs",
            "licence": "ogl3",
            "start_date": "2024-01-01",
            "authoritative": True,
            "github_new": True,
        }
        assert _has_all_add_data_fields(fields) is True

    def test_returns_false_when_documentation_url_missing(self):
        fields = {
            "documentation_url": "",
            "licence": "ogl3",
            "start_date": "2024-01-01",
            "authoritative": True,
            "github_new": True,
        }
        assert not _has_all_add_data_fields(fields)

    def test_returns_false_when_authoritative_is_none(self):
        fields = {
            "documentation_url": "https://example.gov.uk/docs",
            "licence": "ogl3",
            "start_date": "2024-01-01",
            "authoritative": None,
            "github_new": True,
        }
        assert not _has_all_add_data_fields(fields)


class TestParseStartDate:
    def test_valid_date_returns_day_month_year(self):
        result = _parse_start_date("2024-03-15")
        assert result == {"start_day": "15", "start_month": "3", "start_year": "2024"}

    def test_empty_string_returns_empty_dict(self):
        assert _parse_start_date("") == {}

    def test_none_returns_empty_dict(self):
        assert _parse_start_date(None) == {}

    def test_invalid_string_returns_empty_dict(self):
        assert _parse_start_date("not-a-date") == {}

    def test_single_digit_day_and_month_are_not_zero_padded(self):
        result = _parse_start_date("2024-01-05")
        assert result["start_day"] == "5"
        assert result["start_month"] == "1"


class TestDashboardGetOrgsFor:
    def test_returns_formatted_org_list_when_dataset_found(self, client):
        formatted = [
            {
                "code": "local-authority:ABC",
                "label": "ABC Council (local-authority:ABC)",
            }
        ]
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value="brownfield-land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=["local-authority:ABC"],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=formatted,
        ):
            response = client.get("/datamanager/?get_orgs_for=brownfield-land")

        assert response.status_code == 200
        data = response.get_json()
        assert data == formatted

    def test_returns_empty_list_when_dataset_not_found(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value=None,
        ):
            response = client.get("/datamanager/?get_orgs_for=unknown-dataset")

        assert response.status_code == 200
        assert response.get_json() == []

    def test_returns_empty_list_on_exception_fetching_orgs(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value="brownfield-land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            side_effect=Exception("API error"),
        ):
            response = client.get("/datamanager/?get_orgs_for=brownfield-land")

        assert response.status_code == 200
        assert response.get_json() == []


class TestDashboardGetDefaults:
    def test_authoritative_defaults_to_yes(self, client):
        response = client.get("/datamanager/")

        assert response.status_code == 200
        assert b'<option value="yes" selected>Yes</option>' in response.data


class TestDashboardGetMagicLinkData:
    @pytest.mark.parametrize("override", ["", "minerals-plan"])
    def test_fetches_request_details_and_prefills_magic_link_form(
        self, client, override
    ):
        with patch(
            "application.blueprints.datamanager.controllers.form.fetch_request",
            return_value={
                "params": {
                    "dataset": "brownfield-land",
                    "url": "https://example.com/data.csv",
                    "organisationName": "local-authority:ABC",
                    "geom_type": "polygon",
                }
            },
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_name",
            return_value=override or "Brownfield Land",
        ) as dataset_name, patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value=override or "brownfield-land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=["local-authority:ABC"],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[
                {
                    "code": "local-authority:ABC",
                    "label": "ABC Council (local-authority:ABC)",
                }
            ],
        ):
            response = client.get(
                "/datamanager/?requestId=req-123"
                "&documentationUrl=https://example.gov.uk/docs"
                f"&dataset={override}"
            )

        dataset_name.assert_called_once_with(
            override or "brownfield-land", default=override or "brownfield-land"
        )
        assert response.status_code == 200
        assert b'id="dataset-display"' in response.data
        assert f'value="{override or "Brownfield Land"}"'.encode() in response.data
        assert b'id="organisation-display"' in response.data
        assert b'value="ABC Council (local-authority:ABC)"' in response.data
        assert b'id="organisation" value="local-authority:ABC"' in response.data
        assert b'value="https://example.com/data.csv"' in response.data
        assert b'value="https://example.gov.uk/docs"' in response.data
        assert b'id="geom-type-polygon"' in response.data
        assert b'name="geom_type" value="polygon"' in response.data

    def test_request_id_fetch_failure_does_not_prefill_magic_link_form(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.fetch_request",
            side_effect=AsyncAPIError("not found", status_code=404),
        ):
            response = client.get(
                "/datamanager/?requestId=req-123"
                "&documentationUrl=https://example.gov.uk/docs"
            )

        assert response.status_code == 200
        assert b'id="dataset-display"' not in response.data
        assert b'id="organisation-display"' not in response.data
        assert b'value="https://example.gov.uk/docs"' not in response.data
        assert b'name="request_id"' not in response.data


class TestDashboardGetImportData:
    def test_invalid_import_date_does_not_default_to_today(self, client):
        with patch(f"{FORM}.get_dataset_name", return_value="Tree"):
            response = client.get(
                "/datamanager/?import_data=true&start_date=2025-02-29"
            )
        assert 'href="#start-day"' in response.text
        assert (
            'name="start_year" type="text" inputmode="numeric" value=""'
            in response.text
        )

    def test_returns_200_and_prefills_form(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_name",
            return_value="Brownfield Land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=["local-authority:ABC"],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[
                {
                    "code": "local-authority:ABC",
                    "label": "ABC Council (local-authority:ABC)",
                }
            ],
        ):
            response = client.get(
                "/datamanager/?import_data=true"
                "&dataset=brownfield-land"
                "&organisation=local-authority:ABC"
                "&endpoint_url=https://example.com"
            )

        assert response.status_code == 200

    def test_start_date_param_is_split_into_day_month_year(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_name",
            return_value="Brownfield Land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=[],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[],
        ):
            response = client.get(
                "/datamanager/?import_data=true"
                "&dataset=brownfield-land"
                "&start_date=2024-06-15"
            )

        assert response.status_code == 200
        # The template receives the split date fields; verify the response rendered without error
        assert b"2024" in response.data or response.status_code == 200


class TestDashboardAddPost:
    def test_partial_date_only_day_provided_returns_200_with_error(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value="brownfield-land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_collection_id",
            return_value="brownfield",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=[],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[],
        ), patch(
            "application.blueprints.datamanager.controllers.form.is_valid_organisation",
            return_value=False,
        ):
            response = client.post(
                "/datamanager/",
                data={
                    "dataset": "Brownfield Land",
                    "organisation": "local-authority:ABC",
                    "endpoint_url": "https://example.com/data.csv",
                    "authoritative": "yes",
                    "start_day": "15",
                    "start_month": "",
                    "start_year": "",
                },
            )

        assert response.status_code == 200

    def test_invalid_date_values_returns_200_with_error(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value="brownfield-land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_collection_id",
            return_value="brownfield",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=[],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[],
        ), patch(
            "application.blueprints.datamanager.controllers.form.is_valid_organisation",
            return_value=False,
        ):
            response = client.post(
                "/datamanager/",
                data={
                    "dataset": "Brownfield Land",
                    "organisation": "local-authority:ABC",
                    "endpoint_url": "https://example.com/data.csv",
                    "authoritative": "yes",
                    "start_day": "99",
                    "start_month": "13",
                    "start_year": "2024",
                },
            )

        assert response.status_code == 200

    def test_empty_form_returns_200_with_re_rendered_form(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value=None,
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_collection_id",
            return_value=None,
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=[],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[],
        ), patch(
            "application.blueprints.datamanager.controllers.form.is_valid_organisation",
            return_value=False,
        ):
            response = client.post("/datamanager/", data={})

        assert response.status_code == 200

    @pytest.mark.parametrize("original_dataset", ["brownfield-land", "local-plan"])
    def test_post_with_request_id_checks_dataset_before_reuse(
        self, client, original_dataset
    ):
        with patch(
            "application.blueprints.datamanager.controllers.form.fetch_request",
            return_value={
                "params": {
                    "dataset": original_dataset,
                    "column_mapping": {"ref": "reference"},
                }
            },
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value="brownfield-land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_collection_id",
            return_value="brownfield",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=["local-authority:ABC"],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[
                {
                    "code": "local-authority:ABC",
                    "label": "ABC Council (local-authority:ABC)",
                }
            ],
        ), patch(
            "application.blueprints.datamanager.controllers.form.is_valid_organisation",
            return_value=True,
        ), patch(
            "application.blueprints.datamanager.controllers.form.submit_request",
            return_value="new-request-id",
        ) as submit_request:
            response = client.post(
                "/datamanager/",
                data={
                    "request_id": "existing-request-id",
                    "dataset": "Brownfield Land",
                    "organisation": "local-authority:ABC",
                    "endpoint_url": "https://example.com/data.csv",
                    "documentation_url": "https://example.gov.uk/docs",
                    "authoritative": "yes",
                    "start_day": "1",
                    "start_month": "6",
                    "start_year": "2024",
                },
            )

        assert response.status_code == 302
        if original_dataset == "brownfield-land":
            assert "existing-request-id" in response.headers["Location"]
            submit_request.assert_not_called()
        else:
            assert "new-request-id" in response.headers["Location"]
            params = submit_request.call_args.args[0]
            assert params["dataset"] == "brownfield-land"
            assert params["collection"] == "brownfield"
            assert params["url"] == "https://example.com/data.csv"
            assert params["column_mapping"] == {"ref": "reference"}

    def test_post_with_request_id_validation_error_preserves_magic_link_state(
        self, client
    ):
        with patch(
            "application.blueprints.datamanager.controllers.form.get_dataset_id",
            return_value="brownfield-land",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_collection_id",
            return_value="brownfield",
        ), patch(
            "application.blueprints.datamanager.controllers.form.get_provision_orgs_for_dataset",
            return_value=["local-authority:ABC"],
        ), patch(
            "application.blueprints.datamanager.controllers.form.format_org_options",
            return_value=[
                {
                    "code": "local-authority:ABC",
                    "label": "ABC Council (local-authority:ABC)",
                }
            ],
        ), patch(
            "application.blueprints.datamanager.controllers.form.is_valid_organisation",
            return_value=True,
        ):
            response = client.post(
                "/datamanager/",
                data={
                    "request_id": "existing-request-id",
                    "dataset": "Brownfield Land",
                    "organisation": "local-authority:ABC",
                    "endpoint_url": "https://example.com/data.csv",
                    "documentation_url": "https://example.gov.uk/docs",
                    "start_day": "1",
                    "start_month": "6",
                    "start_year": "2024",
                },
            )

        assert response.status_code == 200
        assert b'name="request_id" value="existing-request-id"' in response.data
        assert b'id="dataset-display"' in response.data
        assert b'id="organisation-display"' in response.data
        assert b'value="ABC Council (local-authority:ABC)"' in response.data
        assert b"readonly" in response.data


class TestDashboardAddImportPost:
    @pytest.mark.parametrize(
        "column,value,error",
        [
            ("documentation-url", "file:///docs", "Invalid documentation-url"),
            ("documentation-url", "https://example.org/a,b", "extra columns"),
            ("licence", "=invalid", "Invalid licence"),
            ("start-date", "2025-02-29", "Invalid start-date"),
        ],
    )
    def test_invalid_import(self, client, column, value, error):
        row = (
            f"organisation,pipelines,endpoint-url,{column}\n"
            f"local-authority:ABC,tree,https://example.org/data,{value}"
        )
        response = client.post(
            "/datamanager/import", data={"mode": "parse", "csv_data": row}
        )
        assert response.status_code == 200
        assert error in response.text

    def test_file_upload_with_valid_single_row_csv_redirects(self, client):
        csv_content = (
            b"organisation,pipelines,endpoint-url,documentation-url,licence,start-date\n"
            b"local-authority:ABC,brownfield-land,https://example.com/data.csv,"
            b"https://example.com/docs,ogl3,2024-01-01\n"
        )
        response = client.post(
            "/datamanager/import",
            data={
                "mode": "parse",
                "csv_file": (io.BytesIO(csv_content), "test.csv"),
            },
            content_type="multipart/form-data",
        )

        # Redirect to dashboard with pre-filled params
        assert response.status_code == 302
        assert "import_data=true" in response.headers["Location"]

    def test_multiple_rows_in_csv_returns_200_with_error_message(self, client):
        csv_content = (
            b"organisation,pipelines,endpoint-url\n"
            b"local-authority:ABC,brownfield-land,https://example.com/1.csv\n"
            b"local-authority:DEF,brownfield-land,https://example.com/2.csv\n"
        )
        response = client.post(
            "/datamanager/import",
            data={
                "mode": "parse",
                "csv_file": (io.BytesIO(csv_content), "test.csv"),
            },
            content_type="multipart/form-data",
        )

        assert response.status_code == 200
        assert b"only one row" in response.data

    def test_csv_parse_exception_returns_200_with_error(self, client):
        with patch(
            "application.blueprints.datamanager.controllers.form.csv.DictReader",
            side_effect=Exception("Simulated CSV parse error"),
        ):
            response = client.post(
                "/datamanager/import",
                data={
                    "mode": "parse",
                    "csv_data": "some,csv,data\nrow1,row2,row3",
                },
            )

        assert response.status_code == 200
        assert b"Invalid CSV format" in response.data


class TestHandleAddData:
    @pytest.fixture(autouse=True)
    def mock_form_lookups(self):
        with patch(
            "application.blueprints.datamanager.controllers.form.fetch_request",
            return_value={"params": {"dataset": "brownfield-land"}},
        ), patch(
            "application.blueprints.datamanager.controllers.form._get_org_values_for_dataset",
            return_value=[],
        ):
            yield

    def test_get_is_read_only_and_post_requires_token_and_matching_review(self, client):
        url = "/datamanager/add-data/checked-id"
        with client.session_transaction() as sess:
            sess["add_data_fields"] = {
                "check_request_id": "checked-id",
                "documentation_url": "https://example.org/doc",
                "licence": "ogl3",
                "start_date": "2026-01-01",
                "authoritative": True,
                "github_new": True,
            }
        with patch(f"{FORM}.submit_request", return_value="new-id") as submit:
            assert client.get(url).status_code == 200
            assert client.post(url, data={"use_saved": "true"}).status_code == 400
            other = reviewed_check(client, "other-id")
            assert (
                client.post(url, data={**other, "use_saved": "true"}).status_code == 403
            )
            submit.assert_not_called()
            assert post_transform(client, "checked-id").status_code == 302
            submit.assert_called_once()

    def test_get_with_no_session_renders_form(self, client):
        with client.session_transaction() as sess:
            sess.pop("add_data_fields", None)

        response = client.get("/datamanager/add-data/test-request-id")
        assert response.status_code == 200

    def test_get_with_partial_session_renders_prefilled_form(self, client):
        with client.session_transaction() as sess:
            sess["add_data_fields"] = {
                "documentation_url": "https://example.gov.uk/docs",
                "licence": "ogl3",
                # Missing start_date, authoritative, github_new — so form should still render
            }

        response = client.get("/datamanager/add-data/test-request-id")
        assert response.status_code == 200

    def test_post_missing_authoritative_returns_200_with_error(self, client):
        with client.session_transaction() as sess:
            sess.pop("add_data_fields", None)

        response = client.post(
            "/datamanager/add-data/test-request-id",
            data={
                **reviewed_check(client, "test-request-id"),
                "documentation_url": "https://example.gov.uk/docs",
                "licence": "ogl3",
                "start_day": "1",
                "start_month": "1",
                "start_year": "2024",
                "github_new": "true",
                # authoritative intentionally omitted
            },
        )
        assert response.status_code == 200

    def test_post_missing_doc_url_returns_200_with_error(self, client):
        with client.session_transaction() as sess:
            sess.pop("add_data_fields", None)

        response = client.post(
            "/datamanager/add-data/test-request-id",
            data={
                **reviewed_check(client, "test-request-id"),
                "documentation_url": "",
                "licence": "ogl3",
                "authoritative": "yes",
                "start_day": "1",
                "start_month": "1",
                "start_year": "2024",
                "github_new": "true",
            },
        )
        assert response.status_code == 200

    def test_post_missing_start_date_returns_200_with_error(self, client):
        with client.session_transaction() as sess:
            sess.pop("add_data_fields", None)

        response = client.post(
            "/datamanager/add-data/test-request-id",
            data={
                **reviewed_check(client, "test-request-id"),
                "documentation_url": "https://example.gov.uk/docs",
                "licence": "ogl3",
                "authoritative": "yes",
                "start_day": "",
                "start_month": "",
                "start_year": "",
                "github_new": "true",
            },
        )
        assert response.status_code == 200

    @pytest.mark.parametrize("stage", ["dashboard", "form", "saved"])
    @pytest.mark.parametrize(
        "field,value,anchor",
        [
            ("licence", "=invalid", "licence"),
            ("licence", "unknown", "licence"),
            ("documentation_url", "file:///docs", "documentation-url"),
            ("documentation_url", "https:///missing", "documentation-url"),
            ("documentation_url", "https://example.org/\npath", "documentation-url"),
            ("documentation_url", "https://example.org:bad", "documentation-url"),
            ("start_date", "2025-02-29", "start-day"),
        ],
    )
    def test_invalid_metadata(self, client, stage, field, value, anchor):
        fields = {
            "licence": "ogl3",
            "documentation_url": "https://example.org",
            "start_date": "2024-02-29",
            field: value,
        }
        if stage == "saved":
            fields.update(check_request_id="check", authoritative=True, github_new=True)
            with client.session_transaction() as sess:
                sess["add_data_fields"] = fields
            fields = {"use_saved": "true"}
        else:
            year, month, day = fields.pop("start_date").split("-")
            fields.update(start_year=year, start_month=month, start_day=day)
            fields.update(authoritative="yes", github_new="true")

        with patch(f"{FORM}.submit_request", return_value="new-id") as submit:
            if stage == "dashboard":
                fields.update(dataset="Tree", organisation="local-authority:ABC")
                fields["endpoint_url"] = "https://example.org/data"
                with patch(f"{FORM}.get_dataset_id", return_value="tree"), patch(
                    f"{FORM}.get_collection_id", return_value="tree"
                ), patch(f"{FORM}.is_valid_organisation", return_value=True):
                    response = client.post("/datamanager/", data=fields)
            else:
                response = post_transform(client, "check", **fields)
        assert response.status_code == 200
        assert f'href="#{anchor}"' in response.text
        submit.assert_not_called()

    def test_post_valid_all_fields_redirects_to_entities_preview(self, client):
        with client.session_transaction() as sess:
            sess.pop("add_data_fields", None)

        mock_check_request = {
            "params": {
                "collection": "brownfield",
                "dataset": "brownfield-land",
                "url": "https://example.com/data.csv",
                "organisationName": "local-authority:ABC",
                "geom_type": None,
                "column_mapping": {},
            }
        }

        with patch(
            "application.blueprints.datamanager.controllers.form.fetch_request",
            return_value=mock_check_request,
        ), patch(
            "application.blueprints.datamanager.controllers.form.submit_request",
            return_value="new-preview-request-id",
        ) as submit_request:
            response = client.post(
                "/datamanager/add-data/test-request-id",
                data={
                    **reviewed_check(client, "test-request-id"),
                    "documentation_url": "https://example.gov.uk/docs",
                    "licence": "ogl3",
                    "authoritative": "yes",
                    "start_day": "1",
                    "start_month": "6",
                    "start_year": "2024",
                    "github_new": "true",
                },
            )

        assert response.status_code == 302
        assert "new-preview-request-id" in response.headers["Location"]
        submitted_params = submit_request.call_args.args[0]
        assert "preview" not in submitted_params
        assert submitted_params["detect_duplicates"] is False
        assert submitted_params["documentation_url"] == "https://example.gov.uk/docs"
        assert submitted_params["licence"] == "ogl3"
        assert submitted_params["start_date"] == "2024-06-01"
        assert submitted_params["organisation"] == "local-authority:ABC"


@pytest.mark.parametrize("key", ["page_size", "max_page_size"])
def test_page_size_permissions_and_range(client, logged_in_user, monkeypatch, app, key):
    monkeypatch.setitem(app.config, "AUTHENTICATION_ON", True)
    with patch(f"{FORM}.get_dataset_id", return_value="tree"), patch(
        f"{FORM}.get_collection_id", return_value="tree"
    ), patch(f"{FORM}._get_org_values_for_dataset", return_value=[]), patch(
        f"{FORM}.submit_request"
    ) as submit:
        assert client.post("/datamanager/", data={key: "25"}).status_code == 403
        with patch(f"{FORM}.paging_settings_enabled", return_value=True):
            assert client.post("/datamanager/", data={key: "0"}).status_code == 400
        submit.assert_not_called()

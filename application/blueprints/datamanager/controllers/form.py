import csv
import logging
import re
from datetime import date
from io import StringIO
from urllib.parse import urlsplit

from flask import (
    abort,
    current_app,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)

from flask_wtf.csrf import ValidationError, validate_csrf

from .request_meta import record_branch_baseline, record_source_flow
from ..services.review import (
    paging_settings_enabled,
    permitted_parameters,
    require_review,
)
from ..services.async_api import (
    AsyncAPIError,
    fetch_request,
    submit_request,
)

from ..services.csv_import import read_upload
from ..services.dataset import (
    get_collection_id,
    get_dataset_id,
    get_dataset_name,
    search_datasets,
)
from ..services.organisation import (
    format_org_options,
    get_provision_orgs_for_dataset,
    is_valid_organisation,
)

logger = logging.getLogger(__name__)


def _valid_documentation_url(value):
    # urlsplit silently removes tabs and newlines.
    if not isinstance(value, str) or re.search(r'[\s\x00-\x1f\x7f\\<>"\x60]', value):
        return False
    try:
        url = urlsplit(value)
        url.port  # Validate the port if present.
        if url.scheme not in ("http", "https") or url.username is not None:
            return False
        return bool(url.hostname) and "%" not in url.hostname
    except ValueError:
        return False


def _validate_source_fields(doc_url, licence, start_date, *, required=False):
    errors = {}
    if (required or doc_url) and not _valid_documentation_url(doc_url):
        errors["documentation_url"] = True
    if (required or licence) and licence not in ("ogl3", "odc-by", "cc0"):
        errors["licence"] = True
    if (required or start_date) and not _parse_start_date(start_date):
        errors["start_date"] = True
    return errors


def _form_start_date(form, errors):
    day, month, year = (
        form.get(f"start_{part}", "").strip() for part in ("day", "month", "year")
    )
    if not (day or month or year):
        return None
    try:
        if not all(part.isdecimal() for part in (day, month, year)):
            raise ValueError
        return date(int(year), int(month), int(day)).isoformat()
    except (ValueError, OverflowError):
        errors["start_date"] = True
        return None


def _organisation_display_name(org_code: str, org_values: list) -> str:
    for org in org_values:
        if org.get("code") == org_code:
            return org.get("label", org_code)

    return org_code


def _get_org_values_for_dataset(dataset_id: str) -> list:
    try:
        org_codes = get_provision_orgs_for_dataset(dataset_id)
        return format_org_options(org_codes)
    except Exception as e:
        logger.warning(f"Failed to fetch organisations for {dataset_id}: {e}")
        return []


def _authoritative_organisation(form, org_values, errors, source_organisation):
    """An optional owner must be provisioned for the selected dataset."""
    if (form.get("authoritative") or "").strip().lower() != "no":
        form["authoritative_organisation"] = ""
        return None
    code = (form.get("authoritative_organisation") or "").strip()
    form["authoritative_organisation"] = code
    if code and code not in {org["code"] for org in org_values}:
        errors["authoritative_organisation"] = (
            "Select an authoritative organisation that can provide this dataset, or leave blank"
        )
    elif code and code == (source_organisation or "").strip():
        errors["authoritative_organisation"] = (
            "Select an authoritative organisation different from the source organisation, "
            "or leave blank"
        )
    return code or None


def handle_dashboard_get():
    form = {}
    start_date = None
    org_values = []
    dataset_input = ""
    request_id = ""

    # Autocomplete dataset names for UI suggestions
    if request.args.get("autocomplete"):
        query = request.args["autocomplete"]
        return jsonify(search_datasets(query))

    # Autocomplete all orgs provisioned against a dataset name (for UI suggestions)
    if request.args.get("get_orgs_for"):
        dataset_name = request.args["get_orgs_for"]
        dataset_id = get_dataset_id(dataset_name)
        if not dataset_id:
            return jsonify([])

        try:
            org_codes = get_provision_orgs_for_dataset(dataset_id)
            org_values = format_org_options(org_codes)
        except Exception as e:
            logger.error(f"Failed to fetch organisations: {e}")
            return jsonify([])
        return jsonify(org_values)

    # Pre-fill form from async request details when a request ID is provided.
    if request.args.get("import_data") != "true" and request.args.get("requestId"):
        request_id = request.args.get("requestId", "")
        request_params = {}
        try:
            request_params = fetch_request(request_id).get("params", {})
        except AsyncAPIError as e:
            logger.warning(f"Could not fetch request details for {request_id}: {e}")
            request_id = ""

        if request_params:
            dataset_param = request.args.get("dataset") or request_params.get(
                "dataset", ""
            )
            dataset_input = get_dataset_name(dataset_param, default=dataset_param)
            dataset_id = get_dataset_id(dataset_input) if dataset_input else ""

            org_value = request_params.get("organisationName", "")
            endpoint_url = request_params.get("url", "")
            doc_url = request.args.get("documentationUrl", "")
            geom_type = (request_params.get("geom_type") or "").strip()

            if dataset_id:
                org_values = _get_org_values_for_dataset(dataset_id)

            form = {
                "dataset": dataset_input,
                "organisation": org_value,
                "organisation_display_name": _organisation_display_name(
                    org_value, org_values
                ),
                "endpoint_url": endpoint_url,
                "documentation_url": doc_url,
                "geom_type": geom_type,
            }

    # Pre-fill form from imported CSV data if available
    elif request.args.get("import_data") == "true":
        csv_dataset_id = request.args.get("dataset", "")
        dataset_input = get_dataset_name(csv_dataset_id, default=csv_dataset_id)
        dataset_id = csv_dataset_id

        org_value = request.args.get("organisation", "")
        if dataset_id:
            org_values = _get_org_values_for_dataset(dataset_id)

        form = {
            "dataset": dataset_input,
            "organisation": org_value,
            "endpoint_url": request.args.get("endpoint_url", ""),
            "documentation_url": request.args.get("documentation_url", ""),
            "licence": request.args.get("licence", ""),
        }

        start_date = request.args.get("start_date", "")
        form.update(_parse_start_date(start_date))
        session.pop("import_csv_data", None)

    errors = _validate_source_fields(
        form.get("documentation_url"), form.get("licence"), start_date
    )
    if not start_date:
        today = date.today()
        form["start_day"] = str(today.day)
        form["start_month"] = str(today.month)
        form["start_year"] = str(today.year)

    return render_template(
        "datamanager/dashboard_add.html",
        dataset_input=dataset_input,
        org_values=org_values,
        form=form,
        errors=errors,
        is_admin=paging_settings_enabled(),
        request_id=request_id,
        is_magic_link_prefilled=bool(request_id),
    )


# Handle form submission in POST route, TODO: consider schema validation module for form here
def handle_dashboard_add():
    form = request.form.to_dict()
    errors = {}
    request_id = form.get("request_id", "").strip()

    # Set the the dataset id and collection id.
    dataset_input = form.get("dataset", "").strip()
    dataset_id = get_dataset_id(dataset_input)
    collection_id = get_collection_id(dataset_input)

    # Get list of orgs provisioned for this dataset in both code and display format.
    org_values = []
    if dataset_id:
        org_values = _get_org_values_for_dataset(dataset_id)

    submitted_org_code = form.get("organisation", "").strip()
    org_code_input = submitted_org_code
    endpoint_url = form.get("endpoint_url", "").strip()
    doc_url = form.get("documentation_url", "").strip()
    licence = (form.get("licence") or "ogl3").strip().lower()
    authoritative = form.get("authoritative", "").strip().lower() or None
    authoritative_organisation = _authoritative_organisation(
        form, org_values, errors, org_code_input
    )
    endpoint_parameters = {}
    for key in ("max_page_size", "page_size"):
        value = form.get(key, "").strip()
        if not value:
            continue
        if not paging_settings_enabled():
            abort(403, description="Only administrators can change paging settings.")
        size = request.form.get(key, type=int)
        if not value.isdecimal() or not size:
            abort(400, description="Page size must be a positive integer.")
        endpoint_parameters[key] = size

    start_date_str = _form_start_date(form, errors)
    errors.update(_validate_source_fields(doc_url, licence, start_date_str))

    org_warning = form.get("org_warning", "false") == "true"

    # Validate organisation input code
    org_code_input = org_code_input if is_valid_organisation(org_code_input) else None
    org_codes_set = {o["code"] for o in org_values} if org_values else set()

    # Core required fields - check for errors
    errors.update(
        {
            "dataset": not dataset_input,
            "organisation": (
                org_warning
                or (org_codes_set and org_code_input not in org_codes_set)
                or not org_code_input
            ),
            "endpoint_url": (
                not endpoint_url or not re.match(r"https?://[^\s]+", endpoint_url)
            ),
            "authoritative": authoritative not in ("yes", "no"),
        }
    )

    # Submit Data and set session with add data variables
    geom_type = form.get("geom_type", "").strip() or None

    if not any(errors.values()):
        column_mapping = {"WKT": "geometry"} if geom_type == "polygon" else {}
        payload = {
            "params": {
                "type": "check_url",
                "collection": collection_id,
                "dataset": dataset_id,
                "url": endpoint_url,
                "organisationName": org_code_input,
                "geom_type": geom_type,
                "column_mapping": column_mapping or None,
                "endpoint_parameters": endpoint_parameters or None,
            }
        }
        add_data_fields = {
            "documentation_url": doc_url,
            "licence": licence,
            "start_date": start_date_str,
            "column_mapping": {},
            "authoritative": authoritative == "yes",
            "authoritative_organisation": authoritative_organisation,
            "github_new": form.get("github_new", "true").strip() != "false",
            "endpoint_parameters": endpoint_parameters,
        }

        try:
            if request_id:
                original_params = fetch_request(request_id).get("params", {})
                if dataset_id != original_params.get("dataset"):
                    payload["params"]["column_mapping"] = {
                        **(original_params.get("column_mapping") or {}),
                        **column_mapping,
                    } or None
                    request_id = ""
            if request_id:
                logger.info(f"Reusing request ID: {request_id}")
            else:
                logger.info("Creating a new check request")
                request_id = submit_request(payload["params"])
            add_data_fields["check_request_id"] = request_id
            session["add_data_fields"] = add_data_fields
            return redirect(
                url_for(
                    "datamanager.check_results",
                    request_id=request_id,
                )
            )
        except AsyncAPIError as e:
            raise Exception(f"Check tool submission failed: {e.detail}") from e

    # Re-render form with errors
    if request_id:
        form["organisation_display_name"] = _organisation_display_name(
            submitted_org_code, org_values
        )

    return render_template(
        "datamanager/dashboard_add.html",
        dataset_input=dataset_input,
        org_values=org_values,
        form=form,
        errors=errors,
        is_admin=paging_settings_enabled(),
        is_magic_link_prefilled=bool(request_id),
        request_id=request_id,
    )


def handle_dashboard_add_import():
    """
    Handle import of endpoint configuration from CSV.
    User pastes CSV data, validates it, then redirects to dashboard with pre-filled form.
    """
    errors = {}
    csv_data = ""

    if request.method == "POST":
        mode = request.form.get("mode", "").strip()

        uploaded_file = request.files.get("csv_file")
        if uploaded_file and uploaded_file.filename:
            try:
                csv_data = read_upload(uploaded_file).strip()
            except (UnicodeError, OSError) as e:
                errors["csv_data"] = f"Could not read uploaded file: {str(e)}"
        else:
            csv_data = request.form.get("csv_data", "").strip()

        if mode == "parse" and not errors:
            try:
                reader = csv.DictReader(StringIO(csv_data), restval="")
                parsed_data = next(reader, None)

                if parsed_data is None:
                    errors["csv_data"] = "No data found in CSV"
                elif None in parsed_data:
                    errors["csv_data"] = (
                        "CSV has extra columns. Quote fields with commas."
                    )
                elif next(reader, None) is not None:
                    errors["csv_data"] = "CSV should contain only one row of data"
                else:
                    required_fields = ["organisation", "pipelines", "endpoint-url"]
                    missing = [
                        f for f in required_fields if not parsed_data.get(f, "").strip()
                    ]
                    if missing:
                        errors["csv_data"] = (
                            f"Missing required fields: {', '.join(missing)}"
                        )

                    doc_url = parsed_data.get("documentation-url", "").strip()
                    licence = parsed_data.get("licence", "").strip().lower()
                    start_date = parsed_data.get("start-date", "").strip()
                    invalid = _validate_source_fields(doc_url, licence, start_date)
                    if invalid and not errors:
                        columns = ", ".join(key.replace("_", "-") for key in invalid)
                        errors["csv_data"] = f"Invalid {columns} in CSV"
                    if not errors:
                        return redirect(
                            url_for(
                                "datamanager.dashboard_get",
                                import_data="true",
                                dataset=parsed_data.get("pipelines", ""),
                                organisation=parsed_data.get("organisation", ""),
                                endpoint_url=parsed_data.get("endpoint-url", ""),
                                documentation_url=doc_url,
                                start_date=start_date,
                                plugin=parsed_data.get("plugin", ""),
                                licence=licence,
                            )
                        )

            except Exception as e:
                errors["csv_data"] = f"Invalid CSV format: {str(e)}"

    return render_template(
        "datamanager/dashboard_add_import.html", csv_data=csv_data, errors=errors
    )


def _submit_add_data_preview(request_id, add_data_fields):
    """Submit an add_data async request and redirect to check-transform."""
    check_req = fetch_request(request_id)
    check_params = check_req.get("params", {})

    form = {
        **add_data_fields,
        **_parse_start_date(add_data_fields.get("start_date")),
        "authoritative": "yes" if add_data_fields["authoritative"] else "no",
        "github_new": "true" if add_data_fields.get("github_new", True) else "false",
    }
    errors = _validate_source_fields(
        add_data_fields["documentation_url"],
        add_data_fields["licence"],
        add_data_fields["start_date"],
        required=True,
    )
    org_values = (
        _get_org_values_for_dataset(check_params.get("dataset", ""))
        if add_data_fields.get("authoritative_organisation")
        else []
    )
    owner = _authoritative_organisation(
        form, org_values, errors, check_params.get("organisationName")
    )
    if errors:
        return render_template(
            "datamanager/add-data.html",
            request_id=request_id,
            form=form,
            errors=errors,
            org_values=org_values,
        )

    params = {
        "type": "add_data",
        "detect_duplicates": False,
        "collection": check_params.get("collection"),
        "dataset": check_params.get("dataset"),
        "url": check_params.get("url"),
        "organisationName": check_params.get("organisationName"),
        "organisation": check_params.get("organisationName"),
        "column_mapping": check_params.get("column_mapping", {}),
        "documentation_url": add_data_fields["documentation_url"],
        "licence": add_data_fields["licence"],
        "start_date": add_data_fields["start_date"],
        "authoritative": add_data_fields["authoritative"],
        "authoritative_organisation": owner,
        "geom_type": check_params.get("geom_type"),
        "github_branch": (
            current_app.config.get("CONFIG_REPO_BRANCH") or None
            if not add_data_fields.get("github_new", True)
            else None
        ),
        "endpoint_parameters": permitted_parameters(
            check_params.get("endpoint_parameters")
        )
        or None,
    }

    preview_id = submit_request(params)
    record_source_flow(preview_id, "add_data")
    record_branch_baseline(
        preview_id, params["github_branch"], check_request_id=request_id
    )
    return redirect(url_for("datamanager.check_transform", request_id=preview_id))


def _has_all_add_data_fields(add_data_fields):
    """Check whether all required add_data fields are present in session."""
    return (
        add_data_fields.get("documentation_url")
        and add_data_fields.get("licence")
        and add_data_fields.get("start_date")
        and add_data_fields.get("authoritative") is not None
        and add_data_fields.get("github_new") is not None
    )


def _parse_start_date(start_date_str):
    """Split an ISO date string into start_day, start_month, start_year form fields."""
    if not start_date_str:
        return {}
    try:
        d = date.fromisoformat(start_date_str)
        if d.isoformat() != start_date_str:
            return {}
        return {
            "start_day": str(d.day),
            "start_month": str(d.month),
            "start_year": str(d.year),
        }
    except (ValueError, TypeError):
        return {}


def handle_add_data(request_id):
    """GET always displays the form. Only a reviewed POST can start a transform."""
    add_data_fields = session.get("add_data_fields", {})
    if add_data_fields.get("check_request_id") != request_id:
        add_data_fields = {}

    use_saved = False
    if request.method == "POST":
        try:
            validate_csrf(request.form.get("csrf_token"))
        except ValidationError:
            abort(400, description="Refresh the page and try again.")
        require_review("check", request_id)
        use_saved = request.form.get("use_saved") == "true"
        if use_saved and _has_all_add_data_fields(add_data_fields):
            return _submit_add_data_preview(request_id, add_data_fields)

    check_params = fetch_request(request_id).get("params", {})
    org_values = _get_org_values_for_dataset(check_params.get("dataset", ""))

    # GET — show the form pre-filled with whatever we have
    if request.method == "GET" or use_saved:
        return render_template(
            "datamanager/add-data.html",
            request_id=request_id,
            org_values=org_values,
            form={
                "documentation_url": add_data_fields.get("documentation_url", ""),
                "licence": add_data_fields.get("licence", ""),
                "authoritative": add_data_fields.get("authoritative"),
                "authoritative_organisation": add_data_fields.get(
                    "authoritative_organisation", ""
                ),
                "github_new": (
                    "false" if add_data_fields.get("github_new") is False else "true"
                ),
                **(_parse_start_date(add_data_fields.get("start_date"))),
            },
        )

    # POST — validate the form submission
    form = request.form.to_dict()
    doc_url = form.get("documentation_url", "").strip()
    licence = form.get("licence", "").strip().lower()
    authoritative = form.get("authoritative", "").strip().lower() or None
    github_new_raw = form.get("github_new", "").strip()

    errors = {}
    start_date = _form_start_date(form, errors)
    errors.update(_validate_source_fields(doc_url, licence, start_date, required=True))
    authoritative_organisation = _authoritative_organisation(
        form, org_values, errors, check_params.get("organisationName")
    )
    if authoritative not in ("yes", "no"):
        errors["authoritative"] = True
    if github_new_raw not in ("true", "false"):
        errors["github_new"] = True

    if errors:
        return render_template(
            "datamanager/add-data.html",
            request_id=request_id,
            form=form,
            errors=errors,
            org_values=org_values,
        )

    # Save to session and submit
    add_data_fields = {
        "check_request_id": request_id,
        "documentation_url": doc_url,
        "licence": licence,
        "start_date": start_date,
        "column_mapping": session.get("add_data_fields", {}).get("column_mapping", {}),
        "authoritative": authoritative == "yes",
        "authoritative_organisation": authoritative_organisation,
        "github_new": github_new_raw != "false",
    }
    session["add_data_fields"] = add_data_fields

    return _submit_add_data_preview(request_id, add_data_fields)

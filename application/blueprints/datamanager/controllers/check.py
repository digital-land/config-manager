import json
import logging
from datetime import datetime

from flask import redirect, render_template, request, session, url_for
from shapely import wkt
from shapely.geometry import mapping

from . import ControllerError
from .transform import _point_feature, fetch_boundary_geojson
from ..services.review import permitted_parameters, record_review
from ..services.async_api import (
    AsyncAPIError,
    ResponseDetailsIncomplete,
    fetch_request,
    fetch_response_details,
    is_processing,
    submit_request,
)
from ..services.dataset import (
    get_dataset_name,
)
from ..services.dataset_field import (
    get_field_names_for_dataset,
)
from ..services.organisation import (
    get_organisation_name,
)
from ..utils import (
    build_check_tables,
)
from ..utils.configure import (
    build_column_mapping_rows,
)

logger = logging.getLogger(__name__)

_ROWS_PER_PAGE = 500

# Task severities match the Check tool.
_BLOCKING_SEVERITY = "critical"
_NON_BLOCKING_SEVERITY = "error"


def _assign_column_mapping(column_mapping, col_name, field_name):
    for existing_col, existing_field in list(column_mapping.items()):
        if existing_col != col_name and existing_field == field_name:
            del column_mapping[existing_col]
    column_mapping[col_name] = field_name


def _task_details(item):
    """Parse the JSON `details` string on a task-log entry, or None if unusable."""
    details = item.get("details")
    if not isinstance(details, str) or not details:
        return None
    try:
        parsed = json.loads(details)
    except (json.JSONDecodeError, TypeError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _missing_column_tasks(task_log):
    """Missing mandatory columns, from column-field task-log entries.

    These always block adding data, whether or not the pipeline generated a
    summary for them.
    """
    tasks = []
    for item in task_log:
        if not isinstance(item, dict):
            continue
        if item.get("task-source") != "column-field":
            continue
        details = _task_details(item) or {}
        field = details.get("field")
        summary = item.get("summary")
        if not summary:
            if not field:
                continue
            summary = f"{field} column is missing"
        tasks.append(summary)
    return tasks


def _issue_tasks(task_log):
    """Issues from the task log, aggregated by issue type and field.

    Internal issues are dropped. Critical issues block progress, while error
    issues need improving but allow submission. Returns (severity, summary) tuples.
    """
    aggregated = {}
    for item in task_log:
        if not isinstance(item, dict):
            continue
        if item.get("task-source") != "issue":
            continue
        if item.get("responsibility") == "internal":
            continue

        details = _task_details(item)
        if not details:
            continue
        issue_type = details.get("issue_type")
        field = details.get("field")
        if not issue_type or not field:
            continue

        severity = item.get("severity")
        if severity not in (_BLOCKING_SEVERITY, _NON_BLOCKING_SEVERITY):
            continue

        count = details.get("count") or 1
        key = (issue_type, field)
        existing = aggregated.get(key)
        if existing:
            existing["count"] += count
            if severity == _BLOCKING_SEVERITY:
                existing["severity"] = severity
        else:
            aggregated[key] = {
                "issue_type": issue_type,
                "field": field,
                "severity": severity,
                "count": count,
                "summary": item.get("summary"),
            }

    tasks = []
    for task in aggregated.values():
        summary = task["summary"]
        if not summary:
            plural = "s" if task["count"] > 1 else ""
            summary = (
                f"{task['count']} issue{plural} of type "
                f"{task['issue_type']} in {task['field']}"
            )
        tasks.append((task["severity"], summary))
    return tasks


def handle_check_results(request_id, result):
    record_review("check", request_id, False)
    # Extract org code
    organisation_code = result.get("params", {}).get("organisationName")
    dataset_id = result.get("params", {}).get("dataset")
    if not organisation_code:
        raise ControllerError("Organisation code missing from result params")

    result["params"]["organisation_display"] = get_organisation_name(organisation_code)
    result["params"]["dataset_display"] = get_dataset_name(
        dataset_id, default=dataset_id
    )

    # Format date checked
    raw_date = result.get("modified") or result.get("created") or ""
    try:
        dt = datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
        result["date_checked"] = dt.strftime("%-d %B %Y at %H:%M")
    except (ValueError, AttributeError):
        result["date_checked"] = raw_date

    add_data_fields = session.get("add_data_fields", {})
    authoritative_organisation = (
        add_data_fields.get("authoritative_organisation")
        if add_data_fields.get("authoritative") is False
        and add_data_fields.get("check_request_id") == request_id
        else None
    )
    authoritative_organisation_display = (
        get_organisation_name(authoritative_organisation)
        if authoritative_organisation
        else None
    )

    try:
        processing = is_processing(result)
    except AsyncAPIError as e:
        raise ControllerError(str(e)) from e

    if processing:
        return render_template(
            "datamanager/check-results-loading.html",
            result=result,
            authoritative_organisation=authoritative_organisation,
            authoritative_organisation_display=authoritative_organisation_display,
        )

    # Check async error
    response_data = result.get("response")
    if not response_data or response_data.get("data") is None:
        error_msg = "No data returned from check"
        if response_data and response_data.get("error"):
            error_msg = response_data.get("error").get("errMsg", error_msg)
        raise ControllerError(error_msg)

    page_number = max(1, int(request.args.get("page_number", 1)))
    start_offset = (page_number - 1) * _ROWS_PER_PAGE
    details_incomplete = False
    try:
        resp_details, total_entries = fetch_response_details(
            request_id,
            start_offset=start_offset,
            max_rows=_ROWS_PER_PAGE,
        )
    except ResponseDetailsIncomplete as e:
        logger.error("Response details incomplete for %s: %s", request_id, e)
        resp_details = e.partial
        total_entries = None
        details_incomplete = True

    has_next_page = len(resp_details) >= _ROWS_PER_PAGE
    page_start = start_offset + 1
    page_end = start_offset + len(resp_details)

    # Geometry mapping creation
    geometries = []
    geometry_points = []
    for row in resp_details:
        converted_row = row.get("converted_row") or {}
        transformed_row = row.get("transformed_row") or []

        geometry_entry = None
        point_entry = None
        if isinstance(transformed_row, list):
            geometry_entry = next(
                (
                    item
                    for item in transformed_row
                    if isinstance(item, dict)
                    and (
                        item.get("field") == "geometry" or item.get("field") == "point"
                    )
                ),
                None,
            )
            point_entry = next(
                (
                    item
                    for item in transformed_row
                    if isinstance(item, dict) and item.get("field") == "point"
                ),
                None,
            )
        if geometry_entry and geometry_entry.get("value"):
            try:
                shapely_geom = wkt.loads(geometry_entry["value"])
                geom = mapping(shapely_geom)
                properties = {
                    "entity": str(row.get("entity", "")),
                    "reference": converted_row.get("reference")
                    or converted_row.get("Reference")
                    or f"Entry {row.get('entry_number')}",
                    "name": converted_row.get("name", ""),
                }
                geometries.append(
                    {
                        "type": "Feature",
                        "geometry": geom,
                        "properties": properties,
                    }
                )
                geometry_points.append(
                    _point_feature(
                        shapely_geom, (point_entry or {}).get("value"), properties
                    )
                )
            except Exception as e:
                logger.warning(
                    f"Error parsing geometry for entry {row.get('entry_number')}: {e}"
                )
                continue

    # Generate boundary GeoJSON for the LPA (shared, timed helper)
    boundary_geojson_url = fetch_boundary_geojson(organisation_code)

    # Error summary parsing from overall response
    data = (result.get("response") or {}).get("data") or {}
    task_log = data.get("task-log", []) or []
    column_mapping = data.get("column-mapping", []) or []

    # Build converted, transformed and issue log tables.
    # column-mapping has the same {field, column} shape that build_check_tables needs.
    (
        converted_table,
        transformed_table,
        issue_log_table,
        spec_fields,
    ) = build_check_tables(column_mapping, resp_details)

    # Build column mapping rows for inline configure UI
    unmapped_columns = converted_table.get("unmapped_columns", set())
    # Merge spec fields with all dataset fields so the mapping dropdown includes
    # fields that aren't present in this check's column-mapping
    spec_fields = (spec_fields | set(get_field_names_for_dataset(dataset_id))) - {
        "IGNORE"
    }
    user_column_mapping = result.get("params", {}).get("column_mapping") or {}
    mapping_rows = build_column_mapping_rows(
        column_mapping, unmapped_columns, user_column_mapping, spec_fields
    )

    # must_fix: missing columns, plus issues whose severity level is
    #           blocking (critical) - these stop data being added
    # should_fix: issues at the non-blocking level (severity=error) - these don't
    #             stop data being added, but should be fixed
    # passed_checks: every field that column-mapping confirms is present
    issue_tasks = _issue_tasks(task_log)
    must_fix = _missing_column_tasks(task_log) + [
        summary for severity, summary in issue_tasks if severity == _BLOCKING_SEVERITY
    ]
    should_fix = [
        summary
        for severity, summary in issue_tasks
        if severity == _NON_BLOCKING_SEVERITY
    ]
    passed_checks = [
        f"Column mapped: {entry['field']}"
        for entry in column_mapping
        if entry.get("field")
        and entry.get("column")
        and entry.get("field") != "IGNORE"
        and entry.get("column") != "IGNORE"
    ]
    allow_add_data = len(must_fix) == 0 and not details_incomplete

    can_override = False
    if not allow_add_data:
        can_override = bool((session.get("user") or {}).get("is_admin"))

    record_review("check", request_id, allow_add_data or can_override)
    return render_template(
        "datamanager/check-results.html",
        result=result,
        authoritative_organisation=authoritative_organisation,
        authoritative_organisation_display=authoritative_organisation_display,
        geometries=geometries,
        geometry_points=geometry_points,
        must_fix=must_fix,
        should_fix=should_fix,
        passed_checks=passed_checks,
        allow_add_data=allow_add_data,
        can_override=can_override,
        converted_table=converted_table,
        transformed_table=transformed_table,
        issue_log_table=issue_log_table,
        boundary_geojson_url=boundary_geojson_url,
        details_incomplete=details_incomplete,
        request_id=request_id,
        mapping_rows=mapping_rows,
        spec_fields=sorted(spec_fields),
        page_number=page_number,
        has_next_page=has_next_page,
        page_start=page_start,
        page_end=page_end,
        total_entries=total_entries,
    )


def handle_check_resubmit(request_id):
    """Re-run a check with updated pipeline configuration.

    Reads the original request params and merges in any user-submitted
    pipeline config (currently column mappings). Submits a new check
    and redirects to the results page.
    """
    try:
        req = fetch_request(request_id)
    except AsyncAPIError:
        return (
            render_template(
                "datamanager/error.html", message="Original request not found"
            ),
            404,
        )

    params = req.get("params", {}) or {}

    # Start from any mappings already stored on this request, then merge new ones on top
    column_mapping = dict(params.get("column_mapping") or {})
    form = request.form.to_dict()

    for key, value in form.items():
        if key.startswith("field_map[") and key.endswith("]"):
            field_name = key[10:-1]
            col_name = value.strip()
            if field_name and col_name:
                _assign_column_mapping(column_mapping, col_name, field_name)

    for key, value in form.items():
        if key.startswith("map[") and key.endswith("]"):
            col_name = key[4:-1]
            field_value = value.strip()
            if field_value:
                _assign_column_mapping(column_mapping, col_name, field_value)

    # Remove any mappings the user has chosen to unmap
    for key, value in form.items():
        if key.startswith("unmap[") and key.endswith("]") and value == "yes":
            col_name = key[6:-1]
            column_mapping.pop(col_name, None)
        if key.startswith("ignore[") and key.endswith("]") and value == "yes":
            col_name = key[7:-1]
            column_mapping[col_name] = "IGNORE"

    # Submit new check with updated config
    payload_params = {
        "type": "check_url",
        "collection": params.get("collection"),
        "dataset": params.get("dataset"),
        "url": params.get("url"),
        "column_mapping": column_mapping or None,
        "geom_type": params.get("geom_type"),
        "organisationName": params.get("organisationName"),
        "endpoint_parameters": permitted_parameters(params.get("endpoint_parameters")),
    }

    try:
        new_id = submit_request(payload_params)
        add_data_fields = session.get("add_data_fields", {})
        if add_data_fields.get("check_request_id") == request_id:
            session["add_data_fields"] = {
                **add_data_fields,
                "check_request_id": new_id,
            }
        return redirect(url_for("datamanager.check_results", request_id=new_id))
    except AsyncAPIError as e:
        return render_template(
            "datamanager/error.html",
            message=f"Re-check submission failed: {e.detail}",
        )

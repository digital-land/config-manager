"""Server-side checks shared by endpoint selection, preview and confirmation."""

import hmac
import json

from flask import current_app

from application.utils import compute_hash

from . import ControllerError
from ..services.endpoint import get_endpoint_info_for_hashes


def assessment_branch(request_id, req):
    response = req.get("response") or {}
    params = req.get("params") or {}
    if (
        req.get("id") != request_id
        or req.get("type") != "add_data"
        or req.get("status") != "COMPLETE"
        or response.get("error")
        or not isinstance(response.get("data"), dict)
        or not params.get("collection")
    ):
        raise ControllerError("A completed Add Data assessment is required.")
    branch = params.get("github_branch") or None
    if branch and branch != current_app.config.get("CONFIG_REPO_BRANCH"):
        raise ControllerError(
            "The assessed branch is no longer configured. Run the assessment again."
        )
    return branch


def endpoint_state(req):
    """Return the eligible hashes and their current retirement state."""
    summary = req["response"]["data"].get("source-summary") or {}
    endpoints = summary.get("existing_endpoint_for_organisation_dataset") or []
    if isinstance(endpoints, str):
        endpoints = [endpoints]
    url = (req.get("params") or {}).get("url")
    if not url:
        raise ControllerError("The assessed endpoint could not be verified.")
    current = compute_hash(url)
    eligible = list(dict.fromkeys(h for h in endpoints if h != current))
    if any(
        not isinstance(h, str) or not h or "," in h or h.strip() != h for h in eligible
    ):
        raise ControllerError("Invalid endpoint identifier.")
    info = get_endpoint_info_for_hashes(eligible)
    if any(h not in info for h in eligible):
        raise ControllerError(
            "Could not verify endpoint status. Reload the comparison."
        )
    return {h: bool(info[h].get("end_date")) for h in eligible}


def endpoint_changes(req, form):
    state = endpoint_state(req)
    current = compute_hash(req["params"]["url"])
    checked = set(form.getlist("retire_endpoints")) - {current}
    presented = set(form.getlist("presented_endpoints")) - {current}
    retired = {h for h in state if state[h]}
    if (
        presented != state.keys()
        or not checked <= presented
        or set(form.getlist("currently_retired")) != retired
    ):
        raise ControllerError("The endpoint list has changed. Reload the comparison.")
    return (
        [h for h in state if h in checked and not state[h]],
        [h for h in state if h not in checked and state[h]],
    )


def validated_selection(req, meta):
    if not meta:
        return [], []
    try:
        retire = json.loads(meta.endpoints_to_retire or "[]")
        restore = json.loads(meta.endpoints_to_unretire or "[]")
        if not isinstance(retire, list) or not isinstance(restore, list):
            raise ValueError
        if retire or restore:
            state = endpoint_state(req)
            if (
                any(state.get(h) is not False for h in retire)
                or any(state.get(h) is not True for h in restore)
                or len(set(retire + restore)) != len(retire + restore)
            ):
                raise ValueError
    except (TypeError, ValueError):
        raise ControllerError(
            "The endpoint selection is stale. Review the comparison again."
        )
    return retire, restore


def selection_signature(request_id, retire, restore):
    """Bind each preview form to its changes, even across tabs in one session."""
    if not retire and not restore:
        return ""
    payload = json.dumps([request_id, retire, restore]).encode()
    return hmac.digest(current_app.secret_key.encode(), payload, "sha256").hex()

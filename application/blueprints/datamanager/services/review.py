"""Enforce review decisions for each request in the signed session."""

from flask import abort, current_app, session


def record_review(stage, request_id, allowed):
    key = f"reviewed_{stage}"
    reviewed = [item for item in session.get(key, []) if item != request_id]
    if allowed:
        reviewed.append(request_id)
    # Bound the size of the signed session cookie.
    session[key] = reviewed[-8:]


def has_review(stage, request_id):
    return request_id in session.get(f"reviewed_{stage}", [])


def require_review(stage, request_id):
    if not has_review(stage, request_id):
        abort(
            403, description="Review the results and resolve any blocking issues first."
        )


def paging_settings_enabled():
    user = session.get("user")
    if user is None:
        return not current_app.config.get("AUTHENTICATION_ON", True)
    return bool(user.get("is_admin"))


def permitted_parameters(parameters):
    if not isinstance(parameters, dict) or paging_settings_enabled():
        return parameters
    return {
        k: v for k, v in parameters.items() if k not in ("page_size", "max_page_size")
    } or None

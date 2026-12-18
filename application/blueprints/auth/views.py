import json
import logging
import re
import time
from urllib.parse import urlsplit

import jwt
import requests
import sentry_sdk
from authlib.common.errors import AuthlibBaseError
from flask import (
    Blueprint,
    abort,
    current_app,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from flask_wtf.csrf import ValidationError, validate_csrf
from is_safe_url import is_safe_url
from joserfc.errors import JoseError

from application.blueprints.auth.auth_token import current_user

auth_bp = Blueprint("auth", __name__, url_prefix="/auth")
logger = logging.getLogger(__name__)


def _client():
    return current_app.extensions["authlib.integrations.flask_client"].internal_access


def _is_gov_uk_email(email):
    return isinstance(email, str) and bool(
        re.fullmatch(
            r"[^\s@]+@(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)*gov\.uk",
            email,
            re.IGNORECASE,
        )
    )


@auth_bp.before_app_request
def validate_login_session():
    if current_app.config.get("AUTHENTICATION_ON", True) and "user" in session:
        if current_user() is None:
            # Also discard the previous user's in-progress journey on expiry/migration.
            session.clear()
        else:
            session["user"]["is_admin"] = False


@auth_bp.after_app_request
def prevent_authenticated_caching(response):
    if "user" in session or request.blueprint == "auth":
        response.headers["Cache-Control"] = "no-store"
    return response


def _failure(message, status):
    session.clear()
    return render_template("datamanager/error.html", message=message), status


@auth_bp.get("/login")
def login():
    if not all(
        current_app.config.get(name)
        for name in (
            "INTERNAL_ACCESS_CLIENT_ID",
            "INTERNAL_ACCESS_CLIENT_SECRET",
            "INTERNAL_ACCESS_CALLBACK_URL",
        )
    ):
        return _failure("Sign-in is not configured.", 503)
    next_url = _make_next_url_safe(request.args.get("next"))
    session.clear()
    session["next"] = next_url
    session["oidc_started_at"] = time.time()
    try:
        return _client().authorize_redirect(
            current_app.config["INTERNAL_ACCESS_CALLBACK_URL"]
        )
    except (requests.RequestException, AuthlibBaseError, ValueError):
        logger.warning("Internal Access login is unavailable")
        return _failure("Sign-in is currently unavailable. Try again later.", 503)


@auth_bp.get("/authorize")
def authorize():
    next_url = _make_next_url_safe(session.get("next"))
    started_at = session.get("oidc_started_at", 0)
    if not started_at or time.time() - started_at > 600:
        return _failure("Your sign-in has expired. Start again.", 400)
    try:
        token = _client().authorize_access_token(
            claims_options={
                "iss": {
                    "essential": True,
                    "value": current_app.config["INTERNAL_ACCESS_ISSUER"],
                }
            },
            leeway=0,
        )
        claims = token.get("userinfo")
        if not token.get("id_token") or not claims or not claims.get("sub"):
            return _failure("Sign-in could not be verified. Start again.", 400)
        profile = _client().userinfo(token=token)
        if profile.get("sub") != claims["sub"]:
            return _failure("Sign-in could not be verified. Start again.", 400)
    except requests.RequestException:
        logger.warning("Internal Access callback is unavailable")
        return _failure("Sign-in is currently unavailable. Try again later.", 503)
    except (AuthlibBaseError, JoseError, ValueError):
        logger.warning("Internal Access sign-in was rejected")
        return _failure("Sign-in could not be verified. Start again.", 400)

    email = profile.get("email")
    if profile.get("email_verified") is not True or not _is_gov_uk_email(email):
        return _failure("Sign in with a verified gov.uk email address.", 403)

    session.clear()
    session.permanent = True
    session["user"] = {
        "id": claims["sub"],
        "login": email,
        "email": email,
        "name": profile.get("name") or email,
        "is_admin": False,
        "auth_provider": "internal-access",
        "expires_at": int(time.time()) + 8 * 60 * 60,
    }
    return redirect(next_url)


@auth_bp.get("/logout")
def logout():
    # A link on another site must not end the shared Internal Access session.
    if request.headers.get("Sec-Fetch-Site") in {"cross-site", "same-site"}:
        return redirect(url_for("base.index"))

    session.clear()
    if not current_app.config["AUTHENTICATION_ON"]:
        return redirect(url_for("base.index"))

    try:
        client = _client()
        logout_url = client.create_logout_url(client_id=client.client_id)["url"]
        endpoint = urlsplit(logout_url)
        issuer = urlsplit(current_app.config["INTERNAL_ACCESS_ISSUER"])
        if endpoint.scheme != "https" or endpoint.netloc != issuer.netloc:
            raise ValueError("Unexpected Internal Access logout endpoint")
        return redirect(logout_url)
    except (
        requests.RequestException,
        AuthlibBaseError,
        RuntimeError,
        ValueError,
        TypeError,
    ):
        logger.warning("Internal Access sign-out is unavailable")
        return render_template("auth/logout-unavailable.html"), 503


def _use_test_credentials(event, hint):
    # Run the normal Sentry filters on recognisable, non-replayable values.
    headers = event.get("request", {}).get("headers", {})
    for name in headers:
        if name.lower().startswith("x-amzn-oidc-"):
            headers[name] = "test-" + name.lower()
    return event


def _claim_preview(key, value):
    """Show the shape of a claim without copying personal data into Sentry."""
    if value is None or isinstance(value, bool):
        return json.dumps(value)
    if isinstance(value, list):
        return "[…]"
    if isinstance(value, dict):
        return "{…}"
    if key == "email_verified" and value in (0, 1, "true", "false", "0", "1"):
        return json.dumps(value)

    text = str(value)
    masked = re.sub(r"[^\d@._ -]", "x", text[:64])
    masked = re.sub(r"\d", "#", masked)
    if len(text) > 64:
        masked += "…"
    elif key == "email" and _is_gov_uk_email(value):
        masked = masked.removesuffix("xxx.xx") + "gov.uk"
    return f'"{masked}"' if isinstance(value, str) else masked


def _alb_diagnostics():
    # The existing Manage session authorises this page. Never trust this JWT
    # for authentication or pass the decoded profile to a template or logger.
    token = request.headers.get("x-amzn-oidc-data")
    if not token:
        return {}, {"status": "missing"}
    try:
        decoded = jwt.decode_complete(token, options={"verify_signature": False})
    except jwt.PyJWTError:
        return {}, {"status": "malformed"}

    header = decoded["header"]
    metadata = {
        key: header[key]
        for key in ("alg", "kid", "signer", "iss", "client", "exp")
        if isinstance(header.get(key), (str, int))
    }
    claims = decoded["payload"]
    json_types = {
        str: "string",
        bool: "boolean",
        int: "number",
        float: "number",
        list: "array",
        dict: "object",
        type(None): "null",
    }
    subject = claims.get("sub")
    fields = ("sub", "email", "email_verified", "name")
    return metadata, {
        "status": "decoded",
        "types": {
            key: json_types[type(claims[key])] if key in claims else "missing"
            for key in fields
        },
        "previews": {
            key: _claim_preview(key, claims[key]) for key in fields if key in claims
        },
        "checks": {
            "sub": isinstance(subject, str) and bool(subject.strip()),
            "email": _is_gov_uk_email(claims.get("email")),
            "email_verified": claims.get("email_verified") is True,
        },
    }


@auth_bp.route("/sentry-test", methods=["GET", "POST", "OPTIONS"])
def sentry_test():
    if sentry_sdk.is_initialized():
        sentry_sdk.get_isolation_scope().add_event_processor(_use_test_credentials)
    config = current_app.config
    if (
        config["ENVIRONMENT"] != "development"
        or not config["AUTHENTICATION_ON"]
        or not current_user()
    ):
        abort(404)
    metadata, payload = _alb_diagnostics()
    if request.method != "POST":
        return render_template("auth/sentry-test.html", payload=payload)

    try:
        validate_csrf(request.form.get("csrf_token"))
    except ValidationError:
        abort(400)
    if not sentry_sdk.is_initialized():
        return "Sentry is not enabled.", 503

    logger.error(
        "Manage development Sentry test",
        extra={
            "unverified_alb_header": metadata,
            "unverified_alb_payload": payload,
            "oidc_data_present": "x-amzn-oidc-data" in request.headers,
            "oidc_identity_present": "x-amzn-oidc-identity" in request.headers,
            "oidc_access_token_present": "x-amzn-oidc-accesstoken" in request.headers,
        },
    )
    event_id = sentry_sdk.last_event_id()
    if not event_id:
        return "Sentry did not capture the test error.", 503
    return render_template("auth/sentry-test.html", event_id=event_id, payload=payload)


def _make_next_url_safe(next_url):
    if not next_url or not is_safe_url(
        next_url, current_app.config.get("SAFE_URLS", {})
    ):
        return url_for("base.index")
    return next_url

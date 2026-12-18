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
    make_response,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from is_safe_url import is_safe_url
from joserfc.errors import JoseError

from application.blueprints.auth import alb
from application.blueprints.auth.auth_token import current_user

auth_bp = Blueprint("auth", __name__, url_prefix="/auth")
logger = logging.getLogger(__name__)


def _client():
    return current_app.extensions["authlib.integrations.flask_client"].internal_access


@auth_bp.before_app_request
def validate_login_session():
    if not current_app.config.get("AUTHENTICATION_ON", True):
        return
    if current_app.config.get("ALB_ARN"):
        return _authenticate_alb_request()
    if "user" in session:
        if current_user() is None:
            # Also discard the previous user's in-progress journey on expiry/migration.
            session.clear()
        else:
            session["user"]["is_admin"] = False


def _report_alb_failure(reason):
    sentry_sdk.set_tag("alb_auth_failure", reason)
    logger.error("ALB authentication failed: %s", reason)


def _authenticate_alb_request():
    if request.endpoint in {"static", "base.healthz", "auth.logout", None}:
        return
    if request.endpoint == "auth.authorize":
        return _failure("Sign-in callback is not available.", 404)

    token = request.headers.get("x-amzn-oidc-data")
    if not token:
        # A Manage cookie alone must never grant access behind the ALB.
        if request.endpoint in {"base.index", "base.roadmap"}:
            if "user" in session:
                session.clear()
            return
        return _failure("Sign in to use this service.", 401)
    try:
        profile = alb.verified_profile(token)
    except alb.KeyUnavailable:
        _report_alb_failure("signing key unavailable")
        return _failure("Sign-in is currently unavailable. Try again later.", 503)
    except (jwt.InvalidTokenError, ValueError, TypeError, OverflowError) as error:
        _report_alb_failure(alb.failure_reason(error))
        return _failure("Sign-in could not be verified.", 401)
    # The ALB can authenticate cross-site submissions without a Manage cookie.
    if request.method not in {"GET", "HEAD", "OPTIONS"}:
        site = request.headers.get("Sec-Fetch-Site")
        origin = request.headers.get("Origin")
        if (
            not (site or origin)
            or site not in (None, "same-origin")
            or origin not in (None, f"https://{request.host}")
        ):
            abort(403)
    return _set_user(profile)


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
    if current_app.config.get("ALB_ARN"):
        return redirect(_make_next_url_safe(request.args.get("next")))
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

    return _set_user(profile) or redirect(next_url)


def _set_user(profile):
    email = profile.get("email")
    if (
        profile.get("email_verified") is not True
        or not isinstance(email, str)
        or not re.fullmatch(
            r"[^\s@]+@(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)*gov\.uk",
            email,
            re.IGNORECASE,
        )
    ):
        return _failure("Sign in with a verified gov.uk email address.", 403)

    existing = current_user()
    if not existing or existing["id"] != profile["sub"] or existing["login"] != email:
        session.clear()
        session.permanent = True
        expires_at = int(time.time()) + 8 * 60 * 60
    else:
        expires_at = existing["expires_at"]
    user = {
        "id": profile["sub"],
        "login": email,
        "email": email,
        "name": profile.get("name") or email,
        "is_admin": False,
        "auth_provider": "internal-access",
        "expires_at": expires_at,
    }
    if user != existing:
        session["user"] = user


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
        response = redirect(logout_url)
    except (
        requests.RequestException,
        AuthlibBaseError,
        RuntimeError,
        ValueError,
        TypeError,
    ):
        logger.warning("Internal Access sign-out is unavailable")
        response = make_response(render_template("auth/logout-unavailable.html"), 503)

    if current_app.config.get("ALB_ARN"):
        name = current_app.config["INTERNAL_ACCESS_ALB_COOKIE_NAME"]
        # AWS can split a session into up to four cookies.
        for suffix in ("", "-0", "-1", "-2", "-3"):
            response.delete_cookie(name + suffix, secure=True, httponly=True)
    return response


def _make_next_url_safe(next_url):
    if not next_url or not is_safe_url(
        next_url, current_app.config.get("SAFE_URLS", {})
    ):
        return url_for("base.index")
    return next_url

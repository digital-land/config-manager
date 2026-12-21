import base64
import json
import time
from unittest.mock import patch

import jwt
import pytest
import requests
import responses
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)
from flask import session

from application.blueprints.auth.auth_token import get_auth_token
from application.db.models import ServiceLock
from application.extensions import db
from application.factory import create_app, register_sentry
from config.config import TestConfig, validate_internal_access_config

ARN = "arn:aws:elasticloadbalancing:eu-west-2:123456789012:loadbalancer/app/manage/0123456789abcdef"
ISSUER = "https://identity.example.test"
KEY_URL = "https://public-keys.auth.elb.eu-west-2.amazonaws.com/test-key"
HEADER = "x-amzn-oidc-data"
PREVIEW = "/datamanager/add-data/example/entities"
KEY = ec.generate_private_key(ec.SECP256R1())
PEM = KEY.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo)


@pytest.fixture
def alb(app):
    key = app.config["AUTH_JWT_PRIVATE_KEY"]

    class AlbConfig(TestConfig):
        PREFERRED_URL_SCHEME = "https"
        AUTHENTICATION_ON = True
        ALB_ARN = ARN
        INTERNAL_ACCESS_ISSUER = ISSUER
        INTERNAL_ACCESS_CLIENT_ID = "manage"
        INTERNAL_ACCESS_CLIENT_SECRET = INTERNAL_ACCESS_CALLBACK_URL = None
        INTERNAL_ACCESS_ALB_COOKIE_NAME = "AWSELBAuthSessionCookie"
        AUTH_JWT_PRIVATE_KEY = base64.b64encode(
            key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
        ).decode()

    with create_app(AlbConfig).test_client() as client:
        yield client


@pytest.fixture
def aws():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        mock.get(KEY_URL, body=PEM)
        yield mock


def signed(metadata=None, key=KEY, **claims):
    # Preserve the ALB's base64url padding and header expiry.
    header = {
        "alg": "ES256",
        "kid": "test-key",
        "signer": ARN,
        "iss": ISSUER,
        "client": "manage",
        "exp": str(int(time.time()) + 300),
        **(metadata or {}),
    }
    profile = {
        "sub": "staff",
        "aud": "manage",
        "email": "staff@example.gov.uk",
        "email_verified": True,
        "name": "Test Person",
        **claims,
    }
    data = b".".join(
        base64.urlsafe_b64encode(json.dumps(part).encode())
        for part in (header, profile)
    )
    signature = jwt.algorithms.get_default_algorithms()["ES256"].sign(data, key)
    return {HEADER: (data + b"." + base64.urlsafe_b64encode(signature)).decode()}


def test_signed_identity_and_journey(alb, aws):
    headers = signed(is_admin=True)
    page = alb.get("/roadmap", headers=headers)
    assert b"Signed in as Test Person" in page.data
    assert page.headers["Cache-Control"] == "no-store"
    assert session["user"]["is_admin"] is False
    assert headers[HEADER] not in str(session)
    assert session["user"]["login"] == "staff@example.gov.uk"
    assert get_auth_token()
    with alb.session_transaction() as saved:
        saved["reviewed_comparison"] = ["example"]
    login = alb.get("/auth/login?next=/roadmap", headers=headers)
    assert login.location == "/roadmap"
    assert "Set-Cookie" not in login.headers
    assert session["reviewed_comparison"] == ["example"]
    assert len(aws.calls) == 1
    alb.get("/roadmap", headers=signed(sub="other"))
    assert session["user"]["id"] == "other"
    assert "reviewed_comparison" not in session


@pytest.mark.parametrize(
    "metadata,reason",
    [
        ({"signer": ARN + "a"}, "signer mismatch"),
        ({"iss": "https://wrong.example.test"}, "issuer mismatch"),
        ({"client": "other"}, "client ID mismatch"),
        ({"exp": 123}, "expired token"),
        ({"exp": None}, "invalid expiry"),
        ({"exp": "nan"}, "invalid expiry"),
        ({"alg": "HS256"}, "invalid algorithm"),
        ({"kid": "../invalid"}, "invalid key ID"),
    ],
)
def test_rejects_metadata_before_key_lookup(alb, aws, metadata, reason, caplog):
    response = alb.get(PREVIEW, headers=signed(metadata))
    assert response.status_code == 401
    assert reason.encode() not in response.data
    assert f"ALB authentication failed: {reason}" in caplog.messages
    assert not aws.calls


@pytest.mark.parametrize(
    "claims,status",
    [
        ({"key": ec.generate_private_key(ec.SECP256R1())}, 401),
        ({"aud": "different-client"}, 401),
        ({"aud": None}, 401),
        ({"sub": ""}, 401),
        ({"email_verified": False}, 403),
        ({"email_verified": "true"}, 403),
        ({"email": "staff@gov.uk.example.com"}, 403),
    ],
)
def test_invalid_identity_clears_existing_session(alb, aws, claims, status):
    alb.get("/roadmap", headers=signed())
    assert alb.get(PREVIEW, headers=signed(**claims)).status_code == status
    assert get_auth_token() is None
    assert alb.get_cookie("session") is None


def test_public_pages_and_key_outage(alb, aws, caplog):
    assert alb.get("/health").status_code == 200
    assert alb.get("/auth/authorize").status_code == 404
    assert alb.get(PREVIEW, headers={HEADER: "malformed"}).status_code == 401
    assert "ALB authentication failed: malformed token" in caplog.messages
    assert not aws.calls
    aws.replace("GET", KEY_URL, body=requests.Timeout("private details"))
    response = alb.get(PREVIEW, headers=signed())
    assert response.status_code == 503
    assert "ALB authentication failed: signing key unavailable" in caplog.messages
    assert "private details" not in caplog.text
    assert b"private details" not in response.data
    aws.replace("GET", KEY_URL, body=PEM)
    assert b"Signed in as" in alb.get("/roadmap", headers=signed()).data
    assert b"Signed in as" not in alb.get("/roadmap").data


@patch("application.blueprints.datamanager.router.fetch_request")
def test_signed_preview(fetch, alb, aws):
    with alb.application.app_context():
        db.create_all()
    fetch.return_value = {"status": "PROCESSING"}
    assert b"Preparing entities preview" in alb.get(PREVIEW, headers=signed()).data
    fetch.assert_called_once_with("example")
    unsigned = alb.get(PREVIEW, headers={"x-amzn-oidc-identity": "staff"})
    assert unsigned.status_code == 401
    assert get_auth_token() is None


def test_invalid_arn_fails_at_startup(alb):
    with pytest.raises(ValueError, match="ALB_ARN"):
        validate_internal_access_config(dict(alb.application.config, ALB_ARN="invalid"))


@pytest.mark.parametrize("unavailable", [False, True])
def test_logout_expires_alb_cookies_even_on_failure(alb, aws, unavailable):
    config = alb.application.config
    if unavailable:
        config["INTERNAL_ACCESS_ALB_COOKIE_NAME"] = "ManageAuth"
    name = config["INTERNAL_ACCESS_ALB_COOKIE_NAME"]
    aws.get(
        ISSUER + "/.well-known/openid-configuration",
        status=503 if unavailable else 200,
        json={"issuer": ISSUER, "end_session_endpoint": ISSUER + "/end-session"},
    )
    alb.get("/roadmap", headers=signed())
    for suffix in ("", "-0", "-1", "-3", "-other"):
        alb.set_cookie(name + suffix, "value")
    alb.get("/auth/logout", headers={"Sec-Fetch-Site": "cross-site"})
    assert alb.get_cookie(name + "-0")
    response = alb.get("/auth/logout")
    if unavailable:
        assert response.status_code == 503
        assert b"Try again" in response.data
    else:
        assert response.location == ISSUER + "/end-session?client_id=manage"
    for cookie in ("session", name, name + "-0", name + "-1", name + "-3"):
        assert alb.get_cookie(cookie) is None
    assert alb.get_cookie(name + "-other")


@pytest.mark.parametrize(
    "browser,allowed",
    [
        ({}, False),
        ({"Sec-Fetch-Site": "same-site"}, False),
        ({"Origin": "https://other.example.test"}, False),
        ({"Sec-Fetch-Site": "cross-site", "Origin": "https://localhost"}, False),
        ({"Sec-Fetch-Site": "same-origin"}, True),
        ({"Origin": "https://localhost"}, True),
    ],
)
def test_alb_form_requires_same_origin(alb, aws, browser, allowed):
    with alb.application.app_context():
        db.create_all()
    response = alb.post("/process-lock/add-data/toggle", headers=signed() | browser)
    assert response.status_code == (302 if allowed else 403)
    lock = db.session.get(ServiceLock, "add-data")
    if allowed:
        assert lock.locked_by == "staff@example.gov.uk"
    else:
        assert lock is None


@patch("application.factory.sentry_sdk.init")
def test_sentry_filters_errors_and_transactions(init, alb, aws, caplog):
    alb.application.config.update(
        SENTRY_ENABLED=True, SENTRY_DSN="https://test@example.invalid/1"
    )
    register_sentry(alb.application)
    headers = signed(key=ec.generate_private_key(ec.SECP256R1()))
    with patch("sentry_sdk.set_tag") as set_tag:
        response = alb.get(PREVIEW, headers=headers)
    assert b"Sign-in could not be verified." in response.data
    set_tag.assert_called_once_with("alb_auth_failure", "invalid signature")
    assert headers[HEADER] not in caplog.text
    for hook in ("before_send", "before_send_transaction"):
        headers = {
            HEADER: "jwt",
            "X-Amzn-Oidc-Accesstoken": "token",
            "X-Amzn-Oidc-Identity": "id",
        }
        event = init.call_args.kwargs[hook]({"request": {"headers": headers}}, {})
        assert set(event["request"]["headers"].values()) == {"[Filtered]"}
        tags = {"alb_auth_failure": "invalid signature"}
        event = {"tags": tags, "request": {"data": "private"}, "breadcrumbs": {}}
        assert init.call_args.kwargs[hook](event, {}) == {"tags": tags}

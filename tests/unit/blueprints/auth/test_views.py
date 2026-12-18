import base64
import hashlib
import json
import re
import time
from html import unescape
from unittest.mock import patch
from urllib.parse import parse_qs, urlencode, urlsplit

import jwt
import pytest
import requests
import sentry_sdk
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
)
from sentry_sdk.transport import Transport

from application.factory import create_app, register_sentry
from config.config import TestConfig

ISSUER = "https://identity.example.test"
ORIGIN = "https://manage.example.test"
SENTRY_TEST = "/auth/sentry-test"


@pytest.fixture
def oidc_app():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    class OidcConfig(TestConfig):
        AUTHENTICATION_ON = True
        AUTH_JWT_PRIVATE_KEY = base64.b64encode(
            key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
        ).decode()
        INTERNAL_ACCESS_CLIENT_ID = "manage-test"
        INTERNAL_ACCESS_CLIENT_SECRET = "test-secret"
        INTERNAL_ACCESS_ISSUER = ISSUER
        INTERNAL_ACCESS_CALLBACK_URL = ORIGIN + "/auth/authorize"
        SAFE_URLS = {"manage.example.test"}

    return create_app(OidcConfig)


@pytest.fixture
def provider(monkeypatch):
    """Exercise Authlib's protocol validation; replace only provider HTTP."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_key = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
    public_key.update(kid="test-key", use="sig", alg="RS256")
    state = {"nonce": None, "claims": {}, "calls": [], "challenge": None}

    def send(_session, prepared, **kwargs):
        assert kwargs.get("timeout") == 10
        state["calls"].append(prepared.url)
        response = requests.Response()
        response.status_code = 200
        response.request = prepared
        response.headers["Content-Type"] = "application/json"
        if prepared.url == ISSUER + "/.well-known/openid-configuration":
            if state.get("discovery_unavailable"):
                raise requests.Timeout("private-provider-error")
            body = {
                "issuer": ISSUER,
                "end_session_endpoint": state.get(
                    "logout_url", ISSUER + "/end-session"
                ),
                "authorization_endpoint": ISSUER + "/authorize",
                "token_endpoint": ISSUER + "/token",
                "jwks_uri": ISSUER + "/jwks",
                "userinfo_endpoint": ISSUER + "/userinfo",
                "response_types_supported": ["code"],
                "id_token_signing_alg_values_supported": ["RS256"],
            }
        elif prepared.url == ISSUER + "/jwks":
            body = {"keys": [public_key]}
        elif prepared.url == ISSUER + "/userinfo":
            if state.get("userinfo_unavailable"):
                raise requests.Timeout("private-provider-error")
            body = {
                "sub": "staff-123",
                "email": "person@planning.gov.uk",
                "email_verified": True,
                "name": "Test Person",
            }
            body.update(state["claims"])
            body.update(state.get("profile", {}))
        elif prepared.url == ISSUER + "/token":
            params = parse_qs(prepared.body)
            verifier = params.get("code_verifier", [""])[0]
            challenge = (
                base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
                .rstrip(b"=")
                .decode()
            )
            assert verifier and challenge == state["challenge"]
            now = int(time.time())
            claims = {
                "iss": ISSUER,
                "aud": "manage-test",
                "sub": "staff-123",
                "iat": now,
                "exp": now + 300,
                "nonce": state["nonce"],
                "email": "person@planning.gov.uk",
                "email_verified": True,
                "name": "Test Person",
                "role": "admin",
                "is_admin": True,
            }
            claims.update(state["claims"])
            signing_key = state.get("key", key)
            body = {
                "access_token": "private-access-token",
                "token_type": "Bearer",
                "refresh_token": "private-refresh-token",
                "id_token": jwt.encode(
                    claims, signing_key, algorithm="RS256", headers={"kid": "test-key"}
                ),
            }
            if state.get("missing_id_token"):
                body.pop("id_token")
        else:
            raise AssertionError(f"Unexpected external request: {prepared.url}")
        response._content = json.dumps(body).encode()
        return response

    monkeypatch.setattr(requests.sessions.Session, "send", send)
    return state


def begin(client, provider, next_url="/datamanager/"):
    response = client.get(
        "/auth/login", query_string={"next": next_url}, base_url=ORIGIN
    )
    assert response.status_code == 302
    params = parse_qs(urlsplit(response.location).query)
    assert response.location.startswith(ISSUER + "/authorize?")
    assert params["scope"] == ["openid email profile"]
    assert params["code_challenge_method"] == ["S256"]
    assert params["redirect_uri"] == [ORIGIN + "/auth/authorize"]
    provider["nonce"] = params["nonce"][0]
    provider["challenge"] = params["code_challenge"][0]
    return params["state"][0]


def finish(client, state):
    return client.get(
        "/auth/authorize?" + urlencode({"state": state, "code": "test-code"}),
        base_url=ORIGIN,
    )


def test_home_shares_one_sign_in_for_processes_and_reporting(oidc_app, provider):
    client = oidc_app.test_client()
    page = client.get("/", base_url=ORIGIN)
    assert page.status_code == 200
    assert page.data.count(b'href="/auth/login"') == 1
    assert b"Processes</h2>" in page.data
    assert b"Reporting</h2>" in page.data
    assert b"Sign in to use these tools." in page.data
    assert b"Internal Access" not in page.data
    assert b'href="/roadmap"' in page.data
    assert b'href="/datamanager/' not in page.data
    assert b"app.powerbi.com" not in page.data

    finish(client, begin(client, provider, "/"))
    page = client.get("/", base_url=ORIGIN)
    assert b'href="/auth/login"' not in page.data
    assert b'href="/datamanager/' in page.data
    assert b"app.powerbi.com" in page.data


def test_sentry_test_requires_development_and_authentication(oidc_app):
    client = oidc_app.test_client()
    oidc_app.config["ENVIRONMENT"] = "production"
    for method in (client.get, client.post):
        assert method(SENTRY_TEST, base_url=ORIGIN).status_code == 404
    oidc_app.config["ENVIRONMENT"] = "development"
    for method in (client.get, client.post, client.options):
        assert method(SENTRY_TEST, base_url=ORIGIN).status_code == 404
    oidc_app.config["AUTHENTICATION_ON"] = False
    assert client.get(SENTRY_TEST, base_url=ORIGIN).status_code == 404


@pytest.mark.parametrize(
    "token,expected",
    [
        (None, b"Manage did not receive"),
        ("malformed", b"Manage could not decode"),
        pytest.param(
            jwt.encode({}, "synthetic-signing-key-for-testing-only"),
            b"Missing",
            id="empty-payload",
        ),
    ],
)
def test_sentry_test_explains_unavailable_claims(oidc_app, provider, token, expected):
    oidc_app.config["ENVIRONMENT"] = "development"
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    headers = {"X-Amzn-Oidc-Data": token} if token else {}
    page = client.get(SENTRY_TEST, base_url=ORIGIN, headers=headers)
    assert page.status_code == 200
    assert expected in page.data
    assert b"All required claims passed" not in page.data


@pytest.mark.parametrize(
    "claim,value,kind,preview",
    [
        ("email_verified", False, "boolean", "false"),
        ("email_verified", "true", "string", '"true"'),
        ("email_verified", None, "null", "null"),
        ("email_verified", 1, "number", "1"),
        ("sub", " ", "string", '" "'),
        ("sub", ["private-id"], "array", "[…]"),
        ("email", "someone@example.com", "string", '"xxxxxxx@xxxxxxx.xxx"'),
        ("email", {"nested": "someone@example.com"}, "object", "{…}"),
    ],
)
def test_sentry_test_flags_invalid_claims(
    oidc_app, provider, claim, value, kind, preview
):
    oidc_app.config["ENVIRONMENT"] = "development"
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    claims = {
        "sub": "private-id",
        "email": "someone@example.gov.uk",
        "email_verified": True,
    }
    claims[claim] = value
    token = jwt.encode(claims, "synthetic-signing-key-for-testing-only")
    page = client.get(SENTRY_TEST, base_url=ORIGIN, headers={"X-Amzn-Oidc-Data": token})
    assert page.status_code == 200
    assert b"All required claims passed" not in page.data
    row = page.text.split(f"<code>{claim}</code>")[1].split("</tr>")[0]
    assert kind in row
    assert f"<code>{preview}</code>" in unescape(row)
    assert "Fail" in row
    assert b"Missing" in page.data
    assert b"Optional" in page.data
    assert b"private-id" not in page.data
    assert b"someone@" not in page.data


def test_sentry_test_logs_one_error_with_test_headers(oidc_app, provider):
    items = []

    class MemoryTransport(Transport):
        def capture_envelope(self, envelope):
            items.extend(envelope.items)

    oidc_app.config.update(
        ENVIRONMENT="development",
        SENTRY_ENABLED=True,
        SENTRY_DSN="https://test@example.invalid/1",
        SENTRY_TRACES_SAMPLE_RATE=1.0,
        SENTRY_PROFILES_SAMPLE_RATE=0.0,
    )
    with patch.object(sentry_sdk, "init") as init:
        register_sentry(oidc_app)
    headers = {
        "X-Amzn-Oidc-Data": jwt.encode(
            {
                "sub": "private-subject-123",
                "email": "private@example.gov.uk",
                "email_verified": True,
                "name": "Private Name",
                "custom_claim": "private-extra",
            },
            "synthetic-signing-key-for-testing-only",
            headers={"kid": "example-key", "iss": ISSUER, "custom": "private-extra"},
        ),
        "X-Amzn-Oidc-Identity": "private-subject",
        "X-Amzn-Oidc-Accesstoken": "private-access-token",
    }
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    sdk = sentry_sdk.Client(transport=MemoryTransport(), **init.call_args.kwargs)
    try:
        with sentry_sdk.isolation_scope() as scope:
            scope.set_client(sdk)
            page = client.get(SENTRY_TEST, base_url=ORIGIN, headers=headers)
            assert page.status_code == 200
            assert b"All required claims passed" in page.data
            assert b"email_verified" in page.data
            assert b"Signature not verified" in page.data
            csrf = re.search(rb'name="csrf_token" value="([^"]+)"', page.data)[1]
            missing = client.post(SENTRY_TEST, base_url=ORIGIN, headers=headers)
            assert missing.status_code == 400
            assert not any(item.type == "event" for item in items)
            response = client.post(
                SENTRY_TEST,
                base_url=ORIGIN,
                headers=headers,
                data={"csrf_token": csrf.decode()},
            )
    finally:
        sdk.close()

    assert response.status_code == 200
    (event,) = [item.get_event() for item in items if item.type == "event"]
    assert event["level"] == "error"
    assert event["logentry"]["formatted"] == "Manage development Sentry test"
    assert event["event_id"].encode() in response.data
    for name in headers:
        assert event["request"]["headers"][name] == "test-" + name.lower()
    assert event["extra"]["unverified_alb_header"] == {
        "alg": "HS256",
        "kid": "example-key",
        "iss": ISSUER,
    }
    assert event["extra"]["unverified_alb_payload"] == {
        "status": "decoded",
        "types": {
            "sub": "string",
            "email": "string",
            "email_verified": "boolean",
            "name": "string",
        },
        "previews": {
            "sub": '"xxxxxxx-xxxxxxx-###"',
            "email": '"xxxxxxx@xxxxxxx.gov.uk"',
            "email_verified": "true",
            "name": '"xxxxxxx xxxx"',
        },
        "checks": {"sub": True, "email": True, "email_verified": True},
    }
    for preview in event["extra"]["unverified_alb_payload"]["previews"].values():
        assert f"<code>{preview}</code>" in unescape(page.text)
        assert f"<code>{preview}</code>" in unescape(response.text)
    assert b"All required claims passed" in response.data
    assert event["extra"]["oidc_data_present"] is True
    assert event["extra"]["oidc_identity_present"] is True
    assert event["extra"]["oidc_access_token_present"] is True
    assert any(item.type == "transaction" for item in items)
    for item in items:
        payload = item.get_bytes()
        assert csrf not in payload
        for secret in (
            *headers.values(),
            "private@example.gov.uk",
            "Private Name",
            "private-extra",
            "custom_claim",
        ):
            assert secret.encode() not in payload
            assert secret.encode() not in page.data
            assert secret.encode() not in response.data


def test_login_creates_staff_cookie_without_provider_tokens(oidc_app, provider):
    client = oidc_app.test_client()
    response = finish(client, begin(client, provider))
    assert response.status_code == 302
    assert response.location == "/datamanager/"
    cookie = client.get_cookie("session", domain="manage.example.test")
    assert cookie.http_only and cookie.secure and cookie.same_site == "Lax"
    stored = oidc_app.session_interface.get_signing_serializer(oidc_app).loads(
        cookie.value
    )
    assert stored["user"]["id"] == "staff-123"
    assert stored["user"]["login"] == "person@planning.gov.uk"
    assert stored["user"]["is_admin"] is False
    assert stored["user"]["auth_provider"] == "internal-access"
    assert 28790 < stored["user"]["expires_at"] - time.time() <= 28800
    assert set(stored) == {"user", "_permanent"}
    assert "token" not in json.dumps(stored)
    with oidc_app.test_request_context(headers={"Cookie": f"session={cookie.value}"}):
        from application.blueprints.auth.auth_token import get_auth_token

        claims = jwt.decode(
            get_auth_token(),
            oidc_app.config["AUTH_JWT_PRIVATE_KEY"].public_key(),
            algorithms=["RS256"],
            audience="async",
            issuer="manage",
        )
        assert claims["role"] == "staff"
        assert claims["sub"] == "staff-123"
        assert claims["auth_provider"] == "internal-access"


@pytest.mark.parametrize(
    "claims",
    [
        {"iss": "https://wrong.test"},
        {"aud": "another-client"},
        {"nonce": "wrong"},
        {"nonce": "wrong", "nonce_supported": False},
        {"exp": 1},
        {"sub": ""},
        {"email_verified": False},
        {"email_verified": "true"},
        {"email": "person@example.org"},
        {"email": "person@gov.uk.evil.test"},
        {"email": None},
    ],
)
def test_invalid_identity_never_creates_session(oidc_app, provider, claims):
    provider["claims"] = claims
    client = oidc_app.test_client()
    response = finish(client, begin(client, provider))
    assert response.status_code in (400, 403)
    cookie = client.get_cookie("session", domain="manage.example.test")
    assert cookie is None


@pytest.mark.parametrize("problem", ["state", "signature", "missing_id_token"])
def test_invalid_protocol_never_creates_session(oidc_app, provider, problem):
    client = oidc_app.test_client()
    state = begin(client, provider)
    if problem == "state":
        state = "wrong-state"
    elif problem == "signature":
        provider["key"] = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    else:
        provider["missing_id_token"] = True
    assert finish(client, state).status_code == 400
    assert client.get_cookie("session", domain="manage.example.test") is None


def test_login_failure_has_no_secret_details(oidc_app, monkeypatch):
    def unavailable(*args, **kwargs):
        raise requests.Timeout("secret-provider-token")

    monkeypatch.setattr(requests.sessions.Session, "send", unavailable)
    response = oidc_app.test_client().get("/auth/login", base_url=ORIGIN)
    assert response.status_code == 503
    assert b"secret-provider-token" not in response.data


def test_unsafe_return_url(oidc_app, provider):
    client = oidc_app.test_client()
    response = finish(client, begin(client, provider, "https://evil.test/"))
    assert response.location == "/index" or response.location == "/"


def test_logout_clears_manage_and_redirects_to_internal_access(oidc_app, provider):
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    page = client.get("/roadmap", base_url=ORIGIN)
    assert b'href="/auth/logout">Sign out</a>' in page.data
    response = client.get(
        "/auth/logout?next=https://evil.test/",
        base_url=ORIGIN,
        headers={"Sec-Fetch-Site": "same-origin"},
    )
    assert response.status_code == 302
    assert response.location == ISSUER + "/end-session?client_id=manage-test"
    assert response.headers["Cache-Control"] == "no-store"
    assert client.get_cookie("session", domain="manage.example.test") is None


def test_cross_site_navigation_does_not_sign_user_out(oidc_app, provider):
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    response = client.get(
        "/auth/logout", base_url=ORIGIN, headers={"Sec-Fetch-Site": "cross-site"}
    )
    assert response.location in ("/index", "/")
    assert client.get_cookie("session", domain="manage.example.test") is not None


@pytest.mark.parametrize(
    "logout_url", [None, "http://identity.example.test/logout", "https://evil.test/"]
)
def test_invalid_logout_endpoint_still_clears_manage(oidc_app, provider, logout_url):
    provider["logout_url"] = logout_url
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    response = client.get("/auth/logout", base_url=ORIGIN)
    assert response.status_code == 503
    assert b"signed out of Manage" in response.data
    assert b"Internal Access" in response.data
    assert client.get_cookie("session", domain="manage.example.test") is None


def test_logout_discovery_failure_can_be_retried(oidc_app, provider):
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    # A different worker may not have cached the discovery document at login.
    oauth = oidc_app.extensions["authlib.integrations.flask_client"]
    oauth.internal_access.server_metadata.clear()
    provider["discovery_unavailable"] = True
    response = client.get("/auth/logout", base_url=ORIGIN)
    assert response.status_code == 503
    assert b"private-provider-error" not in response.data
    assert b'href="/auth/logout">Try again</a>' in response.data
    assert client.get_cookie("session", domain="manage.example.test") is None

    provider["discovery_unavailable"] = False
    response = client.get("/auth/logout", base_url=ORIGIN)
    assert response.location == ISSUER + "/end-session?client_id=manage-test"


def test_logout_without_authentication_stays_local(client, provider):
    response = client.get("/auth/logout")
    assert response.location in ("/index", "/")
    assert provider["calls"] == []


@pytest.mark.parametrize("kind", ["github", "expired"])
def test_old_or_expired_session_cannot_access_manage_or_issue_token(oidc_app, kind):
    user = {"id": 123, "login": "old-admin", "is_admin": True}
    if kind == "expired":
        user.update(auth_provider="internal-access", expires_at=time.time() - 1)
    serializer = oidc_app.session_interface.get_signing_serializer(oidc_app)
    cookie = serializer.dumps({"user": user})
    client = oidc_app.test_client()
    client.set_cookie("session", cookie, domain="manage.example.test")
    response = client.get("/datamanager/", base_url=ORIGIN)
    assert response.status_code == 302
    assert "/auth/login" in response.location
    with oidc_app.test_request_context(headers={"Cookie": f"session={cookie}"}):
        from application.blueprints.auth.auth_token import get_auth_token

        assert get_auth_token() is None


@pytest.mark.parametrize(
    "setting,value",
    [
        ("INTERNAL_ACCESS_CLIENT_ID", ""),
        ("INTERNAL_ACCESS_CLIENT_SECRET", ""),
        ("INTERNAL_ACCESS_ISSUER", "http://identity.example.test"),
        ("INTERNAL_ACCESS_ISSUER", "https://identity.example.test?other=true"),
        ("INTERNAL_ACCESS_CALLBACK_URL", ""),
        ("INTERNAL_ACCESS_CALLBACK_URL", "http://manage.example.test/auth/authorize"),
        ("INTERNAL_ACCESS_CALLBACK_URL", "https://manage.example.test/wrong"),
        (
            "INTERNAL_ACCESS_CALLBACK_URL",
            "https://manage.example.test/auth/authorize?next=evil",
        ),
    ],
)
def test_authenticated_startup_requires_valid_oidc_config(oidc_app, setting, value):
    config = type("InvalidConfig", (), dict(oidc_app.config))
    setattr(config, setting, value)
    # create_app accepts either a PEM string or the already validated key only
    # after configure_auth_signing_key; encode this fixture's key for startup.
    config.AUTH_JWT_PRIVATE_KEY = base64.b64encode(
        oidc_app.config["AUTH_JWT_PRIVATE_KEY"].private_bytes(
            Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
        )
    ).decode()
    with pytest.raises(ValueError, match="INTERNAL_ACCESS"):
        create_app(config)


def test_userinfo_must_match_id_token_subject(oidc_app, provider):
    provider["profile"] = {"sub": "somebody-else"}
    client = oidc_app.test_client()
    assert finish(client, begin(client, provider)).status_code == 400
    assert client.get_cookie("session", domain="manage.example.test") is None


def test_cookie_is_shared_between_app_instances_and_expiry_does_not_slide(
    oidc_app, provider, monkeypatch
):
    client = oidc_app.test_client()
    finish(client, begin(client, provider))
    cookie = client.get_cookie("session", domain="manage.example.test").value
    serializer = oidc_app.session_interface.get_signing_serializer(oidc_app)
    expires_at = serializer.loads(cookie)["user"]["expires_at"]
    config = type("OtherConfig", (), dict(oidc_app.config))
    config.AUTH_JWT_PRIVATE_KEY = base64.b64encode(
        oidc_app.config["AUTH_JWT_PRIVATE_KEY"].private_bytes(
            Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
        )
    ).decode()
    other_app = create_app(config)
    other_client = other_app.test_client()
    other_client.set_cookie("session", cookie, domain="manage.example.test")
    response = other_client.get("/roadmap", base_url=ORIGIN)
    assert response.status_code == 200
    assert b"Signed in as Test Person" in response.data
    assert response.headers["Cache-Control"] == "no-store"
    assert "Set-Cookie" not in response.headers
    # A later cookie write cannot extend the separate absolute login deadline.
    data = serializer.loads(cookie)
    data["journey"] = "later edit"
    other_client.set_cookie(
        "session", serializer.dumps(data), domain="manage.example.test"
    )
    monkeypatch.setattr(
        "application.blueprints.auth.auth_token.time.time", lambda: expires_at + 1
    )
    response = other_client.get("/datamanager/", base_url=ORIGIN)
    assert response.status_code == 302
    assert "/auth/login" in response.location


def test_callback_replay_and_expired_transaction_are_rejected(oidc_app, provider):
    client = oidc_app.test_client()
    state = begin(client, provider)
    finish(client, state)
    assert finish(client, state).status_code == 400
    state = begin(client, provider)
    serializer = oidc_app.session_interface.get_signing_serializer(oidc_app)
    cookie = client.get_cookie("session", domain="manage.example.test").value
    data = serializer.loads(cookie)
    data["oidc_started_at"] = time.time() - 601
    client.set_cookie("session", serializer.dumps(data), domain="manage.example.test")
    assert finish(client, state).status_code == 400


@pytest.mark.parametrize("problem", ["userinfo_unavailable", "access_denied"])
def test_callback_failure_clears_session_and_hides_provider_details(
    oidc_app, provider, problem
):
    client = oidc_app.test_client()
    state = begin(client, provider)
    if problem == "userinfo_unavailable":
        provider[problem] = True
        response = finish(client, state)
        assert response.status_code == 503
    else:
        response = client.get(
            "/auth/authorize",
            query_string={
                "state": state,
                "error": "access_denied",
                "error_description": "private-provider-error",
            },
            base_url=ORIGIN,
        )
        assert response.status_code == 400
    assert b"private-provider-error" not in response.data
    assert client.get_cookie("session", domain="manage.example.test") is None

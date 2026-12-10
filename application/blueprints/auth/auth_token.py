"""Issue short-lived tokens for API calls from an authenticated Manage session."""

import time

import jwt
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from flask import abort, current_app, has_request_context, session

JWT_ISSUER = "manage"


def current_user():
    """Read the signed-cookie identity, independently of API token expiry."""
    user = session.get("user")
    if not isinstance(user, dict):
        return None
    expires_at = user.get("expires_at")
    if (
        user.get("auth_provider") != "internal-access"
        or not isinstance(user.get("id"), str)
        or not user["id"].strip()
        or not user.get("login")
        or not isinstance(expires_at, (int, float))
        or not time.time() < expires_at
    ):
        return None
    return user


def _signing_key():
    key = current_app.config.get("AUTH_JWT_PRIVATE_KEY")
    if not key:
        abort(503, description="Authentication is not configured")
    try:
        return (
            load_pem_private_key(key.encode(), password=None)
            if isinstance(key, str)
            else key
        )
    except (ValueError, TypeError):
        abort(503, description="Authentication is not configured")


def issue_auth_token(*, subject, role, username, auth_provider=None):
    issued = int(time.time())
    claims = {
        "iss": JWT_ISSUER,
        "aud": current_app.config["AUTH_JWT_AUDIENCE"],
        "sub": str(subject),
        "username": username,
        "role": role,
        "iat": issued,
        "exp": issued + 900,
    }
    if auth_provider is not None:
        claims["auth_provider"] = auth_provider
    return jwt.encode(claims, _signing_key(), algorithm="RS256")


def get_auth_token():
    """Mint a fresh token for this API call; never use a cached browser JWT."""
    if not has_request_context():
        return None
    user = current_user()
    if not user:
        return None
    return issue_auth_token(
        subject=user["id"],
        username=user["login"],
        role="staff",
        auth_provider="internal-access",
    )

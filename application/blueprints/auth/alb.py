"""Verify the signed UserInfo supplied by an AWS Application Load Balancer."""

import re
import time

import jwt
import requests
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import load_pem_public_key
from flask import current_app

from application.extensions import cache


class KeyUnavailable(Exception):
    """The regional ALB signing key could not be retrieved."""


class _InvalidALBToken(jwt.InvalidTokenError):
    """A fixed diagnostic label, never a value from the request."""


def failure_reason(error):
    # PyJWT exception messages can contain untrusted token contents.
    if isinstance(error, _InvalidALBToken):
        return str(error)
    if isinstance(error, jwt.MissingRequiredClaimError):
        return "missing audience" if error.claim == "aud" else "missing subject"
    return {
        jwt.InvalidSignatureError: "invalid signature",
        jwt.ExpiredSignatureError: "expired token",
        jwt.exceptions.InvalidSubjectError: "invalid subject",
        jwt.InvalidAudienceError: "invalid audience",
        jwt.ImmatureSignatureError: "token not yet valid",
    }.get(type(error), "malformed token")


@cache.memoize(timeout=3600)
def _public_key(region, kid):
    """Cache only validated PEM bytes. Cryptography key objects cannot be pickled."""
    try:
        response = requests.get(
            f"https://public-keys.auth.elb.{region}.amazonaws.com/{kid}",
            timeout=3,
            allow_redirects=False,
        )
        if response.status_code == 404:
            raise _InvalidALBToken("unknown signing key")
        if response.status_code != 200:
            raise KeyUnavailable
        key = load_pem_public_key(response.content)
    except (requests.RequestException, ValueError, UnsupportedAlgorithm) as exc:
        raise KeyUnavailable from exc
    if not isinstance(key, ec.EllipticCurvePublicKey) or not isinstance(
        key.curve, ec.SECP256R1
    ):
        raise KeyUnavailable
    return response.content


def verified_profile(token):
    config = current_app.config
    arn = config["ALB_ARN"]
    header = jwt.get_unverified_header(token)
    kid = header.get("kid")
    # Check ALB metadata before key lookup. Only the configured ARN selects the region.
    for field, expected, reason in (
        ("alg", "ES256", "invalid algorithm"),
        ("signer", arn, "signer mismatch"),
        ("iss", config["INTERNAL_ACCESS_ISSUER"], "issuer mismatch"),
        ("client", config["INTERNAL_ACCESS_CLIENT_ID"], "client ID mismatch"),
    ):
        if header.get(field) != expected:
            raise _InvalidALBToken(reason)
    if not isinstance(kid, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,128}", kid):
        raise _InvalidALBToken("invalid key ID")
    if not re.fullmatch(r"[0-9]{1,12}", str(header.get("exp"))):
        raise _InvalidALBToken("invalid expiry")
    if int(header["exp"]) <= time.time():
        raise jwt.ExpiredSignatureError("Expired ALB header")

    profile = jwt.decode(
        token,
        _public_key(arn.split(":")[3], kid),
        algorithms=["ES256"],
        audience=config["INTERNAL_ACCESS_CLIENT_ID"],
        options={"require": ["sub"]},
    )
    # A cold key lookup may have taken us past the signed deadline.
    if int(header["exp"]) <= time.time():
        raise jwt.ExpiredSignatureError("Expired ALB header")
    if not isinstance(profile["sub"], str) or not profile["sub"].strip():
        raise _InvalidALBToken("invalid subject")
    return profile

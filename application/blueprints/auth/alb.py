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
            raise jwt.InvalidTokenError("Unknown signing key")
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
    if (
        header.get("alg") != "ES256"
        or header.get("signer") != arn
        or header.get("iss") != config["INTERNAL_ACCESS_ISSUER"]
        or header.get("client") != config["INTERNAL_ACCESS_CLIENT_ID"]
        or not isinstance(kid, str)
        or not re.fullmatch(r"[A-Za-z0-9-]{1,128}", kid)
        or not re.fullmatch(r"[0-9]{1,12}", str(header.get("exp")))
        or int(header["exp"]) <= time.time()
    ):
        raise jwt.InvalidTokenError("Invalid ALB header")

    profile = jwt.decode(
        token,
        _public_key(arn.split(":")[3], kid),
        algorithms=["ES256"],
        options={"require": ["sub"]},
    )
    # A cold key lookup may have taken us past the signed deadline.
    if int(header["exp"]) <= time.time():
        raise jwt.ExpiredSignatureError("Expired ALB header")
    if not isinstance(profile["sub"], str) or not profile["sub"].strip():
        raise jwt.InvalidTokenError("Missing subject")
    return profile

# -*- coding: utf-8 -*-
import base64
import os
import re
from datetime import timedelta
from urllib.parse import urlsplit

from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key

basedir = os.path.abspath(os.path.dirname(__file__))


class Config:
    ENV = "production"
    AUTHENTICATION_ON = True
    DEBUG = False
    APP_ROOT = os.path.abspath(os.path.dirname(__file__))
    PROJECT_ROOT = os.path.abspath(os.path.join(APP_ROOT, os.pardir))
    SECRET_KEY = os.getenv("SECRET_KEY")
    # Dedicated base64-encoded PEM key; never reuse the GitHub App key.
    AUTH_JWT_PRIVATE_KEY = os.getenv("AUTH_JWT_PRIVATE_KEY", "")
    AUTH_JWT_AUDIENCE = os.getenv("AUTH_JWT_AUDIENCE", "async")
    DATABASE_URL = os.getenv("DATABASE_URL")
    if DATABASE_URL.startswith("postgres://"):
        DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://")
    SQLALCHEMY_DATABASE_URI = DATABASE_URL
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    INTERNAL_ACCESS_CLIENT_ID = os.getenv("INTERNAL_ACCESS_CLIENT_ID")
    ALB_ARN = os.getenv("ALB_ARN")
    INTERNAL_ACCESS_ALB_COOKIE_NAME = os.getenv(
        "INTERNAL_ACCESS_ALB_COOKIE_NAME", "AWSELBAuthSessionCookie"
    )
    INTERNAL_ACCESS_CLIENT_SECRET = os.getenv("INTERNAL_ACCESS_CLIENT_SECRET")
    INTERNAL_ACCESS_ISSUER = os.getenv(
        "INTERNAL_ACCESS_ISSUER", "https://sso.service.security.gov.uk"
    )
    INTERNAL_ACCESS_CALLBACK_URL = os.getenv("INTERNAL_ACCESS_CALLBACK_URL")
    SESSION_COOKIE_HTTPONLY = True
    SESSION_COOKIE_SECURE = True
    SESSION_COOKIE_SAMESITE = "Lax"
    PERMANENT_SESSION_LIFETIME = timedelta(hours=8)
    SESSION_REFRESH_EACH_REQUEST = False
    # Set CSP_REPORT_ONLY=true (with CSP_REPORT_URI, which Talisman requires)
    # to send the policy as report-only while checking a deployment for
    # violations; it is enforced by default.
    CSP_REPORT_ONLY = os.getenv("CSP_REPORT_ONLY", "false").lower() == "true"
    CSP_REPORT_URI = os.getenv("CSP_REPORT_URI") or None
    GITHUB_APP_ID = os.getenv("GITHUB_APP_ID")
    GITHUB_APP_INSTALLATION_ID = os.getenv("GITHUB_APP_INSTALLATION_ID")
    GITHUB_APP_PRIVATE_KEY = base64.b64decode(
        os.getenv("GITHUB_APP_PRIVATE_KEY", "")
    ).decode("utf-8")
    GITHUB_API_BASE_URL = os.getenv("GITHUB_API_BASE_URL", "https://api.github.com")
    GITHUB_ORG = os.getenv("GITHUB_ORG", "digital-land")
    SAFE_URLS = set(os.getenv("SAFE_URLS", "").split(","))
    S3_BUCKET_URL = (
        "https://digital-land-production-collection-dataset.s3.eu-west-2.amazonaws.com"
    )
    # Config repo branch to commit to. If/when this application is used
    # to edit config then change to push to main branch - until then default to update-test
    CONFIG_REPO_BRANCH = os.getenv("CONFIG_REPO_BRANCH", "config-manager-update")
    ENVIRONMENT = os.getenv("ENVIRONMENT", "local").lower()

    # Short, temporary block on a dispatched submission's entity numbers against a
    # concurrent same-collection submission. It only bridges the window between
    # dispatch and the commit landing on the branch - after which the GitHub compare
    # check (the main guard) catches the change - so a few minutes is enough, and
    # kept short so a failed/abandoned submission doesn't lock those numbers for long.
    ENTITY_CLAIM_TTL_SECONDS = int(os.getenv("ENTITY_CLAIM_TTL_SECONDS", str(10 * 60)))

    CACHE_TYPE = "SimpleCache"
    CACHE_DEFAULT_TIMEOUT = 300

    # Paged API fetches (response details, platform entities) run their pages in
    # parallel. Timeout is per page and must stay well under the CDN's 30s origin
    # timeout so one slow page can't use up the whole page budget.
    HTTP_PAGE_MAX_WORKERS = int(os.getenv("HTTP_PAGE_MAX_WORKERS", "8"))
    HTTP_PAGE_TIMEOUT = int(os.getenv("HTTP_PAGE_TIMEOUT", "10"))

    # Planning Data base URL
    PLANNING_BASE_URL = os.getenv("PLANNING_URL", "https://www.planning.data.gov.uk")

    # Datasette base URL
    DATASETTE_BASE_URL = os.getenv(
        "DATASETTE_BASE_URL", "https://datasette.planning.data.gov.uk/digital-land"
    )

    # Provision data source
    PROVISION_CSV_URL = os.getenv(
        "PROVISION_CSV_URL",
        "https://raw.githubusercontent.com/digital-land/specification/refs/heads/main/specification/provision.csv",
    )

    # Dataset field specification
    DATASET_FIELD_CSV_URL = os.getenv(
        "DATASET_FIELD_CSV_URL",
        "https://raw.githubusercontent.com/digital-land/specification/refs/heads/main/specification/dataset-field.csv",
    )

    # Dataset and collection specification
    DATASET_CSV_URL = os.getenv(
        "DATASET_CSV_URL",
        "https://raw.githubusercontent.com/digital-land/specification/refs/heads/main/specification/dataset.csv",
    )

    # Sentry error reporting. The DSN is injected as a secret by terraform
    # (/${stage}/config-manager/sentry_dsn), so Sentry stays off wherever the DSN
    # isn't set - local dev included, unless you put one in your .env.
    SENTRY_DSN = os.getenv("SENTRY_DSN")
    SENTRY_ENABLED = os.getenv("SENTRY_ENABLED", "true").lower() == "true"
    # Sample rates are kept low - this is a low-traffic internal app and traces are
    # only for performance work. Errors are always sent in full regardless of these.
    SENTRY_TRACES_SAMPLE_RATE = float(os.getenv("SENTRY_TRACING_SAMPLE_RATE", "0.01"))
    SENTRY_PROFILES_SAMPLE_RATE = float(
        os.getenv("SENTRY_PROFILES_SAMPLE_RATE", "0.01")
    )
    SENTRY_DEBUG = os.getenv("SENTRY_DEBUG", "false").lower() == "true"
    SENTRY_RELEASE = os.getenv("GIT_COMMIT")


class DevelopmentConfig(Config):
    DEBUG = True
    ENV = "development"
    AUTHENTICATION_ON = os.getenv("AUTHENTICATION_ON", "false").lower() == "true"
    SESSION_COOKIE_SECURE = False
    WTF_CSRF_ENABLED = False
    SAFE_URLS = {"localhost:5000"}

    # Commit dev submissions to a separate long-lived branch so they never touch the
    # production config-manager-update branch (which auto-merges to main). Still
    # overridable via the CONFIG_REPO_BRANCH env var.
    CONFIG_REPO_BRANCH = os.getenv("CONFIG_REPO_BRANCH", "test-config-manager-update")

    # Override to load private key from file path for development
    _key_path = os.getenv("GITHUB_APP_PRIVATE_KEY_PATH")
    if _key_path and os.path.exists(_key_path):
        with open(_key_path, "r") as f:
            GITHUB_APP_PRIVATE_KEY = f.read()


class TestConfig(Config):
    ENV = "test"
    AUTHENTICATION_ON = False
    ALB_ARN = None
    DEBUG = True
    TESTING = True
    SECRET_KEY = "testing"
    SQLALCHEMY_DATABASE_URI = "sqlite:///:memory:"
    SENTRY_ENABLED = False


def configure_auth_signing_key(config):
    """Validate after selecting the config, so local auth bypass needs no key."""
    encoded_key = config.get("AUTH_JWT_PRIVATE_KEY")
    if not encoded_key:
        if config.get("AUTHENTICATION_ON", True):
            raise ValueError(
                "AUTH_JWT_PRIVATE_KEY is required when authentication is enabled"
            )
        return
    try:
        key = load_pem_private_key(
            base64.b64decode(encoded_key, validate=True), password=None
        )
        if not isinstance(key, RSAPrivateKey) or key.key_size < 2048:
            raise ValueError("Not an RSA private key")
    except (ValueError, TypeError, UnsupportedAlgorithm):
        raise ValueError(
            "AUTH_JWT_PRIVATE_KEY must be a valid base64-encoded "
            "unencrypted RSA private key in PEM format of at least 2048 bits"
        ) from None
    config["AUTH_JWT_PRIVATE_KEY"] = key


def validate_internal_access_config(config):
    if not config.get("AUTHENTICATION_ON", True):
        return
    required = ["INTERNAL_ACCESS_CLIENT_ID"]
    urls = ["INTERNAL_ACCESS_ISSUER"]
    arn = config.get("ALB_ARN")
    if arn is not None:
        if not re.fullmatch(
            r"arn:aws:elasticloadbalancing:[a-z0-9-]+:[0-9]{12}:"
            r"loadbalancer/app/[a-zA-Z0-9-]+/[a-f0-9]{16}",
            arn,
        ):
            raise ValueError("ALB_ARN must identify an application load balancer")
        cookie = config["INTERNAL_ACCESS_ALB_COOKIE_NAME"]
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", cookie) or cookie == config.get(
            "SESSION_COOKIE_NAME"
        ):
            raise ValueError("Invalid INTERNAL_ACCESS_ALB_COOKIE_NAME")
    else:
        required.append("INTERNAL_ACCESS_CLIENT_SECRET")
        urls.append("INTERNAL_ACCESS_CALLBACK_URL")
    for name in required:
        if not config.get(name):
            raise ValueError(f"{name} is required when authentication is enabled")
    for name in urls:
        value = config.get(name) or ""
        try:
            url = urlsplit(value)
            local_callback = (
                name == "INTERNAL_ACCESS_CALLBACK_URL"
                and config.get("ENV") in {"development", "test"}
                and url.scheme == "http"
                and url.hostname in {"localhost", "127.0.0.1"}
            )
            valid = (
                bool(url.hostname)
                and (url.scheme == "https" or local_callback)
                and not (url.username or url.password or url.query or url.fragment)
                and not any(c.isspace() for c in value)
            )
            if name == "INTERNAL_ACCESS_CALLBACK_URL":
                valid = valid and url.path == "/auth/authorize"
        except ValueError:
            valid = False
        if not valid:
            raise ValueError(
                f"{name} must be a valid HTTPS URL (callback path: /auth/authorize)"
            )


def get_request_api_endpoint():
    """
    Returns an explicit async request backend API endpoint when configured,
    otherwise selects one based on the ENVIRONMENT variable.
    ENVIRONMENT: local | development | staging | production
    Default environment is local
    """
    override = os.getenv("REQUEST_API_BASE_URL")
    if override:
        return override.rstrip("/")

    env = os.getenv("ENVIRONMENT", "local").lower()

    mapping = {
        "local": "http://localhost:8000",
        "development": "https://pub-async.development.planning.data.gov.uk",
        "staging": "https://pub-async.staging.planning.data.gov.uk",
        "production": "https://pub-async.planning.data.gov.uk",
    }

    return mapping.get(env, mapping["local"])

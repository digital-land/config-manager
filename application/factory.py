# -*- coding: utf-8 -*-
"""
Flask app factory class
"""

# import os.path
import logging
import sentry_sdk
from flask import Flask
from flask.cli import load_dotenv

from application.db.models import *  # noqa

load_dotenv()


DIGITAL_LAND_GITHUB_URL = "https://raw.githubusercontent.com/digital-land"

SELF = "'self'"
NONE = "'none'"
# MapLibre is loaded from unpkg by map.js; pin the allowance to that version.
MAPLIBRE = "https://unpkg.com/maplibre-gl@3.6.2/"
MAPTILER = "https://api.maptiler.com"
# Loaded by the digital-land-frontend base layout's analytics block.
GOOGLE_ANALYTICS = "https://www.google-analytics.com"

# Inline <script> and <style> elements must carry nonce="{{ csp_nonce() }}";
# Talisman appends the per-request nonce to script-src and style-src.
CONTENT_SECURITY_POLICY = {
    "default-src": SELF,
    "script-src": [SELF, MAPLIBRE, GOOGLE_ANALYTICS],
    "style-src": [SELF, MAPLIBRE],
    # Templates still use style="" attributes widely. Attribute styles cannot
    # run script, so allow them without weakening <style> elements.
    "style-src-attr": "'unsafe-inline'",
    "img-src": [SELF, "data:", "blob:", MAPTILER, GOOGLE_ANALYTICS],
    "font-src": SELF,
    "connect-src": [SELF, MAPTILER, GOOGLE_ANALYTICS],
    # MapLibre renders tiles in blob: web workers.
    "worker-src": [SELF, "blob:"],
    "child-src": [SELF, "blob:"],
    "object-src": NONE,
    "base-uri": SELF,
    "form-action": SELF,
    "frame-ancestors": NONE,
}


def configure_logging(app):
    """
    Configure logging for the application
    """
    # Set up logging format
    log_format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    formatter = logging.Formatter(log_format)

    # Configure root logger
    root_logger = logging.getLogger()

    # Set log level based on environment
    if app.config.get("TESTING"):
        log_level = logging.DEBUG
    elif app.config.get("DEBUG"):
        log_level = logging.DEBUG
    else:
        log_level = logging.INFO

    root_logger.setLevel(log_level)

    # Console handler
    if not root_logger.handlers:
        console_handler = logging.StreamHandler()
        console_handler.setLevel(log_level)
        console_handler.setFormatter(formatter)
        root_logger.addHandler(console_handler)

    # Configure application logger
    app.logger.setLevel(log_level)


def _filter_alb_headers(event, hint):
    if event.get("tags", {}).get("alb_auth_failure"):
        # A rejected request can still carry private form and query values.
        event.pop("request", None)
        event.pop("breadcrumbs", None)
        return event
    headers = event.get("request", {}).get("headers", {})
    for name in headers:
        if name.lower().startswith("x-amzn-oidc-"):
            headers[name] = "[Filtered]"
    return event


def register_sentry(app):
    """
    Initialise Sentry error reporting, if a DSN has been configured
    """
    dsn = app.config.get("SENTRY_DSN")

    if not app.config.get("SENTRY_ENABLED") or not dsn:
        app.logger.info("Sentry is not enabled - no errors will be reported")
        return

    sentry_sdk.init(
        dsn=dsn,
        environment=app.config.get("ENVIRONMENT"),
        release=app.config.get("SENTRY_RELEASE"),
        traces_sample_rate=app.config.get("SENTRY_TRACES_SAMPLE_RATE"),
        profiles_sample_rate=app.config.get("SENTRY_PROFILES_SAMPLE_RATE"),
        debug=app.config.get("SENTRY_DEBUG"),
        enable_logs=True,
        before_send=_filter_alb_headers,
        before_send_transaction=_filter_alb_headers,
        include_local_variables=False,
        # send_default_pii is left off (the SDK default). Turning it on would not
        # identify the user anyway - Sentry's Flask integration reads the user from
        # flask_login, which this app doesn't use - but it would attach cookies,
        # and our signed-cookie session carries a replayable login.
    )

    app.logger.info(
        "Sentry enabled for environment '%s'", app.config.get("ENVIRONMENT")
    )


def create_app(config_filename):
    """
    App factory function
    """
    app = Flask(__name__)
    app.config.from_object(config_filename)
    from config.config import (
        configure_auth_signing_key,
        validate_internal_access_config,
    )

    configure_auth_signing_key(app.config)
    validate_internal_access_config(app.config)
    app.config["SEND_FILE_MAX_AGE_DEFAULT"] = 10

    configure_logging(app)
    register_sentry(app)

    register_blueprints(app)
    register_context_processors(app)
    register_templates(app)
    register_filters(app)
    register_extensions(app)

    # get_specification(app)

    return app


def register_blueprints(app):
    """
    Import and register blueprints
    """

    from application.blueprints.base.views import base

    app.register_blueprint(base)

    from application.blueprints.auth.views import auth_bp

    app.register_blueprint(auth_bp)

    from application.blueprints.datamanager.router import (
        assign_entities_bp,
        datamanager_bp,
    )

    app.register_blueprint(datamanager_bp)
    app.register_blueprint(assign_entities_bp)


def register_context_processors(app):
    """
    Add template context variables and functions
    """

    from flask import has_request_context, request

    def base_context_processor():
        # govuk_frontend_jinja's page template reads cspNonce for its inline
        # js-enabled script; Talisman sets request.csp_nonce per request.
        nonce = getattr(request, "csp_nonce", None) if has_request_context() else None
        return {"assetPath": "/static", "cspNonce": nonce}

    app.context_processor(base_context_processor)


def register_filters(app):
    from digital_land_frontend.filters import (
        commanum_filter,
        hex_to_rgb_string_filter,
        make_link_filter,
    )

    from application.filters import (
        clean_int_filter,
        days_since,
        remove_query_param_filter,
        render_field_value,
        split_filter,
    )

    app.add_template_filter(commanum_filter, name="commanum")
    app.add_template_filter(hex_to_rgb_string_filter, name="hex_to_rgb")
    app.add_template_filter(make_link_filter, name="makelink")
    app.add_template_filter(render_field_value, name="render_field_value")
    app.add_template_filter(split_filter, name="split")
    app.add_template_filter(clean_int_filter, name="to_int")
    app.add_template_filter(days_since, name="days_since")
    app.add_template_filter(remove_query_param_filter, name="remove_query_param")


def register_extensions(app):
    """
    Import and register flask extensions and initialize with app object
    """
    from authlib.integrations.flask_client import OAuth
    from application.extensions import cache, db, migrate, talisman

    cache.init_app(app)

    db.init_app(app)
    migrate.init_app(app)
    oauth = OAuth(app)

    from flask_sslify import SSLify

    sslify = SSLify(app, skips=["health"])  # noqa

    oauth.register(
        name="internal_access",
        client_id=app.config["INTERNAL_ACCESS_CLIENT_ID"],
        client_secret=app.config["INTERNAL_ACCESS_CLIENT_SECRET"],
        server_metadata_url=app.config["INTERNAL_ACCESS_ISSUER"].rstrip("/")
        + "/.well-known/openid-configuration",
        client_kwargs={
            "scope": "openid email profile",
            "code_challenge_method": "S256",
            "token_endpoint_auth_method": "client_secret_basic",
            "default_timeout": 10,
        },
    )

    is_production = app.config["ENV"] == "production"
    talisman.init_app(
        app,
        force_https=is_production,
        strict_transport_security=is_production,
        session_cookie_secure=app.config.get("SESSION_COOKIE_SECURE", True),
        content_security_policy=CONTENT_SECURITY_POLICY,
        content_security_policy_nonce_in=["script-src", "style-src"],
        content_security_policy_report_only=app.config.get("CSP_REPORT_ONLY", False),
        content_security_policy_report_uri=app.config.get("CSP_REPORT_URI"),
    )


def register_templates(app):
    """
    Register templates from packages
    """
    from jinja2 import ChoiceLoader, PackageLoader, PrefixLoader

    multi_loader = ChoiceLoader(
        [
            app.jinja_loader,
            PrefixLoader(
                {
                    "govuk_frontend_jinja": PackageLoader("govuk_frontend_jinja"),
                    "digital-land-frontend": PackageLoader("digital_land_frontend"),
                }
            ),
        ]
    )
    app.jinja_loader = multi_loader

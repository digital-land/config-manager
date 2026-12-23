import re
from pathlib import Path

import pytest

from application.factory import create_app

TEMPLATES = Path(__file__).resolve().parents[2] / "application" / "templates"

INLINE_TAG = re.compile(r"<(script|style)\b([^>]*)>", re.IGNORECASE)
EVENT_HANDLER_ATTR = re.compile(r"\son[a-z]+\s*=", re.IGNORECASE)


def _header_nonce(policy):
    match = re.search(r"script-src [^;]*'nonce-([^']+)'", policy)
    assert match, f"no script-src nonce in policy: {policy}"
    return match.group(1)


def _directive(policy, name):
    for part in policy.split(";"):
        part = part.strip()
        if part.split(" ", 1)[0] == name:
            return part
    return None


@pytest.mark.parametrize("path", ["/", "/roadmap"])
def test_pages_send_enforcing_csp(client, path):
    response = client.get(path)

    assert response.status_code == 200
    policy = response.headers.get("Content-Security-Policy")
    assert policy, "Content-Security-Policy header missing"
    assert "Content-Security-Policy-Report-Only" not in response.headers
    assert _directive(policy, "default-src") == "default-src 'self'"
    assert _directive(policy, "object-src") == "object-src 'none'"
    assert _directive(policy, "base-uri") == "base-uri 'self'"
    assert _directive(policy, "frame-ancestors") == "frame-ancestors 'none'"
    script_src = _directive(policy, "script-src")
    assert "'unsafe-inline'" not in script_src
    assert "'unsafe-eval'" not in script_src


def test_error_pages_send_csp(client):
    response = client.get("/static/does-not-exist.css")

    assert response.status_code == 404
    assert "Content-Security-Policy" in response.headers


@pytest.mark.parametrize("path", ["/", "/roadmap"])
def test_rendered_inline_scripts_and_styles_carry_the_request_nonce(client, path):
    response = client.get(path)
    nonce = _header_nonce(response.headers["Content-Security-Policy"])
    html = response.get_data(as_text=True)

    inline_tags = [
        (tag, attrs)
        for tag, attrs in INLINE_TAG.findall(html)
        if "src=" not in attrs.lower()
    ]
    assert inline_tags, "expected the layout to render inline script/style"
    for tag, attrs in inline_tags:
        assert f'nonce="{nonce}"' in attrs, f"<{tag}{attrs}> has no matching nonce"


def test_nonce_changes_per_request(client):
    first = _header_nonce(client.get("/").headers["Content-Security-Policy"])
    second = _header_nonce(client.get("/").headers["Content-Security-Policy"])

    assert first != second


def _template_files():
    return sorted(TEMPLATES.rglob("*.html"))


@pytest.mark.parametrize(
    "template", _template_files(), ids=lambda p: str(p.relative_to(TEMPLATES))
)
def test_templates_have_no_un_nonced_inline_code(template):
    source = template.read_text()

    for tag, attrs in INLINE_TAG.findall(source):
        if "src=" in attrs.lower():
            continue
        assert (
            "csp_nonce()" in attrs
        ), f"<{tag}{attrs}> in {template.name} needs a nonce"

    handlers = [
        line.strip()
        for line in source.splitlines()
        if "<" in line and EVENT_HANDLER_ATTR.search(line)
    ]
    assert not handlers, f"inline event handlers are blocked by CSP: {handlers}"


def test_report_only_mode_can_be_enabled(monkeypatch):
    # The Talisman extension is a module-level singleton, so restore the
    # default (enforcing) configuration afterwards for the other tests.
    from config.config import TestConfig

    monkeypatch.setattr(TestConfig, "CSP_REPORT_ONLY", True, raising=False)
    monkeypatch.setattr(
        TestConfig, "CSP_REPORT_URI", "https://csp.example.test/report", raising=False
    )
    try:
        app = create_app("config.TestConfig")
        response = app.test_client().get("/roadmap")

        policy = response.headers.get("Content-Security-Policy-Report-Only")
        assert policy
        assert "report-uri https://csp.example.test/report" in policy
        assert "Content-Security-Policy" not in response.headers
    finally:
        monkeypatch.undo()
        create_app("config.TestConfig")

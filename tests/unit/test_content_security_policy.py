import re
from pathlib import Path

import pytest

TEMPLATES = Path(__file__).resolve().parents[2] / "application" / "templates"
INLINE_TAG = re.compile(r"<(?:script|style)\b([^>]*)>")


def test_csp_header_is_sent(client):
    policy = client.get("/roadmap").headers["Content-Security-Policy"]

    assert "default-src 'self'" in policy
    assert "'unsafe-inline'" not in policy.split("script-src")[1].split(";")[0]


def test_inline_scripts_and_styles_carry_the_header_nonce(client):
    response = client.get("/roadmap")
    nonce = re.search(r"'nonce-([^']+)'", response.headers["Content-Security-Policy"])
    inline = [
        attrs
        for attrs in INLINE_TAG.findall(response.get_data(as_text=True))
        if "src=" not in attrs
    ]

    assert inline
    assert all(f'nonce="{nonce.group(1)}"' in attrs for attrs in inline)


@pytest.mark.parametrize(
    "template", sorted(TEMPLATES.rglob("*.html")), ids=lambda p: p.name
)
def test_templates_have_no_inline_code_without_a_nonce(template):
    source = template.read_text()

    for attrs in INLINE_TAG.findall(source):
        assert "src=" in attrs or "csp_nonce()" in attrs
    assert not re.search(r"<[^>]*\son[a-z]+=", source), "inline handlers are blocked"

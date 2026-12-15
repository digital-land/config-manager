import asyncio
import socket
from unittest.mock import patch

import httpx
import pytest

from application.blueprints.datamanager.services import doc_crawler as crawler

from application.blueprints.datamanager.services.doc_crawler import (
    _hrefs_match,
    check_endpoint_in_doc,
    is_gov_uk_url,
)

# Use unique (doc_url, endpoint_url) pairs per test to avoid @cache.memoize
# collisions across tests (app fixture is session-scoped, so cache persists).
DOC_URL = "https://www.example.gov.uk/data/"
NON_GOV_DOC_URL = "https://www.council.org.uk/data/"
ENDPOINT_URL = "https://maps.example.gov.uk/server/rest/services/data.geojson"


class TestIsGovUkUrl:
    def test_gov_uk_apex(self):
        assert is_gov_uk_url("https://gov.uk/data") is True

    def test_subdomain_of_gov_uk(self):
        assert is_gov_uk_url("https://www.example.gov.uk/page") is True

    def test_non_gov_uk_domain(self):
        assert is_gov_uk_url("https://www.council.org.uk/page") is False

    def test_empty_string(self):
        assert is_gov_uk_url("") is False

    def test_none(self):
        assert is_gov_uk_url(None) is False

    def test_gov_uk_in_path_not_hostname(self):
        # hostname is arcgis.com, not gov.uk
        assert is_gov_uk_url("https://arcgis.com/gov.uk/stuff") is False


class TestHrefsMatch:
    def test_exact_match(self):
        assert _hrefs_match(ENDPOINT_URL, ENDPOINT_URL, DOC_URL) is True

    def test_relative_href_resolves_to_endpoint(self):
        # relative path resolved against DOC_URL gives ENDPOINT_URL
        relative = "/server/rest/services/data.geojson"
        resolved_endpoint = (
            "https://www.example.gov.uk/server/rest/services/data.geojson"
        )
        assert _hrefs_match(relative, resolved_endpoint, DOC_URL) is True

    def test_path_only_match(self):
        endpoint = "https://maps.example.gov.uk/downloads/file/3149/data.csv"
        assert _hrefs_match("/downloads/file/3149/data.csv", endpoint, DOC_URL) is True

    def test_absolute_href_path_matches_endpoint_path(self):
        href = "https://other.example.gov.uk/server/rest/services/data.geojson"
        assert _hrefs_match(href, ENDPOINT_URL, DOC_URL) is True

    def test_no_match(self):
        assert (
            _hrefs_match("https://unrelated.com/other", ENDPOINT_URL, DOC_URL) is False
        )


class TestCheckEndpointInDoc:
    """
    Covers the five accordion colour-logic scenarios:

    | Doc gov.uk? | Found? | Access error? | Endpoint gov.uk? | Colour |
    |-------------|--------|---------------|------------------|--------|
    | any         | any    | any           | —  (no URL)      | —      |  → Missing URL error
    | ✗           | any    | any           | any              | Red    |  → found/not-found, non-gov.uk doc
    | ✓           | ✓      | —             | —                | Green  |  → found
    | ✓           | ✗      | ✓             | —                | Orange |  → access error
    | ✓           | ✗      | ✗             | ✓                | Orange |  → not found, gov.uk endpoint
    | ✓           | ✗      | ✗             | ✗                | Red    |  → not found, non-gov.uk endpoint
    """

    def test_missing_documentation_url_returns_error(self, app):
        with app.app_context():
            result = check_endpoint_in_doc("", ENDPOINT_URL)
        assert result["found"] is False
        assert result["error"] == "Missing URL"

    def test_missing_endpoint_url_returns_error(self, app):
        with app.app_context():
            result = check_endpoint_in_doc(DOC_URL, "")
        assert result["found"] is False
        assert result["error"] == "Missing URL"

    def test_endpoint_found_in_doc_green(self, app):
        """doc gov.uk + endpoint found → Green"""
        doc = "https://www.example.gov.uk/data/found/"
        ep = "https://maps.example.gov.uk/layer-found.geojson"
        html = f'<html><body><a href="{ep}">link</a></body></html>'
        with patch.object(crawler, "_fetch_document", return_value=html):
            with app.app_context():
                result = check_endpoint_in_doc(doc, ep)
        assert result["found"] is True
        assert result["matched_href"] == ep
        assert result["error"] is None

    def test_access_error_returns_error_string_orange(self, app):
        """doc gov.uk + HTTP error → Orange (access error)"""
        doc = "https://www.example.gov.uk/data/access-error/"
        ep = "https://maps.example.gov.uk/layer-access-error.geojson"
        exc = httpx.HTTPStatusError(
            "Forbidden", request=httpx.Request("GET", doc), response=httpx.Response(403)
        )
        with patch.object(crawler, "_fetch_document", side_effect=exc):
            with app.app_context():
                result = check_endpoint_in_doc(doc, ep)
        assert result["found"] is False
        assert result["error"] is not None
        assert "403" in result["error"]

    def test_timeout_returns_error_string_orange(self, app):
        """doc gov.uk + timeout → Orange (access error)"""
        doc = "https://www.example.gov.uk/data/timeout/"
        ep = "https://maps.example.gov.uk/layer-timeout.geojson"
        with patch.object(crawler, "_fetch_document", side_effect=TimeoutError()):
            with app.app_context():
                result = check_endpoint_in_doc(doc, ep)
        assert result["found"] is False
        assert result["error"] is not None

    def test_endpoint_not_found_gov_uk_endpoint_orange(self, app):
        """doc gov.uk + not found + endpoint gov.uk → Orange"""
        doc = "https://www.example.gov.uk/data/not-found-govuk/"
        ep = "https://maps.example.gov.uk/layer-govuk-notfound.geojson"
        html = "<html><body><a href='https://other.example.gov.uk/unrelated'>x</a></body></html>"
        with patch.object(crawler, "_fetch_document", return_value=html):
            with app.app_context():
                result = check_endpoint_in_doc(doc, ep)
        assert result["found"] is False
        assert result["error"] is None
        # Caller checks is_gov_uk_url(endpoint_url) to determine Orange vs Red
        assert is_gov_uk_url(ep) is True

    def test_endpoint_not_found_non_gov_uk_endpoint_red(self, app):
        """doc gov.uk + not found + non-gov.uk endpoint → Red"""
        doc = "https://www.example.gov.uk/data/not-found-nongov/"
        ep = "https://services.arcgis.com/data/layer-nongov.geojson"
        html = "<html><body><a href='https://other.example.gov.uk/unrelated'>x</a></body></html>"
        with patch.object(crawler, "_fetch_document", return_value=html):
            with app.app_context():
                result = check_endpoint_in_doc(doc, ep)
        assert result["found"] is False
        assert result["error"] is None
        assert is_gov_uk_url(ep) is False

    def test_non_gov_uk_doc_url_endpoint_found_still_red(self, app):
        """non-gov.uk doc + found → Red (caller checks is_gov_uk_url(doc_url))"""
        doc = "https://www.council.org.uk/data/found/"
        ep = "https://maps.example.gov.uk/layer-nongov-doc-found.geojson"
        html = f'<html><body><a href="{ep}">link</a></body></html>'
        with patch.object(crawler, "_fetch_document", return_value=html):
            with app.app_context():
                result = check_endpoint_in_doc(doc, ep)
        assert result["found"] is True
        # Caller checks is_gov_uk_url(doc_url) to determine the Red override
        assert is_gov_uk_url(doc) is False

    def test_non_gov_uk_doc_url_endpoint_not_found_red(self, app):
        """non-gov.uk doc + not found → Red"""
        doc = "https://www.council.org.uk/data/not-found/"
        ep = "https://maps.example.gov.uk/layer-nongov-doc-notfound.geojson"
        html = "<html><body><a href='https://unrelated.org.uk/page'>x</a></body></html>"
        with patch.object(crawler, "_fetch_document", return_value=html):
            with app.app_context():
                result = check_endpoint_in_doc(doc, ep)
        assert result["found"] is False
        assert result["error"] is None
        assert is_gov_uk_url(doc) is False


PUBLIC = "93.184.216.34"


def lookup(*addresses):
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 443)) for ip in addresses]


def fetch(handler, *answers):
    transport = httpx.MockTransport(handler)
    with patch("socket.getaddrinfo", side_effect=answers), patch.object(
        httpx.AsyncHTTPTransport, "handle_async_request", transport.handle_async_request
    ):
        return check_endpoint_in_doc.uncached(DOC_URL, ENDPOINT_URL)


@pytest.mark.parametrize("address", ["127.0.0.1", "10.0.0.1", "::1", "169.254.1.2"])
def test_rejects_nonpublic_and_mixed_answers(address):
    def unexpected(request):
        pytest.fail("No connection expected")

    assert fetch(unexpected, lookup(PUBLIC, address))["error"]


@pytest.mark.parametrize("target, allowed", [("127.0.0.1", False), (PUBLIC, True)])
def test_redirect_rechecks_destination_and_pins_connection(target, allowed):
    def respond(request):
        assert set(request.extensions["timeout"].values()) == {
            crawler._DOC_CRAWLER_TIMEOUT
        }
        assert request.url.host == PUBLIC
        assert request.headers["host"] == "www.example.gov.uk"
        assert request.extensions["sni_hostname"] == "www.example.gov.uk"
        if request.url.path == "/data/":
            return httpx.Response(302, headers={"Location": "/next"})
        return httpx.Response(
            200,
            stream=httpx.ByteStream(b'<a href="/server/rest/services/data.geojson">'),
        )

    result = fetch(respond, lookup(PUBLIC), lookup(target))
    assert result["found"] is allowed
    assert bool(result["error"]) is not allowed


@pytest.mark.parametrize("error", [httpx.ConnectError, httpx.ConnectTimeout])
def test_connection_failure_tries_next_validated_address(error, monkeypatch):
    monkeypatch.setattr(crawler, "_DOC_CRAWLER_TIMEOUT", 0.5)
    attempts = []

    async def respond(request):
        attempts.append(request.url.host)
        if len(attempts) == 1:
            if error is httpx.ConnectTimeout:
                # MockTransport does not enforce HTTPX's connect timeout.
                await asyncio.sleep(request.extensions["timeout"]["connect"])
            raise error("unreachable")
        return httpx.Response(200, stream=httpx.ByteStream(b"ok"))

    addresses = ["2606:4700:4700::1111", PUBLIC]
    assert fetch(respond, lookup(*addresses))["error"] is None
    assert attempts == addresses


@pytest.mark.parametrize(
    "target, domain, expected",
    [
        ("/data/next", "", "session=abc"),
        ("/other", "", None),
        ("http://www.example.gov.uk/data/next", "", None),
        ("https://sub.www.example.gov.uk/data/next", "", None),
        (
            "https://maps.example.gov.uk/data/next",
            "; Domain=example.gov.uk",
            "session=abc",
        ),
        ("https://other.example.org/data/next", "", None),
    ],
)
def test_redirect_cookie_scope_uses_original_url(target, domain, expected):
    def respond(request):
        if request.url.path == "/data/":
            return httpx.Response(
                302,
                headers={
                    "Location": target,
                    "Set-Cookie": f"session=abc; Secure; Path=/data/{domain}",
                },
            )
        assert request.headers.get("cookie") == expected
        return httpx.Response(200, stream=httpx.ByteStream(b"ok"))

    assert fetch(respond, lookup(PUBLIC), lookup(PUBLIC))["error"] is None


def test_bounds_stream_before_parsing(monkeypatch):
    monkeypatch.setattr(crawler, "_MAX_BYTES", 12)

    class LargeBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"12345678"
            yield b"12345678"
            pytest.fail("Read past limit")

    assert fetch(
        lambda request: httpx.Response(200, stream=LargeBody()), lookup(PUBLIC)
    )["error"]


def test_rejects_unrequested_compression():
    response = httpx.Response(
        200, headers={"Content-Encoding": "gzip"}, stream=httpx.ByteStream(b"")
    )
    assert fetch(lambda request: response, lookup(PUBLIC))["error"]


def test_bounds_links(monkeypatch):
    monkeypatch.setattr(crawler, "_MAX_LINKS", 1)
    body = httpx.ByteStream(b'<a href="/one"><a href="/two">')
    assert fetch(lambda request: httpx.Response(200, stream=body), lookup(PUBLIC))[
        "error"
    ]


def test_deadline_includes_slow_responses(monkeypatch):
    monkeypatch.setattr(crawler, "_DOC_CRAWLER_TIMEOUT", 0.05)

    async def slow(request):
        await asyncio.sleep(0.2)
        return httpx.Response(200, stream=httpx.ByteStream(b""))

    assert fetch(slow, lookup(PUBLIC))["error"] == "Request timed out"

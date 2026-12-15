import asyncio
import ipaddress
import logging
import socket
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing
from html.parser import HTMLParser
from http.cookiejar import CookieJar, DefaultCookiePolicy
from urllib.parse import urljoin, urlparse

import httpx

from application.extensions import cache

logger = logging.getLogger(__name__)

_DOC_CRAWLER_TIMEOUT = 10
_MAX_BYTES = 2 * 1024 * 1024
_MAX_LINKS = 10000
_MAX_REDIRECTS = 5
# asyncio.run waits for its default executor at shutdown. A bounded, shared
# resolver lets a request time out even if the OS resolver is still waiting.
_RESOLVER = ThreadPoolExecutor(max_workers=4)


async def _public_addresses(url):
    if (
        url.scheme not in ("http", "https")
        or not url.host
        or url.userinfo
        or "%" in url.host
    ):
        raise ValueError("Invalid documentation URL")
    answers = await asyncio.get_running_loop().run_in_executor(
        _RESOLVER,
        socket.getaddrinfo,
        url.raw_host.decode(),
        url.port,
        0,
        socket.SOCK_STREAM,
    )
    addresses = list(dict.fromkeys(address[0] for *_, address in answers))
    if not addresses:
        raise ValueError("No public address")
    for address in addresses:
        ip = ipaddress.ip_address(address)
        if not ip.is_global or ip.is_multicast or ip.is_reserved:
            raise ValueError("Non-public documentation address")
    return addresses


class _PublicTransport(httpx.AsyncHTTPTransport):
    def __init__(self, deadline):
        super().__init__(trust_env=False)
        self._deadline = deadline

    async def handle_async_request(self, request):
        # Pin only the connection. HTTPX must see the original URL for cookies.
        addresses = await _public_addresses(request.url)
        for index, address in enumerate(addresses):
            attempts_left = len(addresses) - index
            timeouts = request.extensions["timeout"].copy()
            if attempts_left > 1:
                remaining = self._deadline - asyncio.get_running_loop().time()
                # HTTPX applies the connect timeout separately to TCP and TLS.
                phases = 2 if request.url.scheme == "https" else 1
                timeouts["connect"] = max(0, remaining) / (attempts_left * phases)
            pinned = httpx.Request(
                request.method,
                request.url.copy_with(host=address),
                headers=request.headers,
                stream=request.stream,
                extensions={
                    **request.extensions,
                    "timeout": timeouts,
                    "sni_hostname": request.url.raw_host.decode(),
                },
            )
            try:
                return await super().handle_async_request(pinned)
            except (httpx.ConnectError, httpx.ConnectTimeout):
                if attempts_left == 1:
                    raise


async def _fetch_document(documentation_url):
    url = httpx.URL(documentation_url)
    cookies = CookieJar(
        DefaultCookiePolicy(strict_ns_domain=DefaultCookiePolicy.DomainStrictNonDomain)
    )
    async with asyncio.timeout(_DOC_CRAWLER_TIMEOUT) as deadline:
        for _ in range(_MAX_REDIRECTS + 1):
            # Pass the jar directly to preserve its host-only cookie policy.
            request = httpx.Request(
                "GET",
                url,
                cookies=cookies,
                headers={
                    "Accept-Encoding": "identity",
                    "User-Agent": "digital-land-config-manager/1.0",
                },
            )
            async with httpx.AsyncClient(
                transport=_PublicTransport(deadline.when()),
                trust_env=False,
                cookies=cookies,
                timeout=_DOC_CRAWLER_TIMEOUT,
            ) as client:
                response = await client.send(request, stream=True)
                async with aclosing(response):
                    if response.has_redirect_location:
                        url = url.join(response.headers["location"])
                        continue
                    response.raise_for_status()
                    encoding = response.headers.get("content-encoding", "identity")
                    if encoding.lower() != "identity":
                        raise ValueError("Unsupported documentation encoding")
                    body = bytearray()
                    async for chunk in response.aiter_raw():
                        if len(body) + len(chunk) > _MAX_BYTES:
                            raise ValueError("Documentation too large")
                        body.extend(chunk)
                    return body.decode(response.encoding or "utf-8", errors="replace")
    raise ValueError("Too many documentation redirects")


def is_gov_uk_url(url):
    """Return True if url's hostname is gov.uk or a subdomain of gov.uk."""
    if not url:
        return False
    try:
        hostname = urlparse(url).hostname or ""
        return hostname == "gov.uk" or hostname.endswith(".gov.uk")
    except Exception:
        return False


class _HrefCollector(HTMLParser):
    def __init__(self):
        super().__init__()
        self.hrefs = []

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            for name, value in attrs:
                if name == "href" and value:
                    if len(self.hrefs) >= _MAX_LINKS:
                        raise ValueError("Too many documentation links")
                    self.hrefs.append(value.strip())


def _hrefs_match(href, endpoint_url, documentation_url):
    """Return True if href resolves to endpoint_url under any matching strategy."""
    endpoint_parsed = urlparse(endpoint_url)
    endpoint_path = endpoint_parsed.path

    # Exact full URL match
    if href == endpoint_url:
        return True

    # Resolve relative href against documentation URL and compare
    try:
        resolved = urljoin(documentation_url, href)
        if resolved == endpoint_url:
            return True
    except Exception:
        pass

    # Path-only match (e.g. /downloads/file/3149/... == endpoint path)
    if href == endpoint_path:
        return True

    # Compare the path portion of an absolute href
    try:
        href_parsed = urlparse(href)
        if href_parsed.path and href_parsed.path == endpoint_path:
            return True
    except Exception:
        pass

    return False


@cache.memoize(timeout=3600)
def check_endpoint_in_doc(documentation_url, endpoint_url):
    """
    Fetch documentation_url and check whether endpoint_url is linked from it.

    Returns a dict:
        found (bool): True if the endpoint URL was found in the page's links
        matched_href (str|None): the raw href value that matched, if any
        error (str|None): description of any fetch/parse error
    """
    if not documentation_url or not endpoint_url:
        return {"found": False, "matched_href": None, "error": "Missing URL"}

    try:
        text = asyncio.run(_fetch_document(documentation_url))
    except (TimeoutError, httpx.TimeoutException):
        return {"found": False, "matched_href": None, "error": "Request timed out"}
    except httpx.HTTPStatusError as exc:
        error = f"Documentation returned HTTP {exc.response.status_code}"
        return {"found": False, "matched_href": None, "error": error}
    except (OSError, ValueError, LookupError, httpx.InvalidURL, httpx.HTTPError):
        return {
            "found": False,
            "matched_href": None,
            "error": "Cannot fetch documentation",
        }

    collector = _HrefCollector()
    try:
        collector.feed(text)
    except Exception as exc:
        logger.warning("Error parsing HTML from %s: %s", documentation_url, exc)
        return {"found": False, "matched_href": None, "error": "HTML parse error"}

    for href in collector.hrefs:
        if _hrefs_match(href, endpoint_url, documentation_url):
            return {"found": True, "matched_href": href, "error": None}

    return {"found": False, "matched_href": None, "error": None}

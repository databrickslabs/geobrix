"""Fetching an href that comes from data (a STAC asset, an Overture asset): the destination checks.

A catalog, or a table passed to ``StacClient.download`` / ``repair``, names the hrefs, so an href can name any host,
and the fetch runs on an executor, with the node's network. Each fetch here:

- takes an ``http(s)`` URL only, and judges the host and port the HTTP client (requests, through urllib3) will
  connect to: a URL whose host or port the client reads differently from Python's ``urlsplit`` is refused;
- resolves that host once, and fetches only from public addresses: a cloud metadata address (``_METADATA``), a
  loopback, link-local or unspecified one, and any other address that is not public (``ipaddress``'s ``is_global``
  false, or multicast or reserved: the documentation and benchmark ranges ...) is refused always; a private one
  (RFC 1918, ``fc00::/7``) or a carrier-grade NAT one (``100.64.0.0/10``) is refused unless the caller names the host
  in ``allowed_hosts``; an IPv4-mapped IPv6 address is judged as the IPv4 address it maps, and a 6to4 one
  (``2002::/16``) is refused whatever it embeds; and when
  ``allowed_hosts`` is set, any host off it is refused (``"example.com"`` is that host; ``".example.com"`` is it and
  every host under it);
- connects to an address it checked (the name is not resolved again, so it cannot change in between), with the
  host's name in the ``Host`` header and, for https, in TLS (SNI and the certificate check);
- follows redirects itself, at most ``MAX_REDIRECTS`` hops, and checks each hop as it checks the first;
- reads no ``~/.netrc``: the session does not trust the environment, and the proxies (``HTTP_PROXY``,
  ``HTTPS_PROXY``, ``NO_PROXY``) and the CA bundle (``REQUESTS_CA_BUNDLE``, ``CURL_CA_BUNDLE``) are passed from the
  environment explicitly, so a proxy keeps working.

Behind a proxy, the proxy connects (and resolves the host), so the addresses checked here are not the ones it uses;
a host that does not resolve here is then left to it, and only ``allowed_hosts`` bounds where it goes. Without a
proxy, a host that does not resolve here is refused (there is no checked address to connect to). ``RefusedHref`` is
the refusal; a fetch that is refused is not worth a retry.
"""

from __future__ import annotations

import copy
import functools
import ipaddress
import os
import re
import socket
import time
import warnings
from dataclasses import dataclass
from typing import Iterable, List, Optional, Union
from urllib.parse import urljoin, urlsplit, urlunsplit

MAX_REDIRECTS = 5
_FIX = "Fix: an href must name a public host; check the catalog, or the table, that the href came from"
_DEFAULT_PORT = {"http": 80, "https": 443}
# The cloud metadata endpoints (AWS, Azure, GCP; AWS's IPv6 one; Alibaba's) and Azure's WireServer (a platform
# endpoint): refused always, even when listed.
_METADATA = frozenset(
    ipaddress.ip_address(a)
    for a in ("169.254.169.254", "fd00:ec2::254", "100.100.100.200", "168.63.129.16")
)
# 6to4 (deprecated, RFC 7526): refused outright, so the verdict does not depend on the Python patch level (whose
# ``is_global`` for it changed) or on what IPv4 address the prefix embeds.
_SIX_TO_FOUR = ipaddress.ip_network("2002::/16")
# The internal ranges a host the caller lists in allowed_hosts may resolve to (an internal catalog), by kind.
_LISTABLE = {
    "private": tuple(
        ipaddress.ip_network(n)
        for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
    ),
    "carrier-grade NAT": (ipaddress.ip_network("100.64.0.0/10"),),
}


_URL_IN_TEXT = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
# A "?" and what follows it to the end of a token. A token with a "/" before the "?" is a request path with a query,
# as urllib3's MaxRetryError prints it ("with url: /a/b.tif?sig=..."): it is found by scanning back from each "?",
# so the work is linear in the text (a regex with the path in front backtracks without end on slash-heavy text).
_QUERY = re.compile(r"\?(?!<redacted>)[^\s'\"<>)]*")
_TOKEN_BREAK = frozenset(" \t\r\n'\"<>?")
# A credential in a query string or a pair that is left outside a URL.
_SECRET_PAIR = re.compile(
    r"(?i)\b(sig|signature|token|access_token|sas|apikey|api_key|x-amz-signature|x-amz-credential|"
    r"x-amz-security-token)=[^\s&'\"<>)]+"
)
# An Authorization header or pair, with its scheme word ("Bearer", "Basic", "Token") and the credential after it.
_AUTH = re.compile(
    r"(?i)\bauthorization\b\s*[=:]\s*(?:(?:bearer|basic|token)\s+)?[^\s&'\"<>)]+"
)
_BEARER = re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}")


def _strip_path_queries(text: str) -> str:
    out: List[str] = []
    pos = 0
    for m in _QUERY.finditer(text):
        a = m.start()
        if a < pos:
            continue
        i = a
        while i > pos and text[i - 1] not in _TOKEN_BREAK:
            i -= 1
        if "/" in text[i:a]:
            out.append(text[pos:a])
            out.append("?<redacted>")
            pos = m.end()
    out.append(text[pos:])
    return "".join(out)


def redact_urls(text: object) -> str:
    """``text`` with what can be a secret stripped from each URL in it: its query string (a signed URL's token), its
    fragment and its ``user:password@``. It also strips the query from a bare request path, as urllib3 prints it in
    ``MaxRetryError`` ("with url: /a/b.tif?sig=..."), a ``sig=``, ``token=`` or similar pair left outside a URL, an
    ``Authorization=`` pair with its scheme word and a ``Bearer <token>``. It never raises, and its work is linear in
    the text. Use it on any message that is printed, logged, recorded or raised and can carry a URL, for example the
    text of a failed request."""

    def one(m: "re.Match") -> str:
        url = m.group(0)
        tail = ""
        while (
            url and url[-1] in ".,;:)]}"
        ):  # punctuation after a URL in a sentence is not part of it
            tail, url = url[-1] + tail, url[:-1]
        try:
            parts = urlsplit(url)
            host = parts.netloc.rpartition("@")[2]
            query = "?<redacted>" if parts.query else ""
            return f"{parts.scheme}://{host}{parts.path}{query}{tail}"
        except ValueError:
            # a URL that does not parse (a stray "[" in the host): drop user:password@, cut at the query or the fragment
            url = re.sub(r"^(https?://)[^/?#]*@", r"\1", url, flags=re.IGNORECASE)
            cut = re.split(r"[?#]", url, maxsplit=1)
            return cut[0] + ("?<redacted>" if len(cut) > 1 else "") + tail

    out = _URL_IN_TEXT.sub(one, str(text))
    out = _strip_path_queries(out)
    out = _AUTH.sub("Authorization=<redacted>", out)
    out = _BEARER.sub(r"\1 <redacted>", out)
    return _SECRET_PAIR.sub(r"\1=<redacted>", out)


def _redacted_errors(fn):
    """Re-raise an error of ``fn`` with its message redacted and no chained cause: a requests or urllib3 error repeats
    the URL it fetched, query included, in its own text and in the text of the error it wraps. The error keeps its
    class, so a caller that catches ``requests.HTTPError`` or reads ``.response`` still works.
    """

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        raised = None
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            text = str(exc)
            red = redact_urls(text)
            if red == text and exc.__cause__ is None and exc.__context__ is None:
                raise
            raised = _rebuilt(exc, red)
        # raised outside the except block, so the original (and its URL) is not this error's __context__
        raise raised from None

    return wrapper


def _rebuilt(exc: Exception, text: str) -> Exception:
    try:
        new = copy.copy(exc)
        new.args = (text,)
        if str(new) != text:  # an OSError with an errno prints its own way
            new = type(exc)(text)
    except Exception:  # noqa: BLE001 - a class that cannot be built from a message
        new = OSError(text)
    new.__cause__ = None
    new.__context__ = None
    new.__suppress_context__ = True
    if getattr(new, "request", None) is not None:
        new.request = None  # the prepared request holds the full URL
    resp = getattr(new, "response", None)
    if (
        resp is not None
    ):  # keep what a caller reads (status, headers); drop the URL it came from
        try:
            stub = type(resp)()
            stub.status_code = resp.status_code
            stub.headers.update(  # a Location or Content-Location header can hold a signed URL
                {
                    k: v
                    for k, v in resp.headers.items()
                    if k.lower()
                    in ("retry-after", "content-length", "content-type", "etag", "date")
                }
            )
            stub.url = redact_urls(getattr(resp, "url", "") or "")
            new.response = stub
        except Exception:  # noqa: BLE001
            new.response = None
    return new


class RefusedHref(ValueError):
    """An href GeoBrix does not fetch: its scheme, its host's address, ``allowed_hosts``, or its redirects."""


@dataclass(frozen=True)
class _Target:
    """An href as the HTTP client sends it, judged: the prepared URL, its scheme, host and port, and the addresses
    the host resolved to (each one checked)."""

    url: str
    scheme: str
    host: str
    port: int
    addresses: tuple

    @property
    def netloc(self) -> str:
        """The host (bracketed when an IPv6 literal) and a port other than the scheme's own."""
        host = f"[{self.host}]" if ":" in self.host else self.host
        return (
            host if self.port == _DEFAULT_PORT[self.scheme] else f"{host}:{self.port}"
        )

    def at(self, netloc: str, userinfo: bool = True) -> str:
        """The prepared URL with ``netloc`` (an address and port, or the checked host) as its host; its path and
        query are kept, and its user info (already percent-encoded by the client) unless ``userinfo`` is False.
        """
        parts = urlsplit(self.url)
        info = parts.netloc.rpartition("@")[0] if userinfo else ""
        authority = f"{info}@{netloc}" if info else netloc
        return urlunsplit((self.scheme, authority, parts.path, parts.query, ""))

    @property
    def auth(self):
        """The href's user info as the request's credentials (user, password), or None."""
        import requests

        user, password = requests.utils.get_auth_from_url(self.url)
        return (user, password) if user or password else None

    @property
    def clean_url(self) -> str:
        """The URL rebuilt with the checked host and port as its host: what GDAL is handed, so its own URL parser
        reads the host that was checked."""
        return self.at(self.netloc)


def _addresses(host: str, port: int) -> list:
    """The addresses ``host`` resolves to here, in the resolver's order (none when it does not resolve)."""
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError:
        return []
    return list(dict.fromkeys(info[4][0] for info in infos))


def _kind(addr: str) -> Optional[str]:
    """What makes an address one GeoBrix does not fetch from ('loopback' ...), else None."""
    ip = ipaddress.ip_address(addr.split("%", 1)[0])
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    if ip in _METADATA:
        return "cloud metadata"
    if ip in _SIX_TO_FOUR:
        return "6to4"
    if ip.is_unspecified:
        return "unspecified"
    if ip.is_loopback:
        return "loopback"
    if ip.is_link_local:
        return "link-local"
    for kind, networks in _LISTABLE.items():
        if any(ip in n for n in networks):
            return kind
    if not ip.is_global or ip.is_multicast or ip.is_reserved:
        return "non-public"
    return None


def _allowed(host: str, allowed_hosts) -> bool:
    for entry in allowed_hosts:
        entry = entry.strip().lower()
        if entry.startswith("."):
            if host == entry[1:] or host.endswith(entry):
                return True
        elif host == entry:
            return True
    return False


def _hosts(allowed_hosts: Union[None, str, Iterable[str]]):
    if allowed_hosts is None:
        return None
    return (allowed_hosts,) if isinstance(allowed_hosts, str) else tuple(allowed_hosts)


def _client_view(url: str):
    """(scheme, host, port, prepared URL) as requests prepares ``url`` and urllib3 parses it to connect."""
    import requests
    from urllib3.util import parse_url

    try:
        prepared = requests.Request("GET", url).prepare().url
        parsed = parse_url(prepared)
    except (
        Exception
    ) as exc:  # noqa: BLE001 - a URL the client cannot prepare is one GeoBrix does not fetch
        raise RefusedHref(f"{url!r}: {exc}. {_FIX}") from None
    scheme = (parsed.scheme or "").lower()
    host = (parsed.host or "").lower().strip("[]")
    return scheme, host, parsed.port or _DEFAULT_PORT.get(scheme), prepared


def _idna(host: str) -> str:
    if host.isascii():
        return host
    try:
        return host.encode("idna").decode("ascii")
    except UnicodeError:
        return host


def _target(url: str, allowed_hosts) -> _Target:
    """``url`` judged (see the module docstring), or ``RefusedHref``."""
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme not in _DEFAULT_PORT or not parts.hostname:
        raise RefusedHref(
            f"{url!r}: GeoBrix fetches an href from data only as an http(s) URL with a host. {_FIX}"
        )
    try:
        port = parts.port or _DEFAULT_PORT[scheme]
    except ValueError as exc:
        raise RefusedHref(f"{url!r}: {exc}. {_FIX}") from None
    host = _idna(parts.hostname.lower())
    c_scheme, c_host, c_port, prepared = _client_view(url)
    if (c_scheme, c_host, c_port) != (scheme, host, port):
        # two parsers, two hosts (urllib3 ends the authority at a backslash, urlsplit does not): the one checked
        # would not be the one connected to
        raise RefusedHref(
            f"{url!r}: the HTTP client reads this URL's host as {c_host}:{c_port}, not {host}:{port}, so GeoBrix "
            f"does not fetch it. {_FIX}"
        )
    hosts = _hosts(allowed_hosts)
    listed = hosts is not None and _allowed(host, hosts)
    if hosts is not None and not listed:
        raise RefusedHref(
            f"{url!r}: the host {host} is not in allowed_hosts ({', '.join(hosts)}). Fix: add the host to "
            "allowed_hosts if you trust it, or check where the href came from"
        )
    addrs = _addresses(host, port)
    for addr in addrs:
        kind = _kind(addr)
        if kind in _LISTABLE and listed:
            continue  # an internal host the caller named (an internal catalog); every other kind never
        if kind is not None:
            fix = (
                f"Fix: if {host} is your own catalog's host, name it in allowed_hosts; else check the catalog, or "
                "the table, that the href came from"
                if kind in _LISTABLE
                else _FIX
            )
            raise RefusedHref(
                f"{url!r}: the host {host} resolves to {addr}, a {kind} address, which GeoBrix does not fetch for "
                f"an href that comes from data. {fix}"
            )
    return _Target(prepared, scheme, host, port, tuple(addrs))


@_redacted_errors
def check_href(url: str, allowed_hosts: Union[None, str, Iterable[str]] = None) -> None:
    """``RefusedHref`` unless ``url`` is an http(s) URL whose host may be fetched (see the module docstring)."""
    _target(url, allowed_hosts)


def _session():
    import requests

    session = requests.Session()
    session.trust_env = False  # no ~/.netrc, no environment read behind our back
    return session


def _request_settings(url: str) -> dict:
    import requests

    verify = (
        os.environ.get("REQUESTS_CA_BUNDLE") or os.environ.get("CURL_CA_BUNDLE") or True
    )
    return {"proxies": requests.utils.get_environ_proxies(url), "verify": verify}


_PINNED = None


def _pinned_adapter(server_hostname: Optional[str]):
    """A requests transport whose connections name ``server_hostname`` in TLS (SNI, and the certificate check)
    while they connect to the address in the URL."""
    global _PINNED
    if _PINNED is None:
        from requests.adapters import HTTPAdapter

        class _Pinned(HTTPAdapter):
            def __init__(self, server_hostname):
                self._server_hostname = server_hostname
                super().__init__()

            def init_poolmanager(
                self, connections, maxsize, block=False, **pool_kwargs
            ):
                if self._server_hostname:
                    pool_kwargs["server_hostname"] = self._server_hostname
                super().init_poolmanager(
                    connections, maxsize, block=block, **pool_kwargs
                )

        _PINNED = _Pinned
    return _PINNED(server_hostname)


def _get(session, target: _Target, timeout, headers):
    """One GET of ``target``, connected to an address the check approved (or through the proxy the environment
    names for it); the caller closes the response."""
    import requests

    settings = _request_settings(target.url)
    kwargs = {"timeout": timeout, "stream": True, "allow_redirects": False}
    if requests.utils.select_proxy(target.url, settings["proxies"]) is not None:
        # the proxy connects, and resolves the name: allowed_hosts is what bounds it (security docs)
        return session.get(target.url, headers=headers, **kwargs, **settings)
    if not target.addresses:
        raise RefusedHref(
            f"{target.url!r}: the host {target.host} does not resolve here, so there is no checked address to "
            f"connect to. {_FIX}"
        )
    pinned_headers = {**(headers or {}), "Host": target.netloc}
    error = None
    for (
        addr
    ) in (
        target.addresses
    ):  # every one was checked; the next is tried when one does not connect
        netloc = f"[{addr}]:{target.port}" if ":" in addr else f"{addr}:{target.port}"
        session.mount(
            f"{target.scheme}://{netloc}/",
            _pinned_adapter(target.host if target.scheme == "https" else None),
        )
        # the user info goes as the credentials, so the URL sent starts with the prefix the adapter is mounted on
        url = target.at(netloc, userinfo=False)
        try:
            return session.get(
                url,
                headers=pinned_headers,
                auth=target.auth,
                proxies={},
                verify=settings["verify"],
                **kwargs,
            )
        except requests.exceptions.SSLError:
            raise
        except requests.exceptions.ConnectionError as exc:
            error = exc
    raise error


def _follow(session, url: str, allowed_hosts, timeout, headers=None):
    """(the response at the end of ``url``'s redirects, its judged target), each hop checked first; the caller
    closes the response."""
    first = url
    for _hop in range(MAX_REDIRECTS + 1):
        target = _target(url, allowed_hosts)
        resp = _get(session, target, timeout, headers)
        if not resp.is_redirect:
            return resp, target
        location = session.get_redirect_target(resp)
        resp.close()
        url = urljoin(target.url, location)
    raise RefusedHref(f"{first!r}: more than {MAX_REDIRECTS} redirects. {_FIX}")


def _norm_etag(etag: Optional[str]) -> Optional[str]:
    """An ETag compared by its opaque value: the weak marker ``W/`` and the quotes are not part of it (a CDN may send a
    weak form of the strong ETag a probe saw)."""
    if etag is None:
        return None
    e = etag.strip()
    if e[:2].upper() == "W/":
        e = e[2:]
    return e.strip().strip('"')


def etags_match(a: Optional[str], b: Optional[str]) -> bool:
    """Whether two ETags name the same opaque value (``W/`` and quotes ignored)."""
    return _norm_etag(a) == _norm_etag(b)


@_redacted_errors
def download(
    url: str,
    outpath: str,
    allowed_hosts: Union[None, str, Iterable[str]] = None,
    timeout: float = 100,
    expected_size: Optional[int] = None,
    expected_etag: Optional[str] = None,
    max_bytes: Optional[int] = None,
    tries: Optional[int] = None,
) -> str:
    """Stream ``url`` to ``outpath`` under the checks above; an HTTP error status raises (``raise_for_status``), so a
    throttled or expired href is retried by the caller, not written as data.

    The body is written in 1 MiB chunks (never held whole); ``timeout`` bounds each connect and read.

    Bounds, all off by default (an existing caller streams as before): the stream is cut off, ``outpath`` removed and
    ``OSError`` raised the moment more than ``min(expected_size, max_bytes)`` bytes have arrived (a server that sends no
    ``Content-Length``, or more than it said, cannot fill the disk), and a ``Content-Length`` over that limit is refused
    before a byte is read.

    Checks after the stream: with ``expected_size`` the bytes written must equal it, else ``OSError`` (a truncated file
    is not a download; ``outpath`` is removed). With ``expected_etag`` the response's ``ETag`` is compared by its opaque
    value (``W/`` and quotes ignored). A response that sends none is not checked. A differing ETag is a warning when the
    size matched ``expected_size`` (a CDN may send another ETag on a GET than on a probe), and an ``OSError`` when no
    size was expected to vouch for the file.

    A connection that drops or times out is tried again from the start, ``tries`` times in all (default
    ``_RANGE_TRIES``, 3; since 0.6.2), after a pause of 0.5 s, then 1 s. A dropped connection to a proxy is tried
    again too. A refusal, an HTTP error status (a proxy's 407 among them), a TLS failure (to the host or to an HTTPS
    proxy) and a failed check are not (``_dropped``). A caller that retries on its own passes ``tries=1``.
    """
    return _tried(
        lambda: _download_once(
            url,
            outpath,
            allowed_hosts,
            timeout,
            expected_size,
            expected_etag,
            max_bytes,
        ),
        tries,
    )


_PAUSES = (
    0.5,
    1.0,
)  # seconds before the second and later tries of a dropped connection


def _pause(seconds: float) -> None:
    time.sleep(seconds)


def _tried(call, tries: Optional[int] = None):
    """``call()``, tried again on a dropped or timed-out connection (``_dropped``), ``tries`` times in all."""
    n = _RANGE_TRIES if tries is None else int(tries)
    if n < 1:
        raise ValueError(
            f"tries must be 1 or more, got {tries!r}. Fix: pass tries=1 for a single try."
        )
    for attempt in range(n):
        try:
            return call()
        except (
            Exception
        ) as exc:  # noqa: BLE001 - re-raised unless it is a dropped connection
            if not _dropped(exc) or attempt == n - 1:
                raise
        _pause(_PAUSES[min(attempt, len(_PAUSES) - 1)])
    raise AssertionError("unreachable")  # pragma: no cover


def _tls_failed(exc: BaseException) -> bool:
    """Whether a TLS failure (``ssl.SSLError``, urllib3's or requests' ``SSLError``) is ``exc`` or lies in its cause
    chain: ``__cause__``, ``__context__``, a wrapper's ``reason`` (urllib3's ``MaxRetryError``), its
    ``original_error`` (urllib3's ``ProxyError``) and the exceptions in its ``args``. requests reports a failed TLS
    handshake with an HTTPS proxy as a ``ProxyError`` whose chain holds the ``SSLError``.
    """
    import ssl

    import requests
    import urllib3

    tls = (ssl.SSLError, urllib3.exceptions.SSLError, requests.exceptions.SSLError)
    seen, todo = [], [exc]
    while todo:
        x = todo.pop()
        if not isinstance(x, BaseException) or any(x is y for y in seen):
            continue
        if isinstance(x, tls):
            return True
        seen.append(x)
        todo += [
            x.__cause__,
            x.__context__,
            getattr(x, "reason", None),
            getattr(x, "original_error", None),
        ]
        todo += list(getattr(x, "args", ()))
    return False


def _dropped(exc: BaseException) -> bool:
    """Whether ``exc`` is a dropped or timed-out connection, the one failure a request is tried again for.

    Tried again: a ``requests`` ``ConnectionError`` (a connection refused, reset or closed, a name that does not
    resolve, a dropped connection to a proxy), a ``ChunkedEncodingError`` (a body cut off) and a ``Timeout``.

    Not tried again, though ``requests`` makes some of them kinds of ``ConnectionError``:

    - a TLS failure (a failed certificate check or handshake), to the host or to an HTTPS proxy: an ``SSLError``
      anywhere in the exception's cause chain (``_tls_failed``);
    - a proxy that answered with an HTTP status (a tunnel refused with 407, say): it gave an answer, as any HTTP error
      status is one;
    - a refusal of the host check or of a redirect, an HTTP error status and a failed size or ETag check, which are
      not connection errors at all."""
    import requests

    e = requests.exceptions
    if _tls_failed(exc):
        return False
    if isinstance(exc, e.ProxyError) and re.search(
        r"Tunnel connection failed: [1-5]\d\d", str(exc)
    ):
        return False
    return isinstance(exc, (e.ConnectionError, e.ChunkedEncodingError, e.Timeout))


def _download_once(
    url, outpath, allowed_hosts, timeout, expected_size, expected_etag, max_bytes
) -> str:
    """One attempt of ``download``."""
    limits = [v for v in (expected_size, max_bytes) if v is not None]
    limit = min(limits) if limits else None
    session = _session()
    try:
        resp, _target_ = _follow(session, url, allowed_hosts, timeout)
        with resp:
            resp.raise_for_status()
            length = resp.headers.get("Content-Length")
            if limit is not None and (length or "").isdigit() and int(length) > limit:
                raise OSError(
                    f"{url!r}: the server says {int(length)} bytes, over the {limit}-byte limit. "
                    "Fix: raise max_bytes, or use a smaller source."
                )
            written = 0
            try:
                with open(outpath, "wb") as fh:
                    for chunk in resp.iter_content(1024 * 1024):
                        if not chunk:
                            continue
                        written += len(chunk)
                        if limit is not None and written > limit:
                            raise OSError(
                                f"{url!r}: more than {limit} bytes arrived; the stream was cut off. "
                                "Fix: raise max_bytes, or use a source of the size it said."
                            )
                        fh.write(chunk)
            except BaseException:
                try:
                    os.remove(outpath)
                except OSError:
                    pass
                raise
            if expected_size is not None and written != expected_size:
                os.remove(outpath)
                raise OSError(
                    f"{url!r}: downloaded {written} bytes, expected {expected_size}. "
                    "Fix: the transfer was cut short; run the download again."
                )
            got = resp.headers.get("ETag")
            if expected_etag is not None and got is not None:
                if not etags_match(got, expected_etag):
                    if expected_size is None:
                        os.remove(outpath)
                        raise OSError(
                            f"{url!r}: the ETag is {got!r}, expected {expected_etag!r}, and no size vouches for "
                            "the file. Fix: the file changed since it was probed; run the download again."
                        )
                    warnings.warn(
                        f"{redact_urls(url)!r}: the ETag is {got!r}, the probe saw {expected_etag!r}; the size "
                        f"({written} bytes) matches, so the file is kept.",
                        stacklevel=2,
                    )
    finally:
        session.close()
    return outpath


RANGE_PARTS = 8  # concurrent range requests: one stream of the CSB server gave 22 MB/s on Serverless, eight 103 MB/s
RANGE_PART_BYTES = (
    256 * 1024 * 1024
)  # each range; a file no larger than one is one plain download
_RANGE_TRIES = 3  # attempts of one range when the connection drops


class _RangesIgnored(Exception):
    """The server answered a range request with the whole file (200): ranges cannot be used."""


@_redacted_errors
def download_ranges(
    url: str,
    outpath: str,
    allowed_hosts: Union[None, str, Iterable[str]] = None,
    timeout: float = 100,
    expected_size: Optional[int] = None,
    expected_etag: Optional[str] = None,
    max_bytes: Optional[int] = None,
    parts: int = RANGE_PARTS,
    part_bytes: int = RANGE_PART_BYTES,
    tries: Optional[int] = None,
) -> str:
    """``download`` for a large file, fetched as byte ranges of ``part_bytes`` on ``parts`` threads, under the same
    checks (every request goes through the allow list and the redirect checks).

    It needs the size (``expected_size``, from a probe). Without one, or for a file of one range or less, it is one
    ``download``, and so is a server that answers a range with the whole file (200). Each range is streamed to a
    part file on the local disk (a Volume takes no writes at an offset), then the parts are written to ``outpath`` in
    order, so ``outpath`` is written from its first byte to its last, once. A range whose ``Content-Range`` or byte
    count differs, or parts whose ``ETag`` or ``Last-Modified`` differ (the file changed while it came down), raise
    ``OSError`` and leave no ``outpath``. A dropped connection is retried, at most ``_RANGE_TRIES`` times a range.
    ``expected_etag`` is checked as ``download`` checks it. since: 0.6.2
    """
    import shutil
    from concurrent.futures import ThreadPoolExecutor

    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    size = expected_size
    if size is None or size <= part_bytes:
        return download(
            url,
            outpath,
            allowed_hosts,
            timeout,
            expected_size,
            expected_etag,
            max_bytes,
        )
    if max_bytes is not None and size > max_bytes:
        raise OSError(
            f"{url!r}: the file is {size} bytes, over the {max_bytes}-byte limit. "
            "Fix: raise max_bytes, or use a smaller source."
        )
    _target(url, allowed_hosts)  # refused before any request
    spans = [(s, min(s + part_bytes, size) - 1) for s in range(0, size, part_bytes)]
    local = new_local_temp_dir("gbx_ranges_")

    def fetch(i):
        s, e = spans[i]
        return _fetch_range(
            url,
            allowed_hosts,
            timeout,
            s,
            e,
            size,
            os.path.join(local, f"part-{i:06d}"),
            tries,
        )

    try:
        try:
            with ThreadPoolExecutor(max(1, min(parts, len(spans)))) as pool:
                seen = list(pool.map(fetch, range(len(spans))))
        except _RangesIgnored:
            return download(
                url,
                outpath,
                allowed_hosts,
                timeout,
                expected_size,
                expected_etag,
                max_bytes,
            )
        _check_parts(url, seen, expected_etag, size)
        _join_parts(local, len(spans), outpath)
    finally:
        shutil.rmtree(local, ignore_errors=True)
    return outpath


def _fetch_range(url, allowed_hosts, timeout, s, e, size, path, tries=None):
    """Stream bytes ``s``..``e`` of ``url`` (a file of ``size`` bytes) to ``path``; ``(ETag, Last-Modified)`` of the
    answer. A 200 raises ``_RangesIgnored`` (the caller falls back to one ``download``, capped at the probed size). A
    wrong ``Content-Range`` or ``Content-Length`` raises ``OSError`` before a byte is written, and a stream that runs
    past the range is cut off with ``OSError`` as soon as it does; a short one raises after it. A part sent with a
    ``Content-Encoding`` other than identity is refused before a byte is written. A dropped connection
    is tried again as ``download`` tries it (``tries``, the pauses and ``_dropped``)."""
    return _tried(
        lambda: _fetch_range_once(url, allowed_hosts, timeout, s, e, size, path), tries
    )


def _fetch_range_once(url, allowed_hosts, timeout, s, e, size, path):
    """One attempt of ``_fetch_range``."""
    session = _session()
    try:
        resp, _ = _follow(
            session,
            url,
            allowed_hosts,
            timeout,
            # identity: the byte counts below are of the file itself, not of an encoding of it
            headers={"Range": f"bytes={s}-{e}", "Accept-Encoding": "identity"},
        )
        with resp:
            if resp.status_code == 200:
                raise _RangesIgnored()
            resp.raise_for_status()
            want = f"bytes {s}-{e}/{size}"
            got = resp.headers.get("Content-Range")
            if resp.status_code != 206 or got != want:
                raise OSError(
                    f"{url!r}: asked for {want}, the server sent {resp.status_code} {got!r}. "
                    "Fix: the file changed or the server does not serve ranges; run the download again."
                )
            n = e - s + 1
            # the counts below are of the file itself, not of an encoding of it
            coding = resp.headers.get("Content-Encoding") or "identity"
            coding = coding.strip().lower()
            if coding != "identity":
                raise OSError(
                    f"{url!r}: {want} came with Content-Encoding {coding!r}, though identity was asked for. "
                    "Fix: the server does not serve this range as asked; run the download again."
                )
            length = resp.headers.get("Content-Length")
            if length is not None and length.strip() != str(n):
                raise OSError(
                    f"{url!r}: {want} came with a Content-Length of {length.strip()}, not {n}. "
                    "Fix: the server does not serve this range as asked; run the download again."
                )
            written = 0
            with open(path, "wb") as fh:
                for chunk in resp.iter_content(1024 * 1024):
                    written += len(chunk)
                    if written > n:  # cut off: a part never holds more than its range
                        raise OSError(
                            f"{url!r}: {want}: more than {n} bytes arrived; the stream was cut off. "
                            "Fix: the server does not serve this range as asked; run the download again."
                        )
                    fh.write(chunk)
            if written != n:
                raise OSError(
                    f"{url!r}: {want} arrived as {written} bytes. "
                    "Fix: the transfer was cut short; run the download again."
                )
            return resp.headers.get("ETag"), resp.headers.get("Last-Modified")
    finally:
        session.close()


RANGE_BYTES_MAX = 64 * 1024 * 1024  # the most ``fetch_range`` holds in memory


@_redacted_errors
def fetch_range(
    url: str,
    start: int,
    end: int,
    size: int,
    allowed_hosts: Union[None, str, Iterable[str]] = None,
    timeout: float = 100,
    max_bytes: Optional[int] = None,
    tries: Optional[int] = None,
) -> bytes:
    """Bytes ``start``..``end`` (both inclusive) of ``url``, a file of ``size`` bytes, held in memory: a small piece
    of a large file, such as one message of a GRIB file named by its ``.idx``.

    It is one range of ``download_ranges``, under the same checks (the allow list and the redirect checks on every
    request; the answer must be a 206 whose ``Content-Range`` is the range; a ``Content-Length`` that is not the
    range is refused before a byte is read; a stream that runs past the range is cut off at once; a dropped
    connection is tried again). A server that answers the range with the whole file (200) is refused, never read,
    because the file may be far larger than the piece. The range may not exceed ``max_bytes`` (default
    ``RANGE_BYTES_MAX``), and is refused before any request when it does. since: 0.6.2
    """
    import shutil

    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    if not (0 <= start <= end < size):
        raise ValueError(
            f"{redact_urls(url)!r}: the range {start}-{end} is not inside a file of {size} bytes. "
            "Fix: take the range from the file's index, and the size from a probe."
        )
    limit = RANGE_BYTES_MAX if max_bytes is None else max_bytes
    if end - start + 1 > limit:
        raise OSError(
            f"{redact_urls(url)!r}: the range is {end - start + 1} bytes, over the {limit}-byte limit. "
            "Fix: raise max_bytes, or ask for a smaller range."
        )
    _target(url, allowed_hosts)  # refused before any request
    local = new_local_temp_dir("gbx_range_")
    try:
        part = os.path.join(local, "part")
        try:
            _fetch_range(url, allowed_hosts, timeout, start, end, size, part, tries)
        except _RangesIgnored:
            raise OSError(
                f"{redact_urls(url)!r}: bytes {start}-{end} were asked for and the server sent the whole file (200), "
                "not the range. Fix: the server does not serve byte ranges; fetch the whole file instead."
            ) from None
        with open(part, "rb") as fh:
            return fh.read()
    finally:
        shutil.rmtree(local, ignore_errors=True)


def _check_parts(url, seen, expected_etag, size):
    """Refuse parts of two versions of the file (their ``(ETag, Last-Modified)`` differ); warn when the ETag is not
    the one the probe saw."""
    if len({(_norm_etag(t), m) for t, m in seen}) > 1:
        raise OSError(
            f"{url!r}: the file changed while it was downloaded (its parts came from different versions). "
            "Fix: run the download again."
        )
    got = seen[0][0]
    if (
        expected_etag is not None
        and got is not None
        and not etags_match(got, expected_etag)
    ):
        warnings.warn(
            f"{redact_urls(url)!r}: the ETag is {got!r}, the probe saw {expected_etag!r}; the size "
            f"({size} bytes) matches, so the file is kept.",
            stacklevel=3,
        )


def _join_parts(local, n, outpath):
    """Write the ``n`` part files of ``local`` to ``outpath`` in order, each removed once copied; no ``outpath`` is
    left on an error."""
    import shutil

    try:
        with open(outpath, "wb") as out:
            for i in range(n):
                part = os.path.join(local, f"part-{i:06d}")
                with open(part, "rb") as fh:
                    shutil.copyfileobj(fh, out, 16 * 1024 * 1024)
                os.remove(part)  # the local disk holds the rest of the parts only
    except BaseException:
        if os.path.exists(outpath):
            os.remove(outpath)
        raise


@dataclass(frozen=True)
class RangeProbe:
    """What a one-byte ranged GET learned about an href: whether the server honors ``Range`` (206), the full size of the
    file, and its ``ETag`` and ``Last-Modified`` (None when not sent)."""

    supports_range: bool
    size: Optional[int]
    etag: Optional[str]
    last_modified: Optional[str] = (
        None  # the Last-Modified header, for a server that sends no ETag
    )


@_redacted_errors
def probe_range(
    url: str,
    allowed_hosts: Union[None, str, Iterable[str]] = None,
    timeout: float = 100,
    tries: Optional[int] = None,
) -> RangeProbe:
    """Whether ``url`` serves byte ranges, judged under the checks above (the same host and redirect checks as every
    fetch here). One byte is asked for (``Range: bytes=0-0``) and the body is not read: a 206 means ranges are
    honored (the size is the total in ``Content-Range``); a 200 means the server ignores ``Range`` and would send the
    whole file (the size is its ``Content-Length``), whatever ``Accept-Ranges`` advertises. A connection that drops or
    times out is tried again as ``download`` tries it (``tries``, since 0.6.2).
    """
    return _tried(lambda: _probe_once(url, allowed_hosts, timeout), tries)


def _probe_once(url, allowed_hosts, timeout) -> RangeProbe:
    """One attempt of ``probe_range``."""
    session = _session()
    try:
        resp, _target_ = _follow(
            session, url, allowed_hosts, timeout, headers={"Range": "bytes=0-0"}
        )
        with resp:
            resp.raise_for_status()
            etag = resp.headers.get("ETag")
            last_modified = resp.headers.get("Last-Modified")
            if resp.status_code == 206:
                total = (resp.headers.get("Content-Range") or "").rpartition("/")[2]
                return RangeProbe(
                    True, int(total) if total.isdigit() else None, etag, last_modified
                )
            length = resp.headers.get("Content-Length")
            return RangeProbe(
                False,
                int(length) if (length or "").isdigit() else None,
                etag,
                last_modified,
            )
    finally:
        session.close()


@_redacted_errors
def final_url(
    url: str,
    allowed_hosts: Union[None, str, Iterable[str]] = None,
    timeout: float = 100,
) -> str:
    """The URL ``url`` redirects to, each hop checked (one byte is asked for, so nothing is downloaded): what a
    windowed read hands GDAL, whose own HTTP client would follow a redirect without the checks. Its authority is the
    checked host and port alone, so GDAL's URL parser reads the same host.
    """
    session = _session()
    try:
        resp, target = _follow(
            session, url, allowed_hosts, timeout, headers={"Range": "bytes=0-0"}
        )
        resp.close()
        return target.clean_url
    finally:
        session.close()

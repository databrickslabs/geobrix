"""The one HTTP getter every fetcher uses by default (stdlib only), and the error it raises.

Every fetcher takes `_get(url, *, headers=None, data=None) -> bytes`. A test passes a stub; a notebook passes nothing
and gets `get` here: the example's User-Agent, a 15 s timeout and one retry after 2 s (5xx and network failures only).
"""

import re
import time
import urllib.error
import urllib.request

UA = "geobrix-example-chicago-transport"
TIMEOUT_S = 15
RETRY_WAIT_S = 2.0


def redact(url):
    """`url` with the value of any `api_key` query parameter replaced by `***` (for messages and logs)."""
    return re.sub(r"(?i)(api[_-]?key=)[^&\s]*", r"\1***", str(url))


class HttpError(Exception):
    """An HTTP error status; `code` is the status, `reason` the server's phrase, `body` the start of its answer."""

    def __init__(self, code, reason="", body="", url=""):
        where = f" for {redact(url)}" if url else ""
        super().__init__(f"HTTPError {code}: {reason}{where}" + (f" ({body})" if body else ""))
        self.code = code
        self.reason = reason
        self.body = body
        self.url = redact(url) if url else ""


class NetworkError(OSError):
    """A failure before any HTTP status (timeout, DNS, refused, reset); the message names the request."""


def _once(url, headers, data, timeout, method=None):
    req = urllib.request.Request(url, data=data, method=method, headers={"User-Agent": UA, **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read() if method != "HEAD" else dict(r.headers)
    except urllib.error.HTTPError as e:
        try:
            body = " ".join(e.read(300).decode("utf-8", "replace").split())
        except Exception:  # noqa: BLE001 - the body is only a hint
            body = ""
        raise HttpError(e.code, str(e.reason), body, url) from None
    except Exception as e:  # noqa: BLE001 - re-raised with the request named
        raise NetworkError(f"{type(e).__name__}: {e} ({method or 'GET'} {redact(url)})") from None


def get(url, *, headers=None, data=None, timeout=TIMEOUT_S, retries=1, retry_wait_s=RETRY_WAIT_S, _sleep=time.sleep):
    """GET (POST when `data` is bytes) and return the body. Up to `retries` more tries after `retry_wait_s`.

    Only a 5xx answer or a network failure is retried. Every 4xx is final, 429 included: a rate limit does not lift
    within 2 s, and asking again only spends more of the quota (`Retry-After` is not honoured by waiting).
    """
    for attempt in range(retries + 1):
        try:
            return _once(url, headers, data, timeout)
        except HttpError as e:
            if e.code < 500 or attempt == retries:
                raise
        except NetworkError:
            if attempt == retries:
                raise
        _sleep(retry_wait_s)


def head(url, *, timeout=TIMEOUT_S):
    """The response headers of a HEAD request as a dict (a failure raises)."""
    return _once(url, None, None, timeout, method="HEAD")


def content_length(url, _head=None):
    """Size in bytes from a HEAD request's Content-Length."""
    h = (_head or head)(url)
    for k, v in h.items():
        if k.lower() == "content-length":
            return int(v)
    raise ValueError(f"{redact(url)} did not report a Content-Length")


def retrying(what, call, tries=4, wait_s=15, _sleep=time.sleep, log=print):
    """`call()`, tried up to `tries` times with a longer wait after each failure (`wait_s`, twice, three times, ...).

    For a step that goes to a catalog or a service that sometimes refuses a read. Each failure is said once, with `what`
    and the first line of the error (which names the address and the status); the last failure is raised as it is.
    """
    for k in range(1, tries + 1):
        try:
            return call()
        except Exception as exc:  # noqa: BLE001 - any error of the call is tried again, the last one is raised
            if k == tries:
                raise
            log(f"... {what} failed ({str(exc).splitlines()[0][:200]}); trying again in {wait_s * k} s ({k} of {tries - 1})")
            _sleep(wait_s * k)

"""The one HTTP getter every fetcher uses by default (stdlib only), and the error it raises.

Every fetcher takes `_get(url, *, headers=None, data=None) -> bytes`. A test passes a stub; a notebook passes nothing
and gets `get` here: the example's User-Agent, a 15 s timeout and one retry after 2 s.
"""

import time
import urllib.error
import urllib.request

UA = "geobrix-example-chicago-transport"
TIMEOUT_S = 15
RETRY_WAIT_S = 2.0


class HttpError(Exception):
    """An HTTP error status; `code` is the status, `reason` the server's phrase and `body` the start of its answer."""

    def __init__(self, code, reason="", body=""):
        super().__init__(f"HTTPError {code}: {reason}" + (f" ({body})" if body else ""))
        self.code = code
        self.reason = reason
        self.body = body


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
        raise HttpError(e.code, str(e.reason), body) from None


def get(url, *, headers=None, data=None, timeout=TIMEOUT_S, retries=1, retry_wait_s=RETRY_WAIT_S, _sleep=time.sleep):
    """GET (POST when `data` is bytes) and return the body. One retry after `retry_wait_s` on any failure.

    A 4xx answer is not retried: asking again gives the same answer.
    """
    for attempt in range(retries + 1):
        try:
            return _once(url, headers, data, timeout)
        except HttpError as e:
            if 400 <= e.code < 500 and e.code != 429 or attempt == retries:
                raise
        except Exception:  # noqa: BLE001 - a network failure is retried, then raised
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
    raise ValueError(f"{url} did not report a Content-Length")

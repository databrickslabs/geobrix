"""The default getter: what it retries, what it never retries, and that no message carries an API key."""

import pytest

from chicago import _http


class _Resp:
    def __init__(self, body=b"ok"):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return self.body


def _urlopen(script, calls):
    """A urlopen stand-in: each call pops the next item of `script` (an exception to raise or bytes to return)."""
    import io
    import urllib.error

    def urlopen(req, timeout=None):
        calls.append((req.full_url, timeout))
        item = script.pop(0)
        if isinstance(item, int):
            raise urllib.error.HTTPError(req.full_url, item, "Status", {}, io.BytesIO(b"slow down"))
        if isinstance(item, Exception):
            raise item
        return _Resp(item)

    return urlopen


def test_redact_hides_the_key_value():
    u = "https://x/api?api_key=SECRET123&state=IL"
    assert _http.redact(u) == "https://x/api?api_key=***&state=IL"
    assert "SECRET123" not in _http.redact(f"failed ({u})")


def test_a_429_is_not_retried(monkeypatch):
    calls = []
    monkeypatch.setattr(_http.urllib.request, "urlopen", _urlopen([429, b"never"], calls))
    with pytest.raises(_http.HttpError) as e:
        _http.get("https://x/?api_key=SECRET", _sleep=lambda s: None)
    assert len(calls) == 1 and e.value.code == 429
    assert "SECRET" not in str(e.value) and "api_key=***" in str(e.value) and "slow down" in str(e.value)


def test_a_5xx_and_a_network_failure_are_retried_once(monkeypatch):
    calls, sleeps = [], []
    monkeypatch.setattr(_http.urllib.request, "urlopen", _urlopen([503, TimeoutError("t"), b"fine"], calls))
    with pytest.raises(_http.NetworkError):
        _http.get("https://x/", _sleep=sleeps.append)  # 503, then a timeout: one retry only
    assert len(calls) == 2 and sleeps == [2.0]
    calls.clear()
    monkeypatch.setattr(_http.urllib.request, "urlopen", _urlopen([503, b"fine"], calls))
    assert _http.get("https://x/", _sleep=lambda s: None) == b"fine" and len(calls) == 2


def test_retries_zero_and_the_timeout_are_honoured(monkeypatch):
    calls = []
    monkeypatch.setattr(_http.urllib.request, "urlopen", _urlopen([TimeoutError("timed out"), b"x"], calls))
    with pytest.raises(_http.NetworkError) as e:
        _http.get("https://x/path?api_key=SECRET", timeout=120, retries=0)
    assert calls == [("https://x/path?api_key=SECRET", 120)]
    assert "TimeoutError: timed out" in str(e.value) and "GET https://x/path?api_key=***" in str(e.value)


def test_a_404_is_final(monkeypatch):
    calls = []
    monkeypatch.setattr(_http.urllib.request, "urlopen", _urlopen([404, b"x"], calls))
    with pytest.raises(_http.HttpError):
        _http.get("https://x/")
    assert len(calls) == 1


def test_retrying_tries_again_with_a_longer_wait_and_names_the_error():
    waits, said, calls = [], [], []

    def call():
        calls.append(1)
        if len(calls) < 3:
            raise OSError(f"Could not read uri https://stac.example/catalog.json (attempt {len(calls)})")
        return "ok"

    assert _http.retrying("reading the catalog", call, tries=4, wait_s=15, _sleep=waits.append, log=said.append) == "ok"
    assert waits == [15, 30], "the wait grows with the attempt"
    assert len(said) == 2 and "reading the catalog" in said[0] and "https://stac.example/catalog.json" in said[0]


def test_retrying_raises_the_last_error_after_the_tries():
    calls = []

    def call():
        calls.append(1)
        raise OSError("refused")

    with pytest.raises(OSError, match="refused"):
        _http.retrying("reading", call, tries=3, wait_s=1, _sleep=lambda s: None, log=lambda m: None)
    assert len(calls) == 3

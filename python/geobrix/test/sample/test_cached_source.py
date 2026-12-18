"""Offline tests for ``stac._download.source_copy``: the cache is checked before the host is contacted.

Fake hosts only: a dead one (every call resets the connection) and a live one (answers the probe, serves bytes).
"""

import os
import warnings

import pytest
import requests

from databricks.labs.gbx.core import _http
from databricks.labs.gbx.stac._download import SourceUnavailable, source_copy

HREF = "https://data.worldpop.org/GIS/x/usa_ppp_2020_constrained.tif"
NAME = "usa_ppp_2020_constrained.tif"
HOSTS = ("data.worldpop.org",)
PAYLOAD = b"x" * 4096


class DeadHost:
    """A host that resets every connection; counts the calls it received."""

    def __init__(self):
        self.probes = 0
        self.fetches = 0

    def probe(self):
        self.probes += 1
        raise requests.ConnectionError("Connection reset by peer")

    def fetch(self, url, outpath, allowed_hosts=None, **kw):
        self.fetches += 1
        raise requests.ConnectionError("Connection reset by peer")


class LiveHost:
    """A host with no range support that serves PAYLOAD."""

    def __init__(self, supports_range=False):
        self.probes = 0
        self.fetches = 0
        self.supports_range = supports_range

    def probe(self):
        self.probes += 1
        return _http.RangeProbe(self.supports_range, len(PAYLOAD), None)

    def fetch(self, url, outpath, allowed_hosts=None, **kw):
        self.fetches += 1
        with open(outpath, "wb") as fh:
            fh.write(PAYLOAD)
        return outpath


def _cached(tmp_path, data=PAYLOAD):
    cache = tmp_path / "_source"
    cache.mkdir()
    (cache / NAME).write_bytes(data)
    return str(cache)


def _call(host, cache, **kw):
    return source_copy(
        HREF,
        cache,
        host.probe,
        allowed_hosts=HOSTS,
        max_bytes=10 * len(PAYLOAD),
        fetch=host.fetch,
        **kw,
    )


def test_cached_file_and_dead_host_returns_the_cache_with_no_network_call(tmp_path):
    host = DeadHost()
    cache = _cached(tmp_path)
    path, probe = _call(host, cache)
    assert path == os.path.join(cache, NAME) and probe is None
    assert host.probes == 0 and host.fetches == 0


def test_missing_file_and_dead_host_raises_a_clear_error(tmp_path):
    host = DeadHost()
    with pytest.raises(SourceUnavailable) as err:
        _call(host, str(tmp_path / "_source"))
    msg = str(err.value)
    assert "data.worldpop.org" in msg and "Connection reset by peer" in msg
    assert "no cached copy" in msg and "Fix:" in msg
    assert host.fetches == 0


def test_empty_cached_file_is_not_a_copy(tmp_path):
    host = DeadHost()
    with pytest.raises(SourceUnavailable):
        _call(host, _cached(tmp_path, b""))


def test_missing_file_and_live_host_downloads(tmp_path):
    host = LiveHost()
    cache = str(tmp_path / "_source")
    path, probe = _call(host, cache)
    assert path == os.path.join(cache, NAME)
    assert open(path, "rb").read() == PAYLOAD
    assert host.probes == 1 and host.fetches == 1 and probe.size == len(PAYLOAD)


def test_live_host_with_ranges_and_no_cache_reads_the_href(tmp_path):
    host = LiveHost(supports_range=True)
    path, _ = _call(host, str(tmp_path / "_source"), use_ranges=True)
    assert path is None and host.fetches == 0


def test_untrusted_cache_probes_and_keeps_a_current_copy(tmp_path):
    host = LiveHost()
    cache = _cached(tmp_path)
    path, probe = _call(host, cache, trust_cache=False)
    assert path == os.path.join(cache, NAME)
    assert host.probes == 1 and host.fetches == 0  # current by size: no download


def test_untrusted_cache_with_a_dead_probe_uses_the_cache_and_warns(tmp_path):
    host = DeadHost()
    cache = _cached(tmp_path)
    with pytest.warns(UserWarning, match="data.worldpop.org.*using the cached copy"):
        path, probe = _call(host, cache, trust_cache=False)
    assert path == os.path.join(cache, NAME) and probe is None
    assert host.probes == 1 and host.fetches == 0


def test_a_failed_download_falls_back_to_a_cached_copy_and_warns(tmp_path):
    class ProbesButCannotFetch(DeadHost):
        def probe(self):
            return _http.RangeProbe(
                False, len(PAYLOAD) + 5, None
            )  # not the cached size

    host = ProbesButCannotFetch()
    cache = _cached(tmp_path)
    with pytest.warns(UserWarning, match="using the cached copy"):
        path, _ = _call(host, cache, trust_cache=False)
    assert path == os.path.join(cache, NAME)
    assert host.fetches == 1


def test_a_failed_download_without_a_cache_raises(tmp_path):
    class ProbesButCannotFetch(DeadHost):
        def probe(self):
            return _http.RangeProbe(False, len(PAYLOAD), None)

    with pytest.raises(SourceUnavailable, match="data.worldpop.org"):
        _call(ProbesButCannotFetch(), str(tmp_path / "_source"))


def test_refresh_if_downloads_again_even_when_the_size_matches(tmp_path):
    host = LiveHost()
    cache = _cached(tmp_path, b"y" * len(PAYLOAD))
    path, _ = _call(host, cache, trust_cache=False, refresh_if=lambda p: True)
    assert host.fetches == 1 and open(path, "rb").read() == PAYLOAD


def test_validate_rejects_a_cached_copy(tmp_path):
    host = LiveHost()
    cache = _cached(tmp_path, b"not a zip")
    path, _ = _call(host, cache, validate=lambda p: False)
    assert host.probes == 1 and host.fetches == 1  # not trusted: fetched
    assert open(path, "rb").read() == PAYLOAD


def test_a_refused_host_is_not_swallowed_by_the_cache(tmp_path):
    def refused():
        raise _http.RefusedHref("host not allowed")

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(_http.RefusedHref):
            source_copy(
                HREF,
                _cached(tmp_path),
                refused,
                allowed_hosts=HOSTS,
                max_bytes=1 << 20,
                trust_cache=False,
            )

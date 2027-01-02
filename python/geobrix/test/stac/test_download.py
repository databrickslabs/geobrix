import http.server
import os
import socket
import threading
import time
import types
from test._volume_safe import open_raster
from urllib.parse import urlsplit

import numpy as np
import pytest
from rasterio.transform import from_origin

from databricks.labs.gbx.core import _http
from databricks.labs.gbx.stac._download import (
    download_href,
    fetch_validate_publish,
    read_validate,
    windowed_download,
)


def _write_gtiff(path):
    with open_raster(
        path,
        "w",
        driver="GTiff",
        height=8,
        width=8,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(0, 8, 1, 1),
    ) as dst:
        dst.write((np.arange(64, dtype="uint8")).reshape(1, 8, 8))


def test_read_validate_true_for_real_gtiff(tmp_path):
    p = tmp_path / "ok.tif"
    _write_gtiff(str(p))
    assert read_validate(str(p)) is True


def test_read_validate_false_for_garbage(tmp_path):
    p = tmp_path / "bad.tif"
    p.write_bytes(b"<Error>throttled</Error>" * 100)
    assert read_validate(str(p)) is False


def test_fetch_publishes_only_valid(tmp_path):
    src = tmp_path / "src.tif"
    _write_gtiff(str(src))
    out_dir = tmp_path / "out"

    def get(href, timeout=None, stream=None):
        class R:
            def raise_for_status(self):
                pass

            def iter_content(self, n):
                yield open(str(src), "rb").read()

        return R()

    res = fetch_validate_publish(
        lambda: "http://93.184.216.34/ok.tif", str(out_dir), "ok.tif", get=get
    )
    assert res == os.path.join(str(out_dir), "ok.tif")
    assert os.path.exists(res)


def test_fetch_retries_then_gives_up_on_bad(tmp_path):
    out_dir = tmp_path / "out"
    tries = {"n": 0}

    def get(href, timeout=None, stream=None):
        tries["n"] += 1

        class R:
            def raise_for_status(self):
                pass

            def iter_content(self, n):
                yield b"throttled-not-a-raster"

        return R()

    res = fetch_validate_publish(
        lambda: "http://93.184.216.34/bad.tif",
        str(out_dir),
        "bad.tif",
        get=get,
        max_tries=3,
        sleep=lambda s: None,
    )
    assert res is None
    assert tries["n"] == 3
    assert not os.path.exists(os.path.join(str(out_dir), "bad.tif"))


# ---------------------------------------------------------------------------
# Hrefs from data: the destination checks (loopback, private, link-local and unspecified addresses refused; every
# redirect hop checked; allowed_hosts; no ~/.netrc). A local server stands in for a host, and a patched resolver
# makes the name `public.test` a public address to the checks and the local server to the socket.
# ---------------------------------------------------------------------------


def _start(routes, tls=None):
    """A local HTTP(S) server on 127.0.0.1: `routes` maps a path to (status, headers, body); `hits` records
    (path, headers). `tls` is a server ssl context, for HTTPS."""
    hits = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append((self.path, dict(self.headers)))
            status, headers, body = routes.get(self.path, (404, {}, b""))
            self.send_response(status)
            for k, v in headers.items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    if tls is not None:
        srv.socket = tls.wrap_socket(srv.socket, server_side=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, types.SimpleNamespace(
        port=srv.server_address[1], hits=hits, routes=routes
    )


@pytest.fixture
def served_tif(tmp_path):
    tif = tmp_path / "served.tif"
    _write_gtiff(str(tif))
    return tif.read_bytes()


@pytest.fixture
def server(monkeypatch, served_tif):
    """A local HTTP server: `routes` maps a path to (status, headers, body); `hits` records (path, headers)."""
    for var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(var, raising=False)
        monkeypatch.delenv(var.lower(), raising=False)
    srv, ns = _start({"/a.tif": (200, {}, served_tif)})
    yield ns
    srv.shutdown()
    srv.server_close()


def _network(monkeypatch, names, routes):
    """The rows' resolver and network: ``names`` maps a host name to the addresses the checks see (the
    ``_addresses`` seam); ``routes`` maps a name or an address to the local (host, port) a socket reaches for it
    (a route ignores the port the URL names)."""
    real_getaddrinfo = socket.getaddrinfo

    def getaddrinfo(host, port, *args, **kwargs):
        if host in routes:
            host, port = routes[host]
        return real_getaddrinfo(host, port, *args, **kwargs)

    def addresses(host, port):
        if host in names:
            return list(names[host])
        try:  # any other host resolves as it really does (a literal address to itself)
            infos = real_getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except OSError:
            return []
        return list(dict.fromkeys(info[4][0] for info in infos))

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    monkeypatch.setattr(_http, "_addresses", addresses)


@pytest.fixture
def public_test(monkeypatch, server):
    """`public.test` is a public (documentation) address to the checks; the network routes that address, and the
    name itself, to the local server."""
    local = ("127.0.0.1", server.port)
    _network(
        monkeypatch,
        {"public.test": ["93.184.216.34"]},
        {"public.test": local, "93.184.216.34": local},
    )
    return f"http://public.test:{server.port}"


def test_a_loopback_href_is_refused_before_any_request_and_not_retried(
    server, tmp_path
):
    sleeps = []
    res = fetch_validate_publish(
        lambda: f"http://127.0.0.1:{server.port}/a.tif",
        str(tmp_path / "out"),
        "a.tif",
        max_tries=3,
        sleep=sleeps.append,
    )
    assert res is None and server.hits == [] and sleeps == []


@pytest.mark.parametrize(
    "href,kind",
    [
        ("http://169.254.169.254/latest/meta-data/", "cloud metadata"),
        ("http://[fd00:ec2::254]/x", "cloud metadata"),
        ("http://100.100.100.200/latest/meta-data/", "cloud metadata"),
        ("http://[::ffff:100.100.100.200]/x", "cloud metadata"),
        ("http://[fe80::1]/x", "link-local"),
        ("http://10.0.0.5/x", "private"),
        ("http://100.64.0.7/x", "carrier-grade NAT"),
        ("http://0.0.0.0/x", "unspecified"),
        ("http://[::ffff:127.0.0.1]/x", "loopback"),
        # any other address that is not public: documentation, benchmark, multicast, reserved
        ("http://192.0.2.10/x", "non-public"),
        ("http://[2001:db8::1]/x", "non-public"),
        ("http://198.18.0.1/x", "non-public"),
        ("http://224.0.0.1/x", "non-public"),
        ("http://240.0.0.1/x", "non-public"),
        # Azure's WireServer, a platform endpoint; 6to4, whatever IPv4 address it embeds
        ("http://168.63.129.16/machine?comp=goalstate", "cloud metadata"),
        ("http://[2002:a9fe:a9fe::1]/x", "6to4"),
        ("http://[2002:5db8:d822::1]/x", "6to4"),
    ],
)
def test_an_href_to_a_private_destination_is_refused(
    monkeypatch, server, tmp_path, href, kind
):
    # the network routes the literal to the local server, so a check that let it through fetches nothing real
    literal = urlsplit(href).hostname
    _network(monkeypatch, {}, {literal: ("127.0.0.1", server.port)})
    with pytest.raises(_http.RefusedHref, match=f"a {kind} address") as raised:
        download_href(href, str(tmp_path / "x"))
    assert "Fix:" in str(raised.value) and server.hits == []


def test_a_redirect_from_a_public_host_to_a_private_one_is_refused(
    server, public_test, tmp_path
):
    secret = f"http://127.0.0.1:{server.port}/secret"
    server.routes["/a.tif"] = (302, {"Location": secret}, b"")
    server.routes["/secret"] = (200, {}, b"SECRET")
    out = tmp_path / "x"
    with pytest.raises(_http.RefusedHref, match="a loopback address"):
        download_href(f"{public_test}/a.tif", str(out))
    assert [p for p, _h in server.hits] == ["/a.tif"] and not out.exists()


def test_allowed_hosts_refuses_any_other_host_and_fetches_its_own(
    server, public_test, tmp_path
):
    out = tmp_path / "x.tif"
    with pytest.raises(_http.RefusedHref, match="not in allowed_hosts"):
        download_href(f"{public_test}/a.tif", str(out), allowed_hosts=["other.test"])
    assert server.hits == []
    download_href(f"{public_test}/a.tif", str(out), allowed_hosts=[".public.test"])
    assert read_validate(str(out)) and len(server.hits) == 1


def test_an_href_whose_host_is_in_netrc_gets_no_authorization(
    server, public_test, tmp_path, monkeypatch
):
    netrc = tmp_path / "netrc"
    netrc.write_text(
        " ".join(["machine", "public.test", "login", "u", "password", "p"])
    )
    netrc.chmod(0o600)
    monkeypatch.setenv("NETRC", str(netrc))
    download_href(f"{public_test}/a.tif", str(tmp_path / "x.tif"))
    assert len(server.hits) == 1
    assert "Authorization" not in server.hits[0][1], server.hits[0][1]


def test_a_windowed_read_of_a_loopback_href_is_refused_before_gdal_opens_it(
    server, tmp_path
):
    href = f"http://127.0.0.1:{server.port}/a.tif"
    with pytest.raises(_http.RefusedHref, match="a loopback address"):
        windowed_download(href, str(tmp_path / "w.tif"), (2, 2, 5, 6))
    assert server.hits == []


@pytest.fixture
def private_test(monkeypatch, server):
    """To the checks: `stac.corp` is a private (RFC 1918) address and `cgnat.corp` a carrier-grade NAT one (both
    hosts a caller may list), `meta.corp`, `meta6.corp` and `ali.corp` cloud metadata addresses, `ll.corp`
    link-local, `lo.corp` loopback and `doc.corp` a documentation address; the network routes each name and address
    to the local server.
    """
    names = {
        "stac.corp": "10.0.0.5",
        "cgnat.corp": "100.64.0.7",
        "meta.corp": "169.254.169.254",
        "meta6.corp": "fd00:ec2::254",
        "ali.corp": "100.100.100.200",
        "ll.corp": "fe80::1",
        "lo.corp": "127.0.0.1",
        "doc.corp": "192.0.2.10",
        "wire.corp": "168.63.129.16",
        "six.corp": "2002:a00:5::1",
    }
    local = ("127.0.0.1", server.port)
    _network(
        monkeypatch,
        {n: [a] for n, a in names.items()},
        {k: local for k in [*names, *names.values()]},
    )
    return server.port


@pytest.mark.parametrize(
    "host,kind", [("stac.corp", "private"), ("cgnat.corp", "carrier-grade NAT")]
)
def test_a_private_host_the_caller_lists_is_fetched_and_an_unlisted_one_refused(
    server, private_test, tmp_path, host, kind
):
    href = f"http://{host}:{private_test}/a.tif"
    with pytest.raises(_http.RefusedHref, match=f"a {kind} address"):
        download_href(href, str(tmp_path / "x.tif"))
    with pytest.raises(_http.RefusedHref, match="not in allowed_hosts"):
        download_href(href, str(tmp_path / "x.tif"), allowed_hosts=["other.corp"])
    assert server.hits == []
    download_href(href, str(tmp_path / "x.tif"), allowed_hosts=[host])
    assert read_validate(str(tmp_path / "x.tif")) and len(server.hits) == 1


@pytest.mark.parametrize(
    "host,kind",
    [
        ("meta.corp", "cloud metadata"),
        ("meta6.corp", "cloud metadata"),
        ("ali.corp", "cloud metadata"),
        ("ll.corp", "link-local"),
        ("lo.corp", "loopback"),
        ("doc.corp", "non-public"),
        ("wire.corp", "cloud metadata"),
        ("six.corp", "6to4"),
    ],
)
def test_a_listed_loopback_or_metadata_host_is_still_refused(
    server, private_test, tmp_path, host, kind
):
    href = f"http://{host}:{private_test}/a.tif"
    with pytest.raises(_http.RefusedHref, match=f"a {kind} address"):
        download_href(href, str(tmp_path / "x.tif"), allowed_hosts=[host])
    with pytest.raises(_http.RefusedHref, match="a cloud metadata address"):
        download_href(
            "http://169.254.169.254/latest/meta-data/",
            str(tmp_path / "y"),
            allowed_hosts=["169.254.169.254"],
        )
    assert server.hits == []


# The host the check judges is the host the HTTP client connects to: a URL whose authority the two parsers split
# differently (urllib3 ends the authority at a backslash, urlsplit at the next "/") is refused, at the first hop
# and at a redirect hop.
@pytest.mark.parametrize("hop", ["first", "redirect"])
def test_an_href_the_http_client_reads_as_another_host_is_refused(
    server, public_test, tmp_path, hop
):
    split = f"http://127.0.0.1:{server.port}\\@public.test/secret"
    server.routes["/%5C@public.test/secret"] = (200, {}, b"SECRET")
    href = split
    if hop == "redirect":
        server.routes["/a.tif"] = (302, {"Location": split}, b"")
        href = f"{public_test}/a.tif"
    out = tmp_path / "x"
    with pytest.raises(_http.RefusedHref, match="reads this URL's host as 127.0.0.1"):
        download_href(href, str(out))
    first = ["/a.tif"] if hop == "redirect" else []
    assert [p for p, _h in server.hits] == first and not out.exists()


def test_a_name_with_a_private_address_among_public_ones_is_refused(
    monkeypatch, server, tmp_path
):
    local = ("127.0.0.1", server.port)
    _network(
        monkeypatch,
        {"multi.test": ["93.184.216.34", "10.0.0.5"]},
        {"multi.test": local, "93.184.216.34": local, "10.0.0.5": local},
    )
    with pytest.raises(_http.RefusedHref, match="10.0.0.5, a private address"):
        download_href(f"http://multi.test:{server.port}/a.tif", str(tmp_path / "x"))
    assert server.hits == []


@pytest.mark.parametrize("location", ["file:///etc/passwd", "ftp://127.0.0.1/x"])
def test_a_redirect_to_another_scheme_is_refused(
    server, public_test, tmp_path, location
):
    server.routes["/a.tif"] = (302, {"Location": location}, b"")
    with pytest.raises(_http.RefusedHref, match="only as an http"):
        download_href(f"{public_test}/a.tif", str(tmp_path / "x"))
    assert [p for p, _h in server.hits] == ["/a.tif"]


def test_a_redirect_chain_stops_at_the_hop_limit(server, public_test, tmp_path):
    server.routes["/a.tif"] = (302, {"Location": "/a.tif"}, b"")
    with pytest.raises(_http.RefusedHref, match=f"more than {_http.MAX_REDIRECTS}"):
        download_href(f"{public_test}/a.tif", str(tmp_path / "x"))
    assert len(server.hits) == _http.MAX_REDIRECTS + 1


def test_the_request_goes_to_the_address_the_check_approved(
    monkeypatch, server, tmp_path
):
    """A name that resolves again at connect time (DNS rebinding) to another host: the request goes to the
    checked address, with the name in its Host header, and never to the rebound one."""
    rebound_srv, rebound = _start({"/a.tif": (200, {}, b"SECRET")})
    try:
        _network(
            monkeypatch,
            {"public.test": ["93.184.216.34"]},
            {
                "public.test": ("127.0.0.1", rebound.port),
                "93.184.216.34": ("127.0.0.1", server.port),
            },
        )
        out = tmp_path / "x.tif"
        download_href(f"http://public.test:{server.port}/a.tif", str(out))
    finally:
        rebound_srv.shutdown()
        rebound_srv.server_close()
    assert rebound.hits == [] and read_validate(str(out))
    assert [h.get("Host") for _p, h in server.hits] == [f"public.test:{server.port}"]


def _certificates(tmp_path):
    """A test CA, and a server certificate and key it signed for each of public.test and other.test."""
    import shutil
    import subprocess

    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("PRECONDITION MISSING: no openssl to make the test certificates")

    def run(*args):
        subprocess.run([openssl, *map(str, args)], check=True, capture_output=True)

    ca_key, ca = tmp_path / "ca.key", tmp_path / "ca.pem"
    run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", ca_key, "-out", ca, "-days", "1",
        "-subj", "/CN=GeoBrix test CA", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign")  # fmt: skip
    leaves = {}
    for name in ("public.test", "other.test"):
        key, csr, crt = (tmp_path / f"{name}.{e}" for e in ("key", "csr", "pem"))
        ext = tmp_path / f"{name}.ext"
        ext.write_text(
            f"subjectAltName=DNS:{name}\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\nauthorityKeyIdentifier=keyid,issuer\n"
        )
        run(
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            key,
            "-out",
            csr,
            "-subj",
            f"/CN={name}",
        )
        run("x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key, "-CAcreateserial", "-out", crt,
            "-days", "1", "-extfile", ext)  # fmt: skip
        leaves[name] = (crt, key)
    return ca, leaves


def _closed_port() -> int:
    """A local port nothing listens on (a connect to it is refused at once)."""
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


@pytest.fixture
def https_server(monkeypatch, served_tif, tmp_path):
    """start(name) -> an HTTPS server whose certificate names ``name``, signed by a test CA the fetch trusts
    (REQUESTS_CA_BUNDLE). Only the checked address of public.test routes to it; the name itself routes to a closed
    local port, so a fetch that resolved the name again would reach nothing."""
    import ssl

    ca, leaves = _certificates(tmp_path)
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(ca))
    started = []

    def start(name):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(*map(str, leaves[name]))
        srv, ns = _start({"/a.tif": (200, {}, served_tif)}, tls=ctx)
        started.append(srv)
        _network(
            monkeypatch,
            {"public.test": ["93.184.216.34"]},
            {
                "93.184.216.34": ("127.0.0.1", ns.port),
                "public.test": ("127.0.0.1", _closed_port()),
            },
        )
        return ns

    yield start
    for srv in started:
        srv.shutdown()
        srv.server_close()


def test_a_pinned_https_fetch_checks_the_certificate_against_the_host_name(
    https_server, tmp_path
):
    """The connection goes to the checked address, and TLS still names and verifies the host: the server's
    certificate for public.test passes, one for another name fails."""
    import requests

    for name, ok in (("public.test", True), ("other.test", False)):
        ns = https_server(name)
        out = tmp_path / f"{name}.tif"
        href = f"https://public.test:{ns.port}/a.tif"
        if ok:
            download_href(href, str(out))
            assert read_validate(str(out)) and len(ns.hits) == 1
        else:
            with pytest.raises(requests.exceptions.SSLError):
                download_href(href, str(out))
            assert ns.hits == [] and not out.exists()


def test_an_https_href_with_user_info_is_fetched_pinned_with_its_credentials(
    https_server, tmp_path
):
    """User info in an href goes as the request's credentials; the URL sent is the checked address alone, so the
    pinned transport (TLS named for the host) carries it."""
    import base64

    ns = https_server("public.test")
    out = tmp_path / "u.tif"
    download_href(f"https://u:p%40ss@public.test:{ns.port}/a.tif", str(out))
    assert read_validate(str(out)) and len(ns.hits) == 1
    assert ns.hits[0][1].get("Authorization") == "Basic " + base64.b64encode(
        b"u:p@ss"
    ).decode("ascii")


def test_the_network_guard_stops_a_connect_off_loopback_before_it_leaves(
    monkeypatch,
):
    """The rows' guard (test/stac/conftest.py) refuses a connect to any address off loopback before the real
    connect runs. Shown on a stub connect: nothing is dialled whatever the guard does.
    """
    from test._net_guard import install_loopback_only

    dialled = []

    def stub(sock, address):
        dialled.append(address)

    refused = install_loopback_only(monkeypatch, connect=stub)
    sock = socket.socket()
    try:
        with pytest.raises(OSError, match="no connection off loopback"):
            sock.connect(("192.0.2.1", 9))
        sock.connect(("127.0.0.1", 9))
    finally:
        sock.close()
    assert dialled == [("127.0.0.1", 9)] and refused == [("192.0.2.1", 9)]


def test_a_windowed_read_of_an_href_without_slashes_is_refused_before_gdal_opens_it(
    server, tmp_path
):
    """rasterio reads ``https:host/path`` (no ``//``) as an https URL; the windowed read judges the href by the
    same parse, so it is refused, not handed to GDAL."""
    href = f"http:127.0.0.1:{server.port}/a.tif"
    with pytest.raises(_http.RefusedHref, match="only as an http"):
        windowed_download(href, str(tmp_path / "w.tif"), (2, 2, 5, 6))
    assert server.hits == []


# ---------------------------------------------------------------------------
# Range probe and the checked streaming download (a server with no range support, like data.worldpop.org).
# ---------------------------------------------------------------------------


def test_probe_range_sees_a_server_that_ignores_range(server, public_test, served_tif):
    info = _http.probe_range(f"{public_test}/a.tif", allowed_hosts=[".public.test"])
    assert info.supports_range is False and info.size == len(served_tif)
    assert server.hits[0][1].get("Range") == "bytes=0-0"  # one byte was asked for


def test_probe_range_sees_a_server_that_honors_range(monkeypatch):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(206)
            self.send_header("Content-Range", "bytes 0-0/12345")
            self.send_header("ETag", '"e1"')
            self.send_header("Content-Length", "1")
            self.end_headers()
            self.wfile.write(b"x")

        def log_message(self, *args):
            pass

    for var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(var, raising=False)
        monkeypatch.delenv(var.lower(), raising=False)
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    local = ("127.0.0.1", srv.server_address[1])
    _network(
        monkeypatch,
        {"public.test": ["93.184.216.34"]},
        {"public.test": local, "93.184.216.34": local},
    )
    try:
        info = _http.probe_range(f"http://public.test:{local[1]}/a.tif")
    finally:
        srv.shutdown()
        srv.server_close()
    assert info == _http.RangeProbe(True, 12345, '"e1"')


def test_probe_range_reports_last_modified_when_there_is_no_etag(monkeypatch):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(206)
            self.send_header("Content-Range", "bytes 0-0/3758023527")
            self.send_header("Last-Modified", "Mon, 05 Oct 2026 16:31:44 GMT")
            self.send_header("Content-Length", "1")
            self.end_headers()
            self.wfile.write(b"x")

        def log_message(self, *args):
            pass

    for var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(var, raising=False)
        monkeypatch.delenv(var.lower(), raising=False)
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    local = ("127.0.0.1", srv.server_address[1])
    _network(
        monkeypatch,
        {"public.test": ["93.184.216.34"]},
        {"public.test": local, "93.184.216.34": local},
    )
    try:
        info = _http.probe_range(f"http://public.test:{local[1]}/NationalCSB.zip")
    finally:
        srv.shutdown()
        srv.server_close()
    assert info == _http.RangeProbe(
        True, 3758023527, None, "Mon, 05 Oct 2026 16:31:44 GMT"
    )


def test_probe_range_applies_the_allow_list_before_any_request(server, public_test):
    with pytest.raises(_http.RefusedHref, match="not in allowed_hosts"):
        _http.probe_range(f"{public_test}/a.tif", allowed_hosts=["other.test"])
    assert server.hits == []


def test_download_refuses_a_size_mismatch_and_accepts_a_match(
    server, public_test, tmp_path, served_tif
):
    url = f"{public_test}/a.tif"
    with pytest.raises(OSError, match="expected"):
        _http.download(url, str(tmp_path / "x.tif"), expected_size=len(served_tif) + 1)
    out = tmp_path / "ok.tif"
    _http.download(url, str(out), expected_size=len(served_tif))
    assert out.stat().st_size == len(served_tif)


def test_local_source_copy_publishes_only_a_full_copy(
    server, public_test, tmp_path, served_tif
):
    from databricks.labs.gbx.stac._download import local_source_copy

    url = f"{public_test}/a.tif"
    cache = tmp_path / "cache"
    short = _http.RangeProbe(False, len(served_tif) + 5, None)
    with pytest.raises(OSError):
        local_source_copy(url, str(cache), short, allowed_hosts=[".public.test"])
    assert not (cache / "a.tif").exists()
    assert not (cache / ".gbx_scratch").exists()
    good = _http.RangeProbe(False, len(served_tif), None)
    path = local_source_copy(url, str(cache), good, allowed_hosts=[".public.test"])
    assert os.path.getsize(path) == len(served_tif)
    n = len(server.hits)
    assert (
        local_source_copy(url, str(cache), good, allowed_hosts=[".public.test"]) == path
    )
    assert len(server.hits) == n  # reused by size: no second fetch


# ---------------------------------------------------------------------------
# Download bounds and ETag handling: a server that streams a body of its own size, with or without a
# Content-Length, and says what ETag it likes.
# ---------------------------------------------------------------------------


@pytest.fixture
def stream_server(monkeypatch):
    """``make(total, length=True, etag=None)`` -> (url, state): a server that streams ``total`` bytes in 64 KiB
    pieces (state.sent counts what left it), with a Content-Length only when ``length``. ``state.wait_served(n)``
    waits until ``n`` requests have ended on the server side: the handler counts a piece after the client may already
    have returned, so a test that reads ``state.sent`` after a whole body waits for it first.
    """
    servers = []

    def make(total, length=True, etag=None):
        done = threading.Condition()
        state = types.SimpleNamespace(sent=0, served=0)

        def wait_served(n, timeout=30.0):
            with done:
                assert done.wait_for(
                    lambda: state.served >= n, timeout
                ), f"the server ended {state.served} requests, not {n}"

        state.wait_served = wait_served

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                if etag is not None:
                    self.send_header("ETag", etag)
                if length:
                    self.send_header("Content-Length", str(total))
                self.end_headers()  # without a length the body ends when the connection closes (HTTP/1.0)
                piece = b"x" * 65536
                try:
                    while state.sent < total:
                        n = min(len(piece), total - state.sent)
                        self.wfile.write(piece[:n])
                        state.sent += n
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    with done:
                        state.served += 1
                        done.notify_all()

            def log_message(self, *args):
                pass

        for var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
            monkeypatch.delenv(var, raising=False)
            monkeypatch.delenv(var.lower(), raising=False)
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        servers.append(srv)
        local = ("127.0.0.1", srv.server_address[1])
        _network(
            monkeypatch,
            {"public.test": ["93.184.216.34"]},
            {"public.test": local, "93.184.216.34": local},
        )
        return f"http://public.test:{local[1]}/big.tif", state

    yield make
    for srv in servers:
        srv.shutdown()
        srv.server_close()


MIB = 1 << 20


def test_stream_with_no_content_length_is_cut_off_at_max_bytes(stream_server, tmp_path):
    url, state = stream_server(64 * MIB, length=False)
    out = tmp_path / "x.tif"
    with pytest.raises(OSError, match="Fix:"):
        _http.download(url, str(out), max_bytes=2 * MIB)
    assert not out.exists()  # the partial file is removed
    assert state.sent < 32 * MIB  # the stream was dropped long before it ended


def test_body_longer_than_the_probed_size_is_cut_off_early(stream_server, tmp_path):
    url, state = stream_server(64 * MIB, length=False)
    out = tmp_path / "x.tif"
    with pytest.raises(OSError, match="Fix:"):
        _http.download(
            url, str(out), expected_size=1 * MIB
        )  # the file grew past the probe
    assert not out.exists() and state.sent < 32 * MIB


def test_content_length_over_the_limit_is_refused_before_a_byte_is_read(
    stream_server, tmp_path
):
    url, state = stream_server(8 * MIB, length=True)
    with pytest.raises(OSError, match="limit"):
        _http.download(url, str(tmp_path / "x.tif"), max_bytes=1 * MIB)
    assert not (tmp_path / "x.tif").exists()


def test_download_without_bounds_is_unchanged(stream_server, tmp_path):
    url, _ = stream_server(3 * MIB, length=False)
    out = tmp_path / "x.tif"
    _http.download(url, str(out))  # no max_bytes, no expected_size: as before
    assert out.stat().st_size == 3 * MIB


def test_a_weak_etag_equal_to_the_probes_is_accepted(stream_server, tmp_path):
    url, _ = stream_server(1000, etag='W/"abc"')
    out = tmp_path / "x.tif"
    _http.download(url, str(out), expected_size=1000, expected_etag='"abc"')
    assert out.stat().st_size == 1000


def test_a_different_etag_with_the_right_size_warns_and_keeps_the_file(
    stream_server, tmp_path
):
    url, _ = stream_server(1000, etag='"other"')
    out = tmp_path / "x.tif"
    with pytest.warns(UserWarning, match="ETag"):
        _http.download(url, str(out), expected_size=1000, expected_etag='"abc"')
    assert out.stat().st_size == 1000


def test_a_size_mismatch_is_still_refused_whatever_the_etag(stream_server, tmp_path):
    url, _ = stream_server(1000, etag='"abc"')
    out = tmp_path / "x.tif"
    with pytest.raises(OSError, match="expected 1001"):
        _http.download(url, str(out), expected_size=1001, expected_etag='"abc"')
    assert not out.exists()


def test_a_different_etag_with_no_size_to_vouch_is_refused(stream_server, tmp_path):
    url, _ = stream_server(1000, etag='"other"')
    with pytest.raises(OSError, match="ETag"):
        _http.download(url, str(tmp_path / "x.tif"), expected_etag='"abc"')


def test_a_response_with_no_etag_is_not_checked_against_one(stream_server, tmp_path):
    url, _ = stream_server(1000)
    out = tmp_path / "x.tif"
    _http.download(url, str(out), expected_size=1000, expected_etag='"a"')
    assert (
        out.read_bytes() == b"x" * 1000
    )  # the bytes landed, unchecked against the absent ETag


def test_local_source_copy_caps_an_unsized_stream(stream_server, tmp_path):
    from databricks.labs.gbx.stac._download import local_source_copy

    url, state = stream_server(64 * MIB, length=False)
    cache = tmp_path / "cache"
    with pytest.raises(OSError, match="Fix:"):
        local_source_copy(
            url,
            str(cache),
            _http.RangeProbe(False, None, None),
            allowed_hosts=[".public.test"],
            max_bytes=2 * MIB,
        )
    assert not list(cache.rglob("*.tif")) and not (cache / ".gbx_scratch").exists()
    assert state.sent < 32 * MIB


def test_cached_copy_is_redownloaded_when_the_etag_differs(stream_server, tmp_path):
    from databricks.labs.gbx.stac._download import local_source_copy

    url, state = stream_server(1000, etag='"v1"')
    cache = str(tmp_path / "cache")
    kw = {"allowed_hosts": [".public.test"]}
    path = local_source_copy(url, cache, _http.RangeProbe(False, 1000, '"v1"'), **kw)
    assert open(path + ".etag").read() == '"v1"'
    state.wait_served(1)  # the handler counts its last piece after the client has it
    state.sent = 0
    # same size, a weak form of the same ETag: reused, nothing sent
    local_source_copy(url, cache, _http.RangeProbe(False, 1000, 'W/"v1"'), **kw)
    assert state.sent == 0 and state.served == 1
    # same size, a new ETag: the file changed, so it comes down again
    local_source_copy(url, cache, _http.RangeProbe(False, 1000, '"v2"'), **kw)
    state.wait_served(2)
    assert state.sent == 1000
    assert open(path + ".etag").read() == '"v2"'


# --- download_ranges: one large file as byte ranges on threads ---------------------------------------------------


def _refused_early(handler, rng, status_whole, dropped, drop_probe) -> bool:
    """The answers of ``_range_server`` that come before any body: an HTTP error status for the whole file, or a
    one-byte probe that hangs up before its status line. True when it answered."""
    if rng is None and status_whole is not None:
        handler.send_response(status_whole)
        handler.send_header("Content-Length", "0")
        handler.end_headers()
        return True
    if rng == "bytes=0-0" and dropped["probe"] < drop_probe:
        dropped["probe"] += 1
        handler.close_connection = (
            True  # no status line: the client sees the connection close
        )
        return True
    return False


def _range_server(
    monkeypatch, body, *, honor=True, last_modified=None, short=None, flood=None, length_off=0, sent=None,
    encoding=None, drop=None, content_range=None, cut=None, drop_whole=0, drop_probe=0, status_whole=None,
):  # fmt: skip
    """A local server of ``body`` at ``/f.zip`` that honors ``Range`` (206) unless ``honor`` is False (200, whole).

    ``last_modified(start)`` gives the Last-Modified of the part that starts at ``start``; ``short`` is a start whose
    part is sent one byte short; ``flood`` is a start whose part is followed by up to 64 MiB more, with no
    ``Content-Length`` (the bytes the server got out are added to ``sent``); ``length_off`` is added to every
    ``Content-Length`` (the body sent is that long too). ``encoding`` is sent as the ``Content-Encoding`` of every
    part; ``drop`` is a start whose first answer breaks off half way; ``content_range`` maps a start to the
    ``Content-Range`` its part is sent with (None: none); ``cut`` is a start whose part is sent one byte short with
    no ``Content-Length``. The first ``drop_whole`` answers to a request with no ``Range`` break off half way, and the
    first ``drop_probe`` answers to a one-byte probe hang up before any header. Returns (url, ranges asked for, stop).
    """
    asked = []
    tries = {}
    dropped = {"whole": 0, "probe": 0}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            rng = self.headers.get("Range")
            asked.append(rng)
            if _refused_early(self, rng, status_whole, dropped, drop_probe):
                return
            lm = (
                last_modified(0 if rng is None else int(rng[6:].split("-")[0]))
                if last_modified
                else None
            )
            if rng is None or not honor:
                part, status, extra = body, 200, {}
            else:
                s, e = (int(v) for v in rng[6:].split("-"))
                e = min(e, len(body) - 1)
                part, status = body[s : e + 1], 206
                extra = {"Content-Range": f"bytes {s}-{e}/{len(body)}"}
                if short == s:
                    part = part[:-1]
                if content_range and s in content_range:
                    if content_range[s] is None:
                        del extra["Content-Range"]
                    else:
                        extra["Content-Range"] = content_range[s]
                if encoding:
                    extra["Content-Encoding"] = encoding
                tries[s] = tries.get(s, 0) + 1
            self.send_response(status)
            for k, v in extra.items():
                self.send_header(k, v)
            if lm:
                self.send_header("Last-Modified", lm)
            if status == 206 and flood == s:
                self.end_headers()
                self.wfile.write(part)
                out, block = len(part), b"x" * (1 << 20)
                try:
                    for _ in range(64):
                        self.wfile.write(block)
                        out += len(block)
                except OSError:  # the client hung up
                    pass
                sent.append(out)
                return
            if (
                status == 206 and cut == s
            ):  # no length: the closed connection ends the body
                self.end_headers()
                self.wfile.write(part[:-1])
                return
            part = part + b"y" * length_off
            self.send_header("Content-Length", str(len(part)))
            whole_dropped = rng is None and dropped["whole"] < drop_whole
            if whole_dropped or (
                status == 206 and drop == s and tries[s] == 1
            ):  # says the whole file or part, sends half, hangs up
                dropped["whole"] += int(whole_dropped)
                self.end_headers()
                self.wfile.write(part[: len(part) // 2])
                self.wfile.flush()
                self.close_connection = True
                return
            self.end_headers()
            self.wfile.write(part)

        def log_message(self, *args):
            pass

    for var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(var, raising=False)
        monkeypatch.delenv(var.lower(), raising=False)
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    local = ("127.0.0.1", srv.server_address[1])
    _network(
        monkeypatch,
        {"public.test": ["93.184.216.34"]},
        {"public.test": local, "93.184.216.34": local},
    )

    def stop():
        srv.shutdown()
        srv.server_close()

    return f"http://public.test:{local[1]}/f.zip", asked, stop


_BODY = bytes(range(256)) * 41 + b"tail"  # 10,500 bytes


def test_download_ranges_fetches_the_parts_on_threads_and_joins_them(
    monkeypatch, tmp_path
):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    out = str(tmp_path / "f.zip")
    try:
        _http.download_ranges(
            url,
            out,
            allowed_hosts=[".public.test"],
            expected_size=len(_BODY),
            part_bytes=1000,
            parts=4,
        )
    finally:
        stop()
    assert open(out, "rb").read() == _BODY
    assert sorted(asked, key=lambda r: int(r[6:].split("-")[0])) == [
        f"bytes={s}-{min(s + 999, len(_BODY) - 1)}" for s in range(0, len(_BODY), 1000)
    ]  # 11 ranges, the last one short


def test_download_ranges_with_no_size_is_one_plain_download(monkeypatch, tmp_path):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    out = str(tmp_path / "f.zip")
    try:
        _http.download_ranges(url, out, allowed_hosts=[".public.test"], part_bytes=1000)
    finally:
        stop()
    assert open(out, "rb").read() == _BODY and asked == [None]


def test_download_ranges_falls_back_to_one_stream_when_the_server_ignores_range(
    monkeypatch, tmp_path
):
    url, asked, stop = _range_server(monkeypatch, _BODY, honor=False)
    out = str(tmp_path / "f.zip")
    try:
        _http.download_ranges(
            url,
            out,
            allowed_hosts=[".public.test"],
            expected_size=len(_BODY),
            part_bytes=1000,
            parts=4,
        )
    finally:
        stop()
    assert (
        open(out, "rb").read() == _BODY and asked[-1] is None
    )  # the last request is the plain download


def test_download_ranges_refuses_parts_of_two_versions_of_the_file(
    monkeypatch, tmp_path
):
    def last_modified(start):
        return (
            "Mon, 05 Oct 2026 16:31:44 GMT"
            if start < 5000
            else "Tue, 06 Oct 2026 09:00:00 GMT"
        )

    url, _, stop = _range_server(monkeypatch, _BODY, last_modified=last_modified)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError, match="changed while it was downloaded"):
            _http.download_ranges(
                url,
                out,
                allowed_hosts=[".public.test"],
                expected_size=len(_BODY),
                part_bytes=1000,
            )
    finally:
        stop()
    assert not os.path.exists(out)


def test_download_ranges_refuses_a_short_part(monkeypatch, tmp_path):
    url, _, stop = _range_server(monkeypatch, _BODY, short=3000)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError, match="bytes 3000-3999"):
            _http.download_ranges(
                url,
                out,
                allowed_hosts=[".public.test"],
                expected_size=len(_BODY),
                part_bytes=1000,
            )
    finally:
        stop()
    assert not os.path.exists(out)


def test_download_ranges_refuses_a_size_over_the_limit_before_any_request(
    monkeypatch, tmp_path
):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    try:
        with pytest.raises(OSError, match="limit"):
            _http.download_ranges(url, str(tmp_path / "f.zip"), allowed_hosts=[".public.test"],
                                  expected_size=len(_BODY), max_bytes=100, part_bytes=1000)  # fmt: skip
    finally:
        stop()
    assert asked == []


def test_download_ranges_applies_the_allow_list(monkeypatch, tmp_path):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    try:
        with pytest.raises(_http.RefusedHref):
            _http.download_ranges(url, str(tmp_path / "f.zip"), allowed_hosts=["other.test"],
                                  expected_size=len(_BODY), part_bytes=1000)  # fmt: skip
    finally:
        stop()
    assert asked == []


def _ranges(url, out, **kw):
    return _http.download_ranges(
        url, out, allowed_hosts=[".public.test"], expected_size=len(_BODY), part_bytes=1000, parts=2, **kw
    )  # fmt: skip


def test_download_ranges_refuses_an_encoded_part(monkeypatch, tmp_path):
    # the byte counts are of the file itself: a part sent gzip-encoded is refused before a byte is written
    url, _, stop = _range_server(monkeypatch, _BODY, encoding="gzip")
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError, match=r"Content-Encoding 'gzip'"):
            _ranges(url, out)
    finally:
        stop()
    assert not os.path.exists(out)


def test_download_ranges_tries_a_dropped_part_again(monkeypatch, tmp_path):
    url, asked, stop = _range_server(monkeypatch, _BODY, drop=3000)
    out = str(tmp_path / "f.zip")
    try:
        _ranges(url, out)
    finally:
        stop()
    assert open(out, "rb").read() == _BODY
    assert asked.count("bytes=3000-3999") == 2  # once broken, once whole


def test_download_tries_a_dropped_stream_again(monkeypatch, tmp_path):
    # a connection that drops part way is tried again from the start, under the same checks
    url, asked, stop = _range_server(monkeypatch, _BODY, drop_whole=1)
    out = str(tmp_path / "f.zip")
    try:
        _http.download(url, out, allowed_hosts=[".public.test"])
    finally:
        stop()
    assert open(out, "rb").read() == _BODY
    assert asked.count(None) == 2  # once broken, once whole


def test_download_gives_up_after_its_tries_and_leaves_no_file(monkeypatch, tmp_path):
    url, asked, stop = _range_server(monkeypatch, _BODY, drop_whole=10)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError):
            _http.download(url, out, allowed_hosts=[".public.test"])
    finally:
        stop()
    assert asked.count(None) == _http._RANGE_TRIES
    assert not os.path.exists(out)


def test_download_does_not_try_a_refused_host_again(monkeypatch, tmp_path):
    url, asked, stop = _range_server(monkeypatch, _BODY, drop_whole=1)
    try:
        with pytest.raises(_http.RefusedHref):
            _http.download(url, str(tmp_path / "f.zip"), allowed_hosts=["other.test"])
    finally:
        stop()
    assert asked == []


def test_download_asks_once_for_an_http_error_status(monkeypatch, tmp_path):
    url, asked, stop = _range_server(monkeypatch, _BODY, status_whole=503)
    try:
        with pytest.raises(Exception, match="503"):
            _http.download(url, str(tmp_path / "f.zip"), allowed_hosts=[".public.test"])
    finally:
        stop()
    assert asked == [None]  # a status is the server's answer, not a dropped connection


@pytest.mark.parametrize(
    "error, message, retried",
    [
        ("SSLError", "certificate verify failed", False),  # a failed check: a refusal
        (
            "ProxyError",
            "Cannot connect to proxy",
            True,
        ),  # a dropped proxy connection: usually transient
        (
            "ProxyError",
            "Unable to connect to proxy: [Errno 111] Connection refused",
            True,
        ),  # an errno, not an HTTP status
        (
            "ProxyError",
            "Tunnel connection failed: 407 Proxy Authentication Required",
            False,
        ),  # an HTTP answer
    ],
)
@pytest.mark.parametrize("call", ["download", "probe_range", "fetch_range"])
def test_tls_is_a_refusal_a_dropped_proxy_is_tried_again_a_407_is_not(
    monkeypatch, tmp_path, error, message, retried, call
):
    import requests

    tries = []

    def follow(*a, **k):
        tries.append(1)
        raise getattr(requests.exceptions, error)(message)

    monkeypatch.setattr(_http, "_follow", follow)
    monkeypatch.setattr(_http, "_target", lambda *a, **k: None)
    monkeypatch.setattr(_http, "_pause", lambda s: None)
    with pytest.raises(getattr(requests.exceptions, error)):
        if call == "download":
            _http.download("https://public.test/f.zip", str(tmp_path / "f.zip"))
        elif call == "probe_range":
            _http.probe_range("https://public.test/f.zip")
        else:
            _http.fetch_range("https://public.test/f.zip", 0, 9, 100)
    assert len(tries) == (_http._RANGE_TRIES if retried else 1)


def _tls_to_proxy_error():
    """The exception requests raises when the TLS handshake with an HTTPS proxy fails, as the installed
    requests and urllib3 build it: a local proxy that answers plain text where TLS was expected.
    """
    import requests

    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)

    def answer():
        conn, _ = srv.accept()
        with conn:
            conn.recv(1024)
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")

    t = threading.Thread(target=answer, daemon=True)
    t.start()
    proxy = f"https://127.0.0.1:{srv.getsockname()[1]}"
    try:
        requests.get("https://public.test/f.zip", proxies={"https": proxy}, timeout=5)
    except requests.exceptions.RequestException as exc:
        return exc
    finally:
        srv.close()
    raise AssertionError("the request to a plain-text proxy did not fail")


def _chain(exc):
    seen, todo = [], [exc]
    while todo:
        x = todo.pop()
        if not isinstance(x, BaseException) or any(x is y for y in seen):
            continue
        seen.append(x)
        todo += [
            x.__cause__,
            x.__context__,
            getattr(x, "reason", None),
            getattr(x, "original_error", None),
        ]
        todo += [a for a in getattr(x, "args", ()) if isinstance(a, BaseException)]
    return seen


def test_a_tls_failure_to_an_https_proxy_is_a_refusal():
    """requests reports it as a ProxyError (a ConnectionError, not an SSLError), with the SSLError inside."""
    import requests
    import urllib3

    exc = _tls_to_proxy_error()
    assert isinstance(exc, requests.exceptions.ProxyError)
    assert not isinstance(exc, requests.exceptions.SSLError)
    assert any(isinstance(x, urllib3.exceptions.SSLError) for x in _chain(exc))
    assert _http._dropped(exc) is False


def test_the_tls_failure_shape_of_requests_2_32_and_urllib3_2_6_is_a_refusal():
    """The same failure as requests 2.32.5 and urllib3 2.6.3 build it, made by hand:
    ProxyError(MaxRetryError(reason=urllib3 ProxyError(..., SSLError)))."""
    import ssl

    import requests
    import urllib3.exceptions as u

    tls = u.SSLError(
        ssl.SSLError(1, "[SSL: WRONG_VERSION_NUMBER] wrong version number")
    )
    proxied = u.ProxyError("Unable to connect to proxy", tls)
    wrapped = u.MaxRetryError(None, "https://public.test/f.zip", reason=proxied)
    assert (
        _http._dropped(requests.exceptions.ProxyError(wrapped, request=None)) is False
    )
    # a dropped proxy connection, in the same wrapping, is still tried again
    dropped = u.ProxyError(
        "Unable to connect to proxy", u.NewConnectionError(None, "Connection refused")
    )
    again = requests.exceptions.ProxyError(
        u.MaxRetryError(None, "https://public.test/f.zip", reason=dropped)
    )
    assert _http._dropped(again) is True


def test_a_range_takes_the_tries_and_the_pauses_of_a_download(monkeypatch, tmp_path):
    pauses = []
    monkeypatch.setattr(_http, "_pause", pauses.append)
    url, asked, stop = _range_server(monkeypatch, _BODY, drop=0)
    try:
        with pytest.raises(OSError):
            _http.fetch_range(url, 0, 999, len(_BODY), [".public.test"], tries=1)
        assert asked.count("bytes=0-999") == 1 and pauses == []
        assert (
            _http.fetch_range(url, 0, 999, len(_BODY), [".public.test"]) == _BODY[:1000]
        )
    finally:
        stop()
    assert (
        pauses == [] and asked.count("bytes=0-999") == 2
    )  # the server drops the first answer only


def test_a_dropped_range_pauses_before_it_is_tried_again(monkeypatch, tmp_path):
    pauses = []
    monkeypatch.setattr(_http, "_pause", pauses.append)
    url, asked, stop = _range_server(monkeypatch, _BODY, drop=3000)
    out = str(tmp_path / "f.zip")
    try:
        _ranges(url, out)
    finally:
        stop()
    assert open(out, "rb").read() == _BODY and pauses == [0.5]


@pytest.mark.parametrize("tries, ok", [(1, False), (2, True)])
def test_download_takes_the_number_of_tries(monkeypatch, tmp_path, tries, ok):
    # a caller that retries on its own (STAC) passes tries=1, so the tries do not multiply
    url, asked, stop = _range_server(monkeypatch, _BODY, drop_whole=1)
    out = str(tmp_path / "f.zip")
    try:
        if ok:
            _http.download(url, out, allowed_hosts=[".public.test"], tries=tries)
        else:
            with pytest.raises(OSError):
                _http.download(url, out, allowed_hosts=[".public.test"], tries=tries)
    finally:
        stop()
    assert asked.count(None) == tries
    assert os.path.exists(out) == ok


def test_the_tries_are_spaced_by_a_short_bounded_pause(monkeypatch, tmp_path):
    pauses = []
    monkeypatch.setattr(_http, "_pause", pauses.append)
    url, _, stop = _range_server(monkeypatch, _BODY, drop_whole=10, drop_probe=10)
    try:
        with pytest.raises(OSError):
            _http.download(url, str(tmp_path / "f.zip"), allowed_hosts=[".public.test"])
        with pytest.raises(OSError):
            _http.probe_range(url, [".public.test"])
    finally:
        stop()
    assert pauses == [0.5, 1.0, 0.5, 1.0]  # none after the last try


def test_a_stac_href_is_tried_once_by_the_http_layer(monkeypatch, tmp_path):
    # fetch_validate_publish backs off and tries again itself
    from databricks.labs.gbx.stac import _download as stac_download

    seen = {}

    def fake(href, outpath, allowed_hosts=None, tries=None, **kw):
        seen["tries"] = tries
        return outpath

    monkeypatch.setattr(_http, "download", fake)
    stac_download.download_href("https://public.test/f.tif", str(tmp_path / "f.tif"))
    assert seen["tries"] == 1


def test_probe_range_tries_a_dropped_connection_again(monkeypatch):
    url, asked, stop = _range_server(monkeypatch, _BODY, drop_probe=1)
    try:
        probe = _http.probe_range(url, [".public.test"])
    finally:
        stop()
    assert probe.supports_range and probe.size == len(_BODY)
    assert asked == ["bytes=0-0", "bytes=0-0"]


def test_probe_range_gives_up_after_its_tries(monkeypatch):
    url, asked, stop = _range_server(monkeypatch, _BODY, drop_probe=10)
    try:
        with pytest.raises(OSError):
            _http.probe_range(url, [".public.test"])
    finally:
        stop()
    assert asked == ["bytes=0-0"] * _http._RANGE_TRIES


def test_download_ranges_removes_its_parts_when_a_part_fails(monkeypatch, tmp_path):
    from databricks.labs.gbx.pyrx.core import local_temp

    made = []
    real = local_temp.new_local_temp_dir

    def spy(prefix):
        made.append(real(prefix))
        return made[-1]

    monkeypatch.setattr(local_temp, "new_local_temp_dir", spy)
    url, _, stop = _range_server(monkeypatch, _BODY, short=5000)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError, match=r"bytes 5000-5999"):
            _ranges(url, out)
    finally:
        stop()
    assert made and not os.path.exists(made[0])  # the local parts folder is gone
    assert not os.path.exists(out)


def test_download_ranges_refuses_a_short_part_with_no_length(monkeypatch, tmp_path):
    url, _, stop = _range_server(monkeypatch, _BODY, cut=4000)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(
            OSError, match=r"bytes 4000-4999/10500 arrived as 999 bytes"
        ):
            _ranges(url, out)
    finally:
        stop()
    assert not os.path.exists(out)


@pytest.mark.parametrize("sent", ["bytes 0-999/10500", None], ids=["wrong", "missing"])
def test_download_ranges_refuses_a_part_whose_content_range_is_not_its_range(
    monkeypatch, tmp_path, sent
):
    url, _, stop = _range_server(monkeypatch, _BODY, content_range={2000: sent})
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(
            OSError, match=r"asked for bytes 2000-2999/10500, the server sent 206"
        ):
            _ranges(url, out)
    finally:
        stop()
    assert not os.path.exists(out)


def test_download_ranges_stops_a_part_that_runs_past_its_range(monkeypatch, tmp_path):
    # a part with no Content-Length that keeps coming: the stream is cut at the range's size, not read to its end
    sent = []
    url, _, stop = _range_server(monkeypatch, _BODY, flood=2000, sent=sent)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError, match=r"bytes 2000-2999.*more than 1000 bytes"):
            _http.download_ranges(
                url, out, allowed_hosts=[".public.test"], expected_size=len(_BODY), part_bytes=1000, parts=2
            )  # fmt: skip
        for _ in range(100):  # the server notices the hang-up a moment later
            if sent:
                break
            time.sleep(0.05)
    finally:
        stop()
    assert not os.path.exists(out)
    assert sent and sent[0] < 32 * (
        1 << 20
    )  # far short of the 64 MiB the server had to send


def test_download_ranges_refuses_a_part_whose_length_is_not_its_range(
    monkeypatch, tmp_path
):
    url, _, stop = _range_server(monkeypatch, _BODY, length_off=7)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError, match=r"Content-Length of 1007"):
            _http.download_ranges(
                url, out, allowed_hosts=[".public.test"], expected_size=len(_BODY), part_bytes=1000, parts=2
            )  # fmt: skip
    finally:
        stop()
    assert not os.path.exists(out)


def test_download_ranges_caps_the_whole_file_a_server_sends_for_a_range(
    monkeypatch, tmp_path
):
    # a 200 to a range falls back to one plain download, capped at the probed size like any download
    url, asked, stop = _range_server(monkeypatch, _BODY + b"z" * 5000, honor=False)
    out = str(tmp_path / "f.zip")
    try:
        with pytest.raises(OSError, match=r"over the 10500-byte limit"):
            _http.download_ranges(
                url, out, allowed_hosts=[".public.test"], expected_size=len(_BODY), part_bytes=1000, parts=2
            )  # fmt: skip
    finally:
        stop()
    assert not os.path.exists(out)
    assert asked[-1] is None  # the last request is the plain one


# --- fetch_range: a small range of a large file, held in memory ---------------------------------------------------


def test_fetch_range_returns_the_bytes_of_the_range(monkeypatch):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    try:
        got = _http.fetch_range(
            url, 1000, 1999, len(_BODY), allowed_hosts=[".public.test"]
        )
        tail = _http.fetch_range(
            url, 10000, len(_BODY) - 1, len(_BODY), allowed_hosts=[".public.test"]
        )
    finally:
        stop()
    assert got == _BODY[1000:2000] and tail == _BODY[10000:]
    assert asked == ["bytes=1000-1999", "bytes=10000-10499"]


def test_fetch_range_refuses_a_server_that_answers_a_range_with_the_whole_file(
    monkeypatch,
):
    url, _, stop = _range_server(monkeypatch, _BODY, honor=False)
    try:
        with pytest.raises(OSError, match=r"range.*Fix:"):
            _http.fetch_range(
                url, 1000, 1999, len(_BODY), allowed_hosts=[".public.test"]
            )
    finally:
        stop()


def test_fetch_range_refuses_a_length_that_is_not_its_range(monkeypatch):
    url, _, stop = _range_server(monkeypatch, _BODY, length_off=7)
    try:
        with pytest.raises(OSError, match=r"Content-Length of 1007"):
            _http.fetch_range(
                url, 1000, 1999, len(_BODY), allowed_hosts=[".public.test"]
            )
    finally:
        stop()


def test_fetch_range_cuts_off_a_stream_that_runs_past_its_range(monkeypatch):
    sent = []
    url, _, stop = _range_server(monkeypatch, _BODY, flood=2000, sent=sent)
    try:
        with pytest.raises(OSError, match=r"more than 1000 bytes"):
            _http.fetch_range(
                url, 2000, 2999, len(_BODY), allowed_hosts=[".public.test"]
            )
        for _ in range(100):
            if sent:
                break
            time.sleep(0.05)
    finally:
        stop()
    assert sent and sent[0] < 32 * (1 << 20)


def test_fetch_range_refuses_a_range_over_the_cap_before_any_request(monkeypatch):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    try:
        with pytest.raises(OSError, match=r"limit.*Fix:"):
            _http.fetch_range(
                url, 0, 5000, len(_BODY), allowed_hosts=[".public.test"], max_bytes=1000
            )
    finally:
        stop()
    assert asked == []


@pytest.mark.parametrize("start,end", [(-1, 10), (10, 5), (0, 10500), (10500, 10600)])
def test_fetch_range_refuses_a_range_off_the_file(monkeypatch, start, end):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    try:
        with pytest.raises(ValueError, match="Fix:"):
            _http.fetch_range(
                url, start, end, len(_BODY), allowed_hosts=[".public.test"]
            )
    finally:
        stop()
    assert asked == []


def test_fetch_range_applies_the_allow_list(monkeypatch):
    url, asked, stop = _range_server(monkeypatch, _BODY)
    try:
        with pytest.raises(_http.RefusedHref):
            _http.fetch_range(url, 0, 99, len(_BODY), allowed_hosts=["other.test"])
    finally:
        stop()
    assert asked == []

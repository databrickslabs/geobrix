"""Can this workspace reach each source the land task fetches, and if not, why: one row per source in the pre-show check.

`probe(url)` walks the connection one stage at a time, so a failure names its stage with one line of evidence:

- `dns`   the host name does not resolve (a private DNS, or a host that moved);
- `tcp`   no TCP connection on 443 in the time allowed (an egress firewall, or a host that drops cloud address ranges);
- `tls`   the TCP connection opens and the TLS handshake fails (a host or a middlebox that closes it: `UNEXPECTED_EOF`);
- `http`  TLS works and the server answers 5xx (down) or 404/410 (the file moved);
- `ok`    any other answer: the network path and the server are there (an API root may say 403 or 405 to a bare GET, and the land
          task's own requests carry what it needs).

`ENDPOINTS` lists each source's endpoints in the order the land task tries them: the publisher first, then its fallback. The pure
helpers are unit-tested; `probe` makes the calls and never raises.
"""

import socket
import ssl
import time
from urllib.parse import urlparse

# source -> the endpoints the land task tries, in order (a test keeps each URL in land/sources.py)
ENDPOINTS = {
    "wbd_pecos": ["https://prd-tnm.s3.amazonaws.com/StagedProducts/Hydrography/WBD/HU2/GDB/WBD_13_HU2_GDB.zip"],
    "padus_nm": ["https://www.sciencebase.gov/catalog/file/get/6759abcfd34edfeb8710a004?name=PADUS4_1_State_NM_GDB_KMZ.zip"],
    "wells_tx": ["https://gis.rrc.texas.gov/server/rest/services/rrc_public/RRC_Public_Viewer_Srvs/MapServer"],
    "wells_nm": ["https://ocd-hub-nm-emnrd.hub.arcgis.com/api/download/v1/items/387f397ebf164c7aa6a752aac7d22b17/shapefile?layers=0"],
    "pipelines": ["https://services2.arcgis.com/FiaPA4ga0iQKduv3/arcgis/rest/services/Natural_Gas_Interstate_and_Intrastate_Pipelines_1/FeatureServer"],
    "naip": ["https://planetarycomputer.microsoft.com/api/stac/v1"],
    "naip_change": ["https://planetarycomputer.microsoft.com/api/stac/v1"],
    # the TNM API's dataset list: the host and API the DEM downloader asks, answered in under a second (the products root lists first)
    "dem": ["https://tnmaccess.nationalmap.gov/api/v1/datasets"],
    "nlcd": ["https://www.mrlc.gov/downloads/sciweb1/shared/mrlc/data-bundles/Annual_NLCD_LndCov_2025_CU_C1V2.zip"],
    "overture_roads": ["https://stac.overturemaps.org/catalog.json"],
    "rrc_wellbore": ["https://mft.rrc.texas.gov/link/650649b7-e019-4d77-a8e0-d118d6455381"],
    "rrc_p5": ["https://mft.rrc.texas.gov/link/04652169-eed6-4396-9019-2e270e790f6c"],
    "rrc_permits": ["https://mft.rrc.texas.gov/link/beeeab0c-7d07-4111-af88-783c93677b2c"],
    "usgs_water": ["https://api.waterdata.usgs.gov/ogcapi/v0"],
}

STAGES = ("dns", "tcp", "tls", "http", "ok")


def classify_tls_error(exc):
    """A short reading of a handshake failure: the peer closed it, the certificate failed, or the protocol did not agree."""
    text = f"{type(exc).__name__}: {exc}"
    if "EOF" in text or isinstance(exc, (ConnectionResetError, ssl.SSLEOFError)):
        return "the peer closed the TLS handshake (" + text[:160] + ")"
    if "CERTIFICATE_VERIFY_FAILED" in text:
        return "the certificate did not verify (" + text[:160] + ")"
    return text[:200]


def row(source, results, fallback_note="", copy_note=""):
    """`(status, detail)` of a source from the probe of each endpoint (`[(url, stage, evidence)]`, in order) and what the inventory says
    the last fetch used. Reachable on the first endpoint is ok; on a later one ok, naming the fallback; on none `warn` (amber) when the
    Volume holds a valid copy (`copy_note` says which and how old; else `fallback_note`), and `missing` (red) only when it holds none."""
    for i, (url, stage, evidence) in enumerate(results):
        if stage == "ok":
            via = "" if i == 0 else f" (fallback {i}: {urlparse(url).hostname}; the publisher failed at {results[0][1]}: {results[0][2]})"
            return "ok", f"reachable: {urlparse(url).hostname} {evidence}{via}" + (f"; {fallback_note}" if fallback_note else "")
    first = results[0] if results else ("", "dns", "no endpoint listed")
    detail = f"unreachable at {first[1]}: {urlparse(first[0]).hostname}: {first[2]}"
    held = copy_note or fallback_note
    if held:
        return "warn", detail + f"; the Volume holds {held}"
    return "missing", detail


def probe(url, timeout=20.0):
    """`(stage, evidence)` for one URL. Never raises."""
    u = urlparse(url)
    host, port = u.hostname, u.port or 443
    t0 = time.time()
    try:
        addrs = sorted({a[4][0] for a in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)})
    except OSError as exc:
        return "dns", f"{type(exc).__name__}: {exc}"[:200]
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
    except OSError as exc:
        return "tcp", f"{addrs[0]}:{port} {type(exc).__name__}: {exc} after {time.time() - t0:.1f}s"[:200]
    try:
        ctx = ssl.create_default_context()
        tls = ctx.wrap_socket(sock, server_hostname=host, do_handshake_on_connect=False)
        tls.settimeout(timeout)
        tls.do_handshake()
    except (ssl.SSLError, ConnectionResetError, OSError) as exc:
        sock.close()
        return "tls", f"{addrs[0]} TCP open; " + classify_tls_error(exc)
    proto, cipher = tls.version(), (tls.cipher() or ("?",))[0]
    try:
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")
        # a GET of the first byte: some servers refuse HEAD (405); nothing large is read
        tls.sendall(f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: strata-verify\r\nRange: bytes=0-0\r\nConnection: close\r\n\r\n".encode())
        head = tls.recv(256).decode("latin-1", "replace").splitlines()
    except (socket.timeout, TimeoutError):
        # the handshake completed, so the path is open; a server that never answers is down for the land task all the same
        return "http", f"{proto} {cipher}; TLS open, no answer within {timeout:.0f}s"
    except OSError as exc:
        return "http", f"{proto} {cipher}; the connection failed after the handshake: {type(exc).__name__}: {exc}"[:200]
    finally:
        tls.close()
    status = head[0] if head else "no status line"
    code = int(status.split()[1]) if len(status.split()) > 1 and status.split()[1].isdigit() else 0
    stage = "ok" if 0 < code < 500 and code not in (404, 410) else "http"
    return stage, f"{proto} {cipher}; {status} in {time.time() - t0:.1f}s"


def probe_source(source, endpoints=None, timeout=20.0):
    """`[(url, stage, evidence)]` for a source's endpoints, stopping at the first that answers."""
    out = []
    for url in (endpoints or ENDPOINTS.get(source, [])):
        stage, evidence = probe(url, timeout)
        out.append((url, stage, evidence))
        if stage == "ok":
            break
    return out

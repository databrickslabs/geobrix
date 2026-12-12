"""ArcGisFeatureDownloader: page any ArcGIS FeatureServer or MapServer layer into one GeoJSON file.

The downloader asks a layer's ``query`` endpoint for the features that meet an envelope, one page at a time,
and writes them as one GeoJSON FeatureCollection. It keeps the server's own fields. With the default
``out_sr=4326`` the server reprojects to WGS84. With ``out_sr=None`` the downloader reads the layer's own CRS from
its metadata and asks for it, so the coordinates stay as the service stores them and the file names that CRS.

Pages go to a file on local disk, and a page that fails is tried again with a backoff. The file is written whole to the
destination (with its size checked) once every page has arrived and the paged total matches the server's own count. A
failed run leaves no partial file and keeps an earlier one.
The default fetch goes through the same host checks as the other downloaders: ``https`` only, and no host that
resolves to a loopback, private, link-local or cloud-metadata address. Serverless-safe: a driver-side fetch with no
Spark-config mutation or JVM-bridge access.
"""

from __future__ import annotations

import json
import os
import shutil
import time
import warnings
from typing import Sequence
from urllib.parse import urlencode, urlsplit

from databricks.labs.gbx import progress
from databricks.labs.gbx.core import _http
from databricks.labs.gbx.core._http import redact_urls
from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
from databricks.labs.gbx.sample._volume_io import is_transient, publish_file

_TIMEOUT = 120
_BUSY_CODES = frozenset(
    {408, 429, 500, 502, 503, 504}
)  # an error code in a 200 that is worth another try


def _sleep(seconds: float) -> None:
    time.sleep(seconds)  # looked up at call time, so a test can replace it


MAX_PAGES = 10_000
# ArcGIS wkids that mean web mercator; EPSG names it 3857.
_WEB_MERCATOR = frozenset({102100, 102113, 900913})


# Unguarded on purpose: no scheme or host check, and redirects are followed freely. It is kept byte-identical
# for WellsDownloader and FirePerimeterDownloader, which fetch fixed public endpoints. ArcGisFeatureDownloader
# takes any caller URL and uses ``_guarded_get`` instead.
def _default_get(url, params):
    import requests

    r = requests.get(url, params=params, timeout=120)
    r.raise_for_status()
    return r.json()


def _guarded_get(url, params):
    """GET ``url`` with ``params`` and return the JSON body, through the host checks of ``core._http``."""
    session = _http._session()
    try:
        resp, _target = _http._follow(
            session, f"{url}?{urlencode(params)}", None, _TIMEOUT
        )
        with resp:
            resp.raise_for_status()
            return resp.json()
    finally:
        session.close()


def _more_pages(gj) -> bool:
    """True when the server says more rows follow this page.

    ArcGIS reports ``exceededTransferLimit`` at the top level of an ``f=json`` response
    but under the ``properties`` member of an ``f=geojson`` FeatureCollection, e.g.
    ``{"type": "FeatureCollection", "properties": {"exceededTransferLimit": true},
    "features": [...]}``. Read both; reading only the top level stops after page 1.
    """
    if gj.get("exceededTransferLimit"):
        return True
    props = gj.get("properties")
    return bool(isinstance(props, dict) and props.get("exceededTransferLimit"))


def _layer_url(service_url: str, layer: int) -> str:
    base = service_url.rstrip("/")
    if base.endswith("/query"):
        raise ValueError(
            f"service_url {service_url!r} ends in /query. "
            "Fix: pass the service root (.../FeatureServer or .../MapServer) and set layer."
        )
    return f"{base}/{int(layer)}"


def _authority_of(wkid: int):
    """(authority, code, outSR to send) for an ArcGIS wkid.

    Web mercator wkids (102100, 102113, 900913) are EPSG 3857. Any other code comes from the PROJ registries:
    an EPSG code stays EPSG, an Esri-only code is ``ESRI``. A code in neither registry raises.
    """
    wkid = int(wkid)
    if wkid in _WEB_MERCATOR:
        return "EPSG", 3857, 3857
    from databricks.labs.gbx.core.crs import crs_to_canonical, resolve_crs

    try:
        auth, _, code = crs_to_canonical(resolve_crs(wkid)).partition(":")
    except Exception as exc:
        raise ValueError(
            f"wkid {wkid} is in neither the EPSG nor the ESRI registry ({exc}). "
            "Fix: pass out_sr as an EPSG code."
        ) from None
    return auth, int(code), wkid


def _wkid_of(sr):
    """The wkid of an ArcGIS spatialReference dict: ``latestWkid``, else ``wkid``, else None."""
    if isinstance(sr, dict):
        return sr.get("latestWkid") or sr.get("wkid")
    return None


def _raise_on_error(gj, url):
    """ArcGIS answers a bad query with HTTP 200 and an ``error`` member; raise it."""
    err = gj.get("error") if isinstance(gj, dict) else None
    if err:
        parts = (
            [err.get("message"), err.get("details")] if isinstance(err, dict) else [err]
        )
        detail = " ".join(str(p) for p in parts if p)
        raise RuntimeError(
            f"{redact_urls(url)} answered an error: {detail}. "
            "Fix: check the layer number, the where clause and the service's maxRecordCount."
        )


class ArcGisFeatureDownloader:
    """Download one ArcGIS layer's features for an envelope as a GeoJSON file.

    ``service_url`` is the service root (``.../FeatureServer`` or ``.../MapServer``) and ``layer`` picks the
    layer. ``where`` is the layer's SQL filter. ``out_sr`` is the wkid the server reprojects to. ``None``
    reads the layer's own CRS from ``<service_url>/<layer>?f=json`` (``sourceSpatialReference``, else the
    extent's spatial reference) and asks for that, so the coordinates keep the service's CRS. A CRS with an Esri
    authority is named ``urn:ogc:def:crs:ESRI::<wkid>``. A layer with no wkid (a custom CRS) raises: pass an EPSG ``out_sr``. ``_get`` replaces the fetch, ``(url, params) -> dict``, for offline
    tests; it skips the host checks.
    """

    def __init__(
        self,
        service_url: str,
        layer: int = 0,
        *,
        out_sr: int = 4326,
        where: str = "1=1",
        _get=None,
    ):
        scheme = urlsplit(service_url).scheme.lower()
        if scheme != "https":
            raise ValueError(
                f"service_url {service_url!r} must be an https URL. "
                "Fix: use the https:// address of the FeatureServer or MapServer."
            )
        self.service_url = service_url
        self.layer = layer
        self.out_sr = out_sr
        self.where = where
        self._get = _get or _guarded_get
        self._layer_url = _layer_url(service_url, layer)
        self._url = f"{self._layer_url}/query"

    def _resolve_out_sr(self):
        """(outSR to send or None, GeoJSON crs member or None) for this download."""
        wkid = self.out_sr
        if wkid is None:
            meta = self._get(self._layer_url, {"f": "json"})
            _raise_on_error(meta, self._layer_url)
            wkid = _wkid_of(meta.get("sourceSpatialReference")) or _wkid_of(
                (meta.get("extent") or {}).get("spatialReference")
            )
            if wkid is None:
                raise RuntimeError(
                    f"{self._layer_url} names no spatial reference wkid in its metadata. "
                    "Fix: pass out_sr as the EPSG code the data should have."
                )
        auth, code, send = _authority_of(wkid)
        if (auth, code) == ("EPSG", 4326):
            return send, None
        return send, {
            "type": "name",
            "properties": {"name": f"urn:ogc:def:crs:{auth}::{code}"},
        }

    def _query_params(self, bbox):
        if len(tuple(bbox)) != 4:
            raise ValueError(
                f"bbox must be (minx, miny, maxx, maxy) in EPSG:4326, got {bbox!r}."
            )
        w, s, e, n = bbox
        return {
            "where": self.where,
            "geometry": f"{w},{s},{e},{n}",
            "geometryType": "esriGeometryEnvelope",
            "inSR": "4326",
            "spatialRel": "esriSpatialRelIntersects",
        }

    def _count_params(self, bbox):
        return {**self._query_params(bbox), "returnCountOnly": "true", "f": "json"}

    @staticmethod
    def _read_count(gj):
        """``f=json`` answers ``{"count": n}``; ``f=geojson`` answers ``{"properties": {"count": n}}``."""
        count = gj.get("count")
        if count is None and isinstance(gj.get("properties"), dict):
            count = gj["properties"].get("count")
        return int(count) if isinstance(count, (int, float)) else None

    def discover(self, bbox: Sequence[float], page_size: int = 1000) -> int:
        """The number of features the server says meet ``bbox`` (``returnCountOnly``); no file is written.

        ``page_size`` is accepted for parity with ``download`` and unused.
        """
        gj = self._get(self._url, self._count_params(bbox))
        _raise_on_error(gj, self._url)
        count = self._read_count(gj)
        if count is None:
            raise RuntimeError(
                f"{redact_urls(self._url)} did not answer a feature count. "
                "Fix: check the layer supports returnCountOnly, or call download() and read its count."
            )
        return count

    def _server_count(self, bbox):
        """The server's count, or None (with a warning) when it cannot say."""
        try:
            gj = self._get(self._url, self._count_params(bbox))
            _raise_on_error(gj, self._url)
        except Exception as exc:
            warnings.warn(
                f"Could not read the feature count from {redact_urls(self._url)} ({redact_urls(exc)}); "
                "the paged total is not cross-checked.",
                stacklevel=3,
            )
            return None
        return self._read_count(gj)

    def download(
        self,
        bbox: Sequence[float],
        out_path: str,
        *,
        page_size: int = 1000,
        fmt: str = "geojson",
        max_pages: int = MAX_PAGES,
        strict_count: bool = True,
    ) -> dict:
        """Page the layer for ``bbox`` into one GeoJSON file at ``out_path``.

        Returns ``{"path", "features", "pages", "server_count"}``. The file replaces ``out_path`` only after every
        page has arrived and the total matches the server's count. ``max_pages`` stops a server that never stops
        paging. With ``strict_count=False`` a mismatch warns with both numbers and the file is still written. Use it
        for a server whose own count disagrees with its pages.
        """
        if fmt != "geojson":
            raise ValueError(f"fmt {fmt!r} is not supported. Fix: use fmt='geojson'.")
        base = self._query_params(bbox)
        out_sr, crs = self._resolve_out_sr()
        dest = to_local_path(out_path)
        parent = os.path.dirname(os.path.abspath(dest))
        os.makedirs(parent, exist_ok=True)
        scratch = new_local_temp_dir(
            "gbx_arcgis_"
        )  # the pages go to local disk, never to a long-open Volume handle
        try:
            tmp = os.path.join(scratch, os.path.basename(dest))
            with progress.step(f"ArcGIS download: {redact_urls(self._url)}") as st:
                n_feats, n_pages = self._page_to(
                    tmp, base, page_size, out_sr, crs, max_pages
                )
                expected = self._server_count(bbox)
                if expected is not None and expected != n_feats and not strict_count:
                    warnings.warn(
                        f"{redact_urls(self._url)} paged {n_feats} features but the server counts {expected} for "
                        f"bbox {tuple(bbox)}. The file is written because strict_count is False.",
                        stacklevel=2,
                    )
                elif expected is not None and expected != n_feats:
                    raise RuntimeError(
                        f"Paged {n_feats} features but the server reports {expected} for this "
                        f"bbox {tuple(bbox)}. The download would be incomplete. "
                        "Fix: re-run it (the data may have changed while paging); if it "
                        "persists, lower page_size to the service's maxRecordCount, or pass "
                        "strict_count=False when the server's own count is the one that is off."
                    )
                st.rows(n_feats)
            publish_file(
                tmp, dest
            )  # written whole, size checked, tried again with a backoff
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
        return {
            "path": dest,
            "features": n_feats,
            "pages": n_pages,
            "server_count": expected,
        }

    def _get_page(self, params, attempts: int = 4, backoff: float = 2.0):
        """One page, tried again with a backoff on a dropped connection, a timeout, a 5xx or a body that is not JSON:
        a page lost at 900 of 1,400 does not cost the other 899."""
        for attempt in range(1, attempts + 1):
            try:
                gj = self._get(self._url, params)
                err = gj.get("error") if isinstance(gj, dict) else None
                code = err.get("code") if isinstance(err, dict) else None
                if (
                    code in _BUSY_CODES
                ):  # ArcGIS says "busy" or "too many requests" in a 200 with an error member
                    raise OSError(
                        f"{redact_urls(self._url)} answered error {code}: server busy"
                    )
                return gj
            except (OSError, ValueError) as exc:
                refused = isinstance(exc, _http.RefusedHref)
                if (
                    attempt == attempts
                    or refused
                    or not (is_transient(exc) or isinstance(exc, ValueError))
                ):
                    raise
                print(
                    f"... ArcGIS page at offset {params.get('resultOffset')}: {type(exc).__name__}, trying again",
                    flush=True,
                )
                _sleep(backoff * 2 ** (attempt - 1))

    def _page_to(self, tmp, base, page_size, out_sr, crs, max_pages):
        """Write each page's features to ``tmp`` as it arrives; return (features, pages)."""
        n_feats = n_pages = offset = 0
        fh = None
        try:
            while True:
                params = {
                    **base,
                    "outFields": "*",
                    "f": "geojson",
                    "resultOffset": offset,
                    "resultRecordCount": page_size,
                }
                if out_sr is not None:
                    params["outSR"] = out_sr
                if n_pages >= max_pages:
                    raise RuntimeError(
                        f"{redact_urls(self._url)} still reports more rows after {max_pages} pages. "
                        "Fix: the server may ignore resultOffset; narrow the bbox or where, "
                        "or raise max_pages if the layer is that large."
                    )
                gj = self._get_page(params)
                _raise_on_error(gj, self._url)
                page = gj.get("features", [])
                n_pages += 1
                if fh is None:
                    fh = open(tmp, "w")
                    fh.write('{"type": "FeatureCollection"')
                    named = crs or gj.get("crs")
                    if named:
                        fh.write(', "crs": ' + json.dumps(named))
                    fh.write(', "features": [')
                for feat in page:
                    fh.write((", " if n_feats else "") + json.dumps(feat))
                    n_feats += 1
                if not _more_pages(gj) or not page:
                    break
                offset += len(page)
            fh.write("]}")
        finally:
            if fh is not None:
                fh.close()
        return n_feats, n_pages

"""ArcGisFeatureDownloader: page any ArcGIS FeatureServer or MapServer layer into one GeoJSON file.

The downloader asks a layer's ``query`` endpoint for the features that meet an envelope, one page at a time,
and writes them as one GeoJSON FeatureCollection. It keeps the server's own fields. It never changes the
server's CRS unless you pass ``out_sr``.

Pages go to a scratch file beside the destination, which replaces the destination once every page has arrived
and the paged total matches the server's own count. A failed run leaves no partial file and keeps an earlier one.
The default fetch goes through the same host checks as the other downloaders: ``https`` only, and no host that
resolves to a loopback, private, link-local or cloud-metadata address. Serverless-safe: a driver-side fetch with no
Spark-config mutation or JVM-bridge access.
"""

from __future__ import annotations

import json
import os
import warnings
from typing import Sequence
from urllib.parse import urlencode, urlsplit

from databricks.labs.gbx import progress
from databricks.labs.gbx.core import _http
from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.ds._scratch import new_scratch_dir, remove_scratch_dir

_TIMEOUT = 120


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


def _query_url(service_url: str, layer: int) -> str:
    base = service_url.rstrip("/")
    return base if base.endswith("/query") else f"{base}/{int(layer)}/query"


def _raise_on_error(gj, url):
    """ArcGIS answers a bad query with HTTP 200 and an ``error`` member; raise it."""
    err = gj.get("error") if isinstance(gj, dict) else None
    if err:
        parts = (
            [err.get("message"), err.get("details")] if isinstance(err, dict) else [err]
        )
        detail = " ".join(str(p) for p in parts if p)
        raise RuntimeError(
            f"{url} answered an error: {detail}. "
            "Fix: check the layer number, the where clause and the service's maxRecordCount."
        )


class ArcGisFeatureDownloader:
    """Download one ArcGIS layer's features for an envelope as a GeoJSON file.

    ``service_url`` is the service root (``.../FeatureServer`` or ``.../MapServer``) and ``layer`` picks the
    layer. ``where`` is the layer's SQL filter. ``out_sr`` is the EPSG code the server reprojects to
    (``None`` keeps the service's own CRS). ``_get`` replaces the fetch, ``(url, params) -> dict``, for offline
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
        self._url = _query_url(service_url, layer)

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
                f"{self._url} did not answer a feature count. "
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
                f"Could not read the feature count from {self._url} ({exc}); "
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
    ) -> dict:
        """Page the layer for ``bbox`` into one GeoJSON file at ``out_path``.

        Returns ``{"path", "features", "pages"}``. The file replaces ``out_path`` only after every page has
        arrived and the total matches the server's count.
        """
        if fmt != "geojson":
            raise ValueError(f"fmt {fmt!r} is not supported. Fix: use fmt='geojson'.")
        base = self._query_params(bbox)
        dest = to_local_path(out_path)
        parent = os.path.dirname(os.path.abspath(dest))
        os.makedirs(parent, exist_ok=True)
        scratch = new_scratch_dir(parent)
        os.makedirs(scratch, exist_ok=True)
        try:
            tmp = os.path.join(scratch, os.path.basename(dest))
            with progress.step(f"ArcGIS download: {self._url}") as st:
                n_feats, n_pages = self._page_to(tmp, base, page_size)
                expected = self._server_count(bbox)
                if expected is not None and expected != n_feats:
                    raise RuntimeError(
                        f"Paged {n_feats} features but the server reports {expected} for this "
                        f"bbox {tuple(bbox)}. The download would be incomplete. "
                        "Fix: re-run it (the data may have changed while paging); if it "
                        "persists, lower page_size to the service's maxRecordCount."
                    )
                st.rows(n_feats)
            os.replace(tmp, dest)
        finally:
            remove_scratch_dir(scratch)
        return {"path": dest, "features": n_feats, "pages": n_pages}

    def _page_to(self, tmp, base, page_size):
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
                if self.out_sr is not None:
                    params["outSR"] = self.out_sr
                gj = self._get(self._url, params)
                _raise_on_error(gj, self._url)
                page = gj.get("features", [])
                n_pages += 1
                if fh is None:
                    fh = open(tmp, "w")
                    fh.write('{"type": "FeatureCollection"')
                    crs = gj.get("crs") or self._crs_member()
                    if crs:
                        fh.write(', "crs": ' + json.dumps(crs))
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

    def _crs_member(self):
        """A GeoJSON ``crs`` member naming ``out_sr`` when it is not WGS84, so GDAL reads the right CRS."""
        if self.out_sr in (None, 4326):
            return None
        return {
            "type": "name",
            "properties": {"name": f"urn:ogc:def:crs:EPSG::{int(self.out_sr)}"},
        }

"""EiaPipelinesDownloader: the US crude oil and natural gas pipeline lines of the EIA, for a box, as two GeoJSON files.

The U.S. Energy Information Administration publishes both layers as open ArcGIS FeatureServers on ``geo.dot.gov``
(major pipelines, as of January 2020; the layers say "None (public use)"). This preset points
``ArcGisFeatureDownloader`` at the two layers, so it pages them, checks the paged total against the server's count and
writes each file whole. The lines come back as WGS84 lon/lat. A box that holds no pipeline writes an empty
FeatureCollection, not an error.

Since 0.6.2. Serverless-safe: a driver-side fetch with no Spark-config mutation or JVM-bridge access.
"""

from __future__ import annotations

import os
from typing import Sequence

from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.sample.arcgis import ArcGisFeatureDownloader

#: The EIA crude oil pipelines FeatureServer (since 0.6.2).
CRUDE_URL = "https://geo.dot.gov/server/rest/services/Hosted/Crude_Oil_Pipelines_US_EIA/FeatureServer"
#: The EIA natural gas pipelines FeatureServer (since 0.6.2).
GAS_URL = "https://geo.dot.gov/server/rest/services/Hosted/Natural_Gas_Pipelines_US_EIA/FeatureServer"

#: Output file stem and service root of each layer (since 0.6.2); the stem is also the key of the returned counts.
LAYERS = (
    ("crude_oil_pipelines", CRUDE_URL),
    ("natural_gas_pipelines", GAS_URL),
)


class EiaPipelinesDownloader:
    """Stage the EIA crude oil and natural gas pipeline lines for a box as two GeoJSON files (since 0.6.2).

    ``_get`` replaces the fetch, ``(url, params) -> dict``, for offline tests (see ``ArcGisFeatureDownloader``).
    """

    def __init__(self, *, _get=None):
        self._get = _get

    def download(self, bbox: Sequence[float], out_dir: str) -> dict:
        """Write ``crude_oil_pipelines.geojson`` and ``natural_gas_pipelines.geojson`` under ``out_dir`` (since 0.6.2).

        ``bbox`` is ``(west, south, east, north)`` in EPSG:4326 degrees. ``out_dir`` is a Volume or local folder,
        made if it is missing. Returns the feature count of each file, for example
        ``{"crude_oil_pipelines": 31, "natural_gas_pipelines": 1229}``. A file is written whole or not at all.
        """
        box = tuple(bbox)
        if len(box) != 4:
            raise ValueError(
                f"bbox must hold four numbers (west, south, east, north), got {bbox!r}. "
                "Fix: pass the box as (west, south, east, north) in degrees."
            )
        west, south, east, north = box
        if not west < east or not south < north:
            raise ValueError(
                f"the bbox {box} has west at or past east, or south at or past north. "
                "Fix: pass (west, south, east, north) with west < east and south < north."
            )
        folder = to_local_path(out_dir)
        os.makedirs(folder, exist_ok=True)
        counts = {}
        for stem, url in LAYERS:
            got = ArcGisFeatureDownloader(url, 0, out_sr=4326, _get=self._get).download(
                box, os.path.join(folder, f"{stem}.geojson")
            )
            counts[stem] = got["features"]
        return counts

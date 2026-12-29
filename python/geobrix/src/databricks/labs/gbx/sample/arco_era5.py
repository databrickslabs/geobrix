"""A time and area cut of ARCO-ERA5 (Google's public analysis-ready ERA5) on a Unity Catalog Volume.

``zarr_gbx`` reads Volume paths only, so the cut is copied first. The public store is read anonymously over GCS with
obstore (``gs://gcp-public-data-arco-era5``; the store named ``...zarr-v3`` is Zarr v2 on disk). One chunk holds one
hour of the whole globe (721 x 1440, about 4 MB), so a cut fetches one chunk per variable and hour, whatever the box;
the box only makes the copy small. Data: ERA5 (Copernicus Climate Change Service), CC-BY-4.0.

The cut streams. It is read and written a batch of hours at a time (``_BATCH_BYTES`` of the cut's own size, so a box
cut takes many hours a batch and a global cut few), appended to a local Zarr store, then each file is copied whole to
the Volume. Memory holds one batch of the cut plus the chunk being decoded, never the time range; the local disk holds
the cut and nothing else. No dask is needed.

Needs ``xarray`` and ``zarr`` (the env6 wheel's ``zarr`` extra), and ``obstore`` for the public store (imported only
when the store is opened, so the ``_open`` test seam needs no network and no obstore).
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from typing import Callable, Optional, Sequence, Tuple

import numpy as np

from databricks.labs.gbx.sample._volume_io import publish_file

BUCKET = "gcp-public-data-arco-era5"
STORE = "ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
STAMP = "_gbx_cut.json"

#: The most of the cut one batch of hours holds in memory (the chunk being decoded comes on top).
_BATCH_BYTES = 256 * 1024 * 1024


class ArcoEra5Downloader:
    """Stage a time and area cut of ARCO-ERA5 as a consolidated Zarr v2 store on a Volume.

    ``_open`` is the offline test seam: a callable returning the source ``xarray.Dataset``.
    """

    def __init__(
        self,
        bucket: str = BUCKET,
        store: str = STORE,
        _open: Optional[Callable] = None,
    ):
        self.bucket, self.store, self._open = bucket, store, _open

    def _dataset(self):
        if self._open is not None:
            return self._open()
        import xarray as xr
        import zarr
        from obstore.store import GCSStore

        gcs = GCSStore(self.bucket, prefix=self.store, skip_signature=True)
        return xr.open_zarr(
            zarr.storage.ObjectStore(gcs, read_only=True),
            consolidated=True,
            zarr_format=2,
            chunks=None,  # lazy zarr arrays, no dask: the cut loads a batch at a time itself
        )

    def download(
        self,
        out_dir: str,
        *,
        variables: Sequence[str],
        start: str,
        end: str,
        bbox: Optional[Tuple[float, float, float, float]] = None,
        name: Optional[str] = None,
    ) -> str:
        """Write ``<out_dir>/<name>.zarr`` (Zarr v2, consolidated) and return its path.

        ``bbox`` is ``(west, south, east, north)`` in degrees, west and east in -180..180. The cut's ``longitude`` is
        -180..180 and its ``latitude`` runs as the source's does (north to south); ``time`` keeps the source's hours.
        A cut whose ``_gbx_cut.json`` records the same request is not copied again.
        """
        variables = list(variables)
        request = {
            "bucket": self.bucket,
            "store": self.store,
            "variables": variables,
            "start": start,
            "end": end,
            "bbox": list(bbox) if bbox else None,
        }
        key = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()[
            :16
        ]
        out = os.path.join(out_dir, f"{name or 'era5_' + key}.zarr")
        stamp = os.path.join(out, STAMP)
        if os.path.isfile(stamp):
            with open(stamp) as fh:
                if json.load(fh).get("request") == request:
                    return out
        if bbox is not None:
            _check_bbox(bbox)
        ds = self._dataset()
        missing = [v for v in variables if v not in ds.data_vars]
        if missing:
            raise ValueError(
                f"{', '.join(missing)} is not in the store. Fix: pass ARCO-ERA5 variable names, for example "
                "mean_sea_level_pressure, 10m_u_component_of_wind, 2m_temperature"
            )
        hours = ds.get_index("time").slice_indexer(start, end)
        n_hours = len(range(*hours.indices(ds.sizes["time"])))
        if n_hours == 0:
            raise ValueError(
                f"the store has no hour from {start} to {end}. Fix: pass hours from 1940 on, as ISO text"
            )
        lat_idx, lon_idx, lon_new = _box_indexers(ds, bbox)
        if not len(lat_idx) or not len(lon_idx):
            raise ValueError(
                "the box holds no grid point of the store (0.25 degrees). Fix: widen the box to at least 0.25 degrees "
                "each way"
            )
        return self._publish(
            ds[variables], hours, lat_idx, lon_idx, lon_new, out, request
        )

    def _publish(
        self, src, hours, lat_idx, lon_idx, lon_new, out: str, request: dict
    ) -> str:
        """Write the cut on local disk a batch of hours at a time, then copy each file whole to the Volume (no
        rename, no seek on FUSE)."""
        from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

        start, stop, _ = hours.indices(src.sizes["time"])
        sizes = {
            **src.sizes,
            "time": 1,
            "latitude": len(lat_idx),
            "longitude": len(lon_idx),
        }
        per_hour = sum(
            src[v].dtype.itemsize * int(np.prod([sizes[d] for d in src[v].dims]))
            for v in src.data_vars
        )
        step = max(1, _BATCH_BYTES // max(1, per_hour))
        local = new_local_temp_dir("arco_era5_")
        try:
            tree = os.path.join(local, "cut.zarr")
            for first in range(start, stop, step):
                batch = src.isel(
                    time=slice(first, min(first + step, stop)),
                    latitude=lat_idx,
                    longitude=lon_idx,
                ).load()
                batch = batch.assign_coords(longitude=lon_new)
                for v in batch.variables.values():
                    v.encoding = {}
                if first == start:
                    for name in batch.data_vars:
                        v = batch[name]
                        v.encoding["chunks"] = tuple(
                            1 if d == "time" else batch.sizes[d] for d in v.dims
                        )
                    batch.to_zarr(tree, zarr_format=2, consolidated=True, mode="w")
                else:
                    batch.to_zarr(
                        tree,
                        zarr_format=2,
                        consolidated=True,
                        mode="a",
                        append_dim="time",
                    )
                del batch
            _clear_stale_cut(out)
            for dirpath, _, files in os.walk(tree):
                for f in files:
                    path = os.path.join(dirpath, f)
                    dest = os.path.join(out, os.path.relpath(path, tree))
                    os.makedirs(os.path.dirname(dest), exist_ok=True)
                    publish_file(path, dest)
            stamp_src = os.path.join(local, STAMP)
            with open(stamp_src, "w") as fh:
                json.dump({"request": request, "hours": len(range(start, stop))}, fh)
            publish_file(
                stamp_src, os.path.join(out, STAMP)
            )  # last: a stopped copy has no stamp and is copied again
        finally:
            shutil.rmtree(local, ignore_errors=True)
        return out


def _check_bbox(bbox) -> None:
    west, south, east, north = bbox
    if west > east:
        raise ValueError(
            "the box crosses the antimeridian. Fix: cut each side separately"
        )
    if not (-180.0 <= west and east <= 180.0 and -90.0 <= south <= north <= 90.0):
        raise ValueError(
            "the box is outside the globe. Fix: pass (west, south, east, north) with longitude in -180..180 and "
            "latitude in -90..90, south at most north"
        )


def _box_indexers(ds, bbox):
    """Positions of the latitude rows and longitude columns in the box, and the longitudes of those columns, -180..180
    and ascending (the source holds 0..360). A box over 0 degrees is two source ranges; the sort joins them.
    """
    lat = np.asarray(ds.latitude.values)
    lon = ((np.asarray(ds.longitude.values) + 180.0) % 360.0) - 180.0
    if bbox is None:
        lat_keep, lon_keep = np.arange(lat.size), np.arange(lon.size)
    else:
        west, south, east, north = bbox
        lat_keep = np.flatnonzero((lat >= south) & (lat <= north))
        lon_keep = np.flatnonzero((lon >= west) & (lon <= east))
    order = np.argsort(lon[lon_keep], kind="stable")
    lon_keep = lon_keep[order]
    return lat_keep, lon_keep, lon[lon_keep]


def _clear_stale_cut(out: str) -> None:
    """A folder of this name left by another request or a stopped copy is ours to replace (it is a Zarr store:
    ``.zgroup`` or the stamp is in it); anything else is left alone and the copy refuses in ``publish_file``.
    """
    ours = any(os.path.isfile(os.path.join(out, f)) for f in (STAMP, ".zgroup"))
    if out.endswith(".zarr") and os.path.isdir(out) and ours:
        shutil.rmtree(out, ignore_errors=True)


def download_arco_era5(out_dir: str, **kw) -> str:
    """``ArcoEra5Downloader().download(out_dir, **kw)``."""
    return ArcoEra5Downloader().download(out_dir, **kw)

"""HrrrZarrDownloader: hourly NOAA HRRR analysis stores as one plain Zarr v3 cube on a Unity Catalog Volume.

The public ``hrrrzarr`` archive (University of Utah, on the AWS open-data registry) keeps one Zarr v2 store per model
run and hour, ``sfc/YYYYMMDD/YYYYMMDD_HHz_anl.zarr``. Each variable sits three groups deep
(``<level>/<variable>/<level>/<variable>``), and its projection coordinates sit two groups above it, so the archive
reads as no single cube. This helper reads each hour anonymously with obstore, cuts the box, and writes the hours as
one cube of ``time, y, x`` with ``gbx_zarr_write(transactional=False)``: the first batch of hours creates it and the
later batches append. The HRRR Lambert conformal CRS goes in a CF ``grid_mapping`` variable named ``spatial_ref``,
so the cube reads back with its CRS. Data: NOAA HRRR, open to the public (NOAA Open Data Dissemination terms).

The cube holds the box you ask for, cut from the source grid (3 km cells) and kept in the source's own cell order. A
rerun reads no hour the cube holds and adds the new ones after its last hour. The archive is float16 until June 2024
and float32 after, so a range that spans the change keeps the cube's first type.

Since 0.6.2. Needs ``xarray``, ``zarr`` and ``obstore`` (the env6 wheel's ``zarr`` extra) and a Spark session
(``gbx_zarr_write`` writes through one). ``obstore`` is imported only when the archive is opened, so the ``_open``
test seam needs no network.
"""

from __future__ import annotations

import datetime as dt
import os
from typing import Callable, Optional, Sequence, Tuple

import numpy as np

from databricks.labs.gbx.ds._listing import to_local_path

BUCKET = "hrrrzarr"
REGION = "us-west-1"

#: The HRRR grid: Lambert conformal conic, both parallels at 38.5 N, centre 97.5 W, on a sphere of 6371229 m
#: (NCEP's grid 127 description). Its first cell, 21.138123 N and 122.719528 W, falls on x = -2697520.14 m,
#: y = -1587306.15 m, the archive's first projection coordinates.
HRRR_CRS = (
    "+proj=lcc +lat_0=38.5 +lon_0=-97.5 +lat_1=38.5 +lat_2=38.5 +x_0=0 +y_0=0 "
    "+R=6371229 +units=m +no_defs +type=crs"
)

#: (level, variable) of each array to take: 2 m temperature and the 10 m wind components.
DEFAULT_VARIABLES: Tuple[Tuple[str, str], ...] = (
    ("2m_above_ground", "TMP"),
    ("10m_above_ground", "UGRD"),
    ("10m_above_ground", "VGRD"),
)

#: The most hours one write holds. A write is a Spark job, so 24 hours a write is 7 jobs a week, not 168.
_BATCH_HOURS = 24
#: One progress line per this many hours.
_PROGRESS_HOURS = 24

_SRC_Y, _SRC_X = "projection_y_coordinate", "projection_x_coordinate"
_HOUR = np.timedelta64(1, "h")


class HrrrZarrDownloader:
    """Stage a time range and box of the HRRR analysis as one plain Zarr v3 cube on a Volume (since 0.6.2).

    ``variables`` is a tuple of ``(level, variable)`` pairs, as the archive names them (``("2m_above_ground", "TMP")``).
    The cube's variable is named by the second part, so two pairs may not share it. ``_open`` is the offline test
    seam: ``_open(path, t)`` returns an ``xarray.Dataset`` holding the variable that ``path`` ends with, on the
    ``projection_y_coordinate`` and ``projection_x_coordinate`` dimensions.
    """

    def __init__(
        self,
        bucket: str = BUCKET,
        *,
        variables: Sequence[Tuple[str, str]] = DEFAULT_VARIABLES,
        _open: Optional[Callable] = None,
    ):
        variables = tuple((str(lev), str(var)) for lev, var in variables)
        if not variables:
            raise ValueError(
                "variables is empty. Fix: pass (level, variable) pairs such as ('2m_above_ground', 'TMP')."
            )
        names = [var for _, var in variables]
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            raise ValueError(
                f"variable {dupes[0]} appears twice in variables, and the cube names each variable once. "
                "Fix: take it from one level."
            )
        self.bucket, self.variables, self._open = bucket, variables, _open

    @staticmethod
    def hour_path(t: dt.datetime, bucket: str = BUCKET) -> str:
        """The analysis store of the hour ``t`` (UTC; since 0.6.2), for example ``s3://hrrrzarr/sfc/20210213/20210213_06z_anl.zarr``."""
        return f"s3://{bucket}/sfc/{t:%Y%m%d}/{t:%Y%m%d}_{t:%H}z_anl.zarr"

    # -- reading the archive -------------------------------------------------------------------------------------

    def _dataset(self, level: str, var: str, t: dt.datetime):
        """The array of ``var`` in the hour ``t``, lazy, with its projection coordinates."""
        path = f"{self.hour_path(t, self.bucket)}/{level}/{var}"
        try:
            return self._open(path, t) if self._open is not None else _open_s3(path)
        except (FileNotFoundError, KeyError) as exc:
            raise ValueError(
                f"{var} at {t:%Y-%m-%dT%H} (UTC) is not in the archive ({type(exc).__name__}). "
                "Fix: pick hours the archive holds and rerun; the hours already written stay, and a rerun "
                "starts after them."
            ) from exc

    def _read_hour(self, t: dt.datetime, window):
        """``{variable: 2-D values in the box}`` of one hour and the (y, x) coordinates it was cut on."""
        out, coords = {}, None
        for level, var in self.variables:
            ds = self._dataset(level, var, t)
            da = ds[var].rename({_SRC_Y: "y", _SRC_X: "x"})
            y, x = np.asarray(ds[_SRC_Y].values), np.asarray(ds[_SRC_X].values)
            ys, xs = window(y, x)
            if coords is None:
                coords = (y[ys], x[xs])
            out[var] = (da.isel(y=ys, x=xs).values, dict(da.attrs))
        return out, coords

    # -- the cube --------------------------------------------------------------------------------------------------

    def download(
        self,
        out_dir: str,
        *,
        start: dt.datetime,
        end: dt.datetime,
        bbox: Optional[Tuple[float, float, float, float]] = None,
        name: str = "hrrr_cube.zarr",
        spark=None,
    ) -> str:
        """Write ``<out_dir>/<name>`` (a plain Zarr v3 cube) and return its path (since 0.6.2).

        ``start`` and ``end`` are whole UTC hours (a ``datetime``; one with a zone is converted to UTC), inclusive at
        both ends. ``bbox`` is ``(west, south, east, north)`` in degrees; ``None`` takes the whole HRRR grid
        (1059 x 1799 cells). The cube holds every source cell that may touch the box.

        A cube of the same name that this helper wrote, for the same box and variables, is reused: the hours it holds
        are not read again and the new hours are appended after its last. Hours before its first are refused. Any
        other folder of that name is refused and left alone. One writer per name at a time.
        """
        from pyspark.sql import SparkSession

        start, end = _whole_hour(start, "start"), _whole_hour(end, "end")
        if end < start:
            raise ValueError(
                f"end {end:%Y-%m-%dT%H} is before start {start:%Y-%m-%dT%H}. Fix: pass start first, then end."
            )
        if bbox is not None:
            _check_bbox(bbox)
        spark = spark or SparkSession.getActiveSession()
        if spark is None:
            raise ValueError(
                "no Spark session is active, and the cube is written through one. Fix: pass spark=spark."
            )
        hours = _hours(start, end)
        folder = to_local_path(out_dir)
        out = os.path.join(folder, name)

        # The grid and the box come from the first hour's first array (its coordinates are small).
        first = self._dataset(*self.variables[0], hours[0])
        window = _window_of(first, bbox)
        y0, x0 = np.asarray(first[_SRC_Y].values), np.asarray(first[_SRC_X].values)
        ys, xs = window(y0, x0)
        grid = (y0[ys], x0[xs])

        held, dtypes = self._existing(out, grid)
        todo = [t for t in hours if np.datetime64(t, "h") not in held]
        if held and todo and np.datetime64(todo[0], "h") < max(held):
            raise ValueError(
                f"hour {todo[0]:%Y-%m-%dT%H} is before the cube's last hour, and a cube takes hours only after its "
                "last. Fix: start at or after the cube's first hour with no hole, or pass another name."
            )
        if not todo:
            return out
        os.makedirs(folder, exist_ok=True)
        self._write(spark, out, todo, window, grid, created=bool(held), dtypes=dtypes)
        return out

    def _existing(self, out: str, grid):
        """(hours held, dtype of each variable) of a cube already at ``out``; ``(set(), {})`` when there is none.

        A folder that is not a cube of this helper for the same box and variables is refused.
        """
        if not os.path.exists(out) or (os.path.isdir(out) and not os.listdir(out)):
            return set(), {}
        import xarray as xr

        wanted = sorted(var for _, var in self.variables)
        try:
            cube = xr.open_zarr(out, consolidated=False, chunks=None)
        except (
            Exception
        ) as exc:  # noqa: BLE001 - whatever says "not a Zarr store" is one refusal
            raise ValueError(
                f"{out} exists and is not a cube of HrrrZarrDownloader ({type(exc).__name__}). "
                "Fix: pass another name, or remove it yourself."
            ) from exc
        with cube:
            have = sorted(v for v in cube.data_vars if v != "spatial_ref")
            if (
                set(("time", "y", "x")) - set(cube.variables)
                or "spatial_ref" not in cube.variables
            ):
                raise ValueError(
                    f"{out} exists and is not a cube of HrrrZarrDownloader. "
                    "Fix: pass another name, or remove it yourself."
                )
            if have != wanted:
                raise ValueError(
                    f"{out} holds the variables {', '.join(have)}, and this call asks for {', '.join(wanted)}. "
                    "Fix: pass the same variables, or another name."
                )
            y, x = cube["y"].values, cube["x"].values
            if not (
                y.shape == grid[0].shape
                and x.shape == grid[1].shape
                and np.allclose(y, grid[0])
                and np.allclose(x, grid[1])
            ):
                raise ValueError(
                    f"{out} holds another box ({y.size} x {x.size} cells) than this call's ({grid[0].size} x "
                    f"{grid[1].size}). Fix: pass the same bbox, or another name."
                )
            held = {np.datetime64(t, "h") for t in cube["time"].values}
            dtypes = {v: cube[v].dtype for v in have}
        return held, dtypes

    def _write(self, spark, out, todo, window, grid, *, created, dtypes):
        from databricks.labs.gbx.zarr._write import gbx_zarr_write

        total = len(todo)
        done = 0
        for i in range(0, total, _BATCH_HOURS):
            batch = todo[i : i + _BATCH_HOURS]
            ds = self._batch(batch, window, grid, dtypes)
            gbx_zarr_write(
                ds,
                out,
                transactional=False,
                mode="append" if created else "create",
                **({"append_dim": "time"} if created else {"chunks": "balanced"}),
                spark=spark,
            )
            if not created:
                self._add_grid_mapping(out, grid)
            created = True
            dtypes = dtypes or {
                v: ds[v].dtype for v in ds.data_vars if v != "spatial_ref"
            }
            before, done = done, done + len(batch)
            if done // _PROGRESS_HOURS > before // _PROGRESS_HOURS or done == total:
                print(f"... HRRR {done}/{total} hours written to {out}", flush=True)

    def _add_grid_mapping(self, out: str, grid) -> None:
        """Put the CF ``spatial_ref`` grid mapping in the new cube, and the CRS in each array's GeoZarr attributes.

        ``gbx_zarr_write`` cannot take a scalar variable from a dataset, so the mapping is added to the store it made
        (metadata only), and the store's consolidated metadata is refreshed. Later appends keep both.
        """
        import warnings

        import zarr

        from databricks.labs.gbx.zarr._geozarr import array_attributes, merge_attributes

        geo = array_attributes(grid[0], grid[1], ("y", "x"), HRRR_CRS)
        root = zarr.open_group(out, mode="r+")
        ref = root.create_array(
            "spatial_ref",
            shape=(),
            dtype="int32",
            fill_value=0,
            attributes=_grid_mapping(),
        )
        ref[...] = 0
        for _, var in self.variables:
            root[var].attrs.update(merge_attributes(dict(root[var].attrs), geo))
        with warnings.catch_warnings():
            warnings.simplefilter(
                "ignore"
            )  # zarr says consolidated metadata is outside the v3 spec
            zarr.consolidate_metadata(out)

    def _batch(self, batch, window, grid, dtypes):
        """One ``xarray.Dataset`` of ``time, y, x`` for the hours in ``batch``."""
        import xarray as xr

        arrays, attrs, dtypes = {var: [] for _, var in self.variables}, {}, dict(dtypes)
        for t in batch:
            values, coords = self._read_hour(t, window)
            if not (
                coords[0].shape == grid[0].shape
                and coords[1].shape == grid[1].shape
                and np.allclose(coords[0], grid[0])
                and np.allclose(coords[1], grid[1])
            ):
                raise ValueError(
                    f"the grid of {t:%Y-%m-%dT%H} differs from the first hour's. "
                    "Fix: cut a range over which the archive's grid does not change."
                )
            for var, (v, a) in values.items():
                dtypes.setdefault(var, v.dtype)  # the first hour's type is the cube's
                arrays[var].append(v.astype(dtypes[var], copy=False))
                attrs.setdefault(var, a)
        data = {
            var: (
                ("time", "y", "x"),
                np.stack(stack),
                {**_keep(attrs[var]), "grid_mapping": "spatial_ref"},
            )
            for var, stack in arrays.items()
        }
        coords = {
            "time": ("time", np.array([np.datetime64(t, "ns") for t in batch])),
            "y": (
                "y",
                grid[0],
                {"standard_name": "projection_y_coordinate", "units": "m", "axis": "Y"},
            ),
            "x": (
                "x",
                grid[1],
                {"standard_name": "projection_x_coordinate", "units": "m", "axis": "X"},
            ),
        }
        ds = xr.Dataset(data, coords=coords)
        # Hours, whole: a one-hour first batch would otherwise be stored in days, and no later hour would fit
        ds["time"].encoding = {
            "units": f"hours since {batch[0]:%Y-%m-%d %H:%M:%S}",
            "calendar": "proleptic_gregorian",
            "dtype": "int64",
        }
        return ds


# -- helpers -----------------------------------------------------------------------------------------------------


def _keep(attrs: dict) -> dict:
    """The source attributes a cube keeps: the unit and the name."""
    return {k: attrs[k] for k in ("units", "long_name") if k in attrs}


def _grid_mapping() -> dict:
    from databricks.labs.gbx.core.crs import crs_to_wkt2

    wkt = crs_to_wkt2(HRRR_CRS)
    return {
        "grid_mapping_name": "lambert_conformal_conic",
        "standard_parallel": [38.5, 38.5],
        "longitude_of_central_meridian": -97.5,
        "latitude_of_projection_origin": 38.5,
        "false_easting": 0.0,
        "false_northing": 0.0,
        "earth_radius": 6371229.0,
        "crs_wkt": wkt,
        "spatial_ref": wkt,
    }


def _whole_hour(t, label: str) -> dt.datetime:
    """``t`` as a naive UTC ``datetime`` on the hour."""
    if isinstance(t, str):
        try:
            t = dt.datetime.fromisoformat(t)
        except ValueError as exc:
            raise ValueError(
                f"{label} {t!r} is not a time. Fix: pass a datetime or ISO text such as 2021-02-13T00."
            ) from exc
    if not isinstance(t, dt.datetime):
        raise ValueError(
            f"{label} must be a datetime, got {type(t).__name__}. Fix: pass a datetime in UTC."
        )
    if t.tzinfo is not None:
        t = t.astimezone(dt.timezone.utc).replace(tzinfo=None)
    if (t.minute, t.second, t.microsecond) != (0, 0, 0):
        raise ValueError(
            f"{label} {t.isoformat()} is not a whole hour. Fix: pass a time on the hour, such as 06:00."
        )
    return t


def _hours(start: dt.datetime, end: dt.datetime) -> list:
    n = int((end - start) / dt.timedelta(hours=1)) + 1
    return [start + dt.timedelta(hours=i) for i in range(n)]


def _check_bbox(bbox) -> None:
    box = tuple(bbox)
    if len(box) != 4:
        raise ValueError(
            f"bbox must hold four numbers, got {bbox!r}. Fix: pass (west, south, east, north) in degrees."
        )
    west, south, east, north = box
    if not west < east or not south < north:
        raise ValueError(
            f"the box {box} has west at or past east, or south at or past north. "
            "Fix: pass (west, south, east, north) with west < east and south < north."
        )
    if not (-180.0 <= west and east <= 180.0 and -90.0 <= south and north <= 90.0):
        raise ValueError(
            f"the box {box} is outside the globe. Fix: pass longitude in -180..180 and latitude in -90..90."
        )


def _window_of(first, bbox):
    """A function ``(y, x) -> (slice, slice)`` of the cells in ``bbox`` (or all of them when ``bbox`` is None).

    The box is a curved shape on the Lambert grid, so its edges are walked (21 points a side) and the cut is the
    rectangle of projected coordinates around them: the cube holds every cell that may touch the box.
    """
    if bbox is None:
        return lambda y, x: (slice(0, len(y)), slice(0, len(x)))
    from databricks.labs.gbx.core.crs import get_transformer

    west, south, east, north = bbox
    t = np.linspace(0.0, 1.0, 21)
    lon = np.concatenate(
        [
            west + (east - west) * t,
            np.full(21, east),
            east - (east - west) * t,
            np.full(21, west),
        ]
    )
    lat = np.concatenate(
        [
            np.full(21, south),
            south + (north - south) * t,
            np.full(21, north),
            north - (north - south) * t,
        ]
    )
    px, py = get_transformer(4326, HRRR_CRS).transform(lon, lat)
    px, py = np.asarray(px), np.asarray(py)
    if not (np.isfinite(px).all() and np.isfinite(py).all()):
        raise ValueError(
            f"the box {tuple(bbox)} has no place on the HRRR grid. Fix: pass a box over North America."
        )
    xmin, xmax, ymin, ymax = px.min(), px.max(), py.min(), py.max()

    def cut(y, x):
        yi = np.flatnonzero((y >= ymin) & (y <= ymax))
        xi = np.flatnonzero((x >= xmin) & (x <= xmax))
        if not len(yi) or not len(xi):
            raise ValueError(
                f"the box {tuple(bbox)} holds no cell of the HRRR grid (CONUS and the surrounding seas, 3 km). "
                "Fix: pass a box inside the grid, about 21 to 53 N and 134 to 60 W."
            )
        return slice(int(yi[0]), int(yi[-1]) + 1), slice(int(xi[0]), int(xi[-1]) + 1)

    return cut


def _open_s3(path: str):
    """One array of the archive, lazy, with its projection coordinates: ``path`` is ``s3://bucket/<hour>/<lev>/<var>``."""
    import xarray as xr
    import zarr
    from obstore.store import S3Store

    bucket, _, prefix = path[len("s3://") :].partition("/")
    level, var = prefix.rstrip("/").split("/")[-2:]

    def store(sub):
        return zarr.storage.ObjectStore(
            S3Store(bucket, prefix=sub, region=REGION, skip_signature=True),
            read_only=True,
        )

    try:
        group = zarr.open_group(
            store(prefix), mode="r", zarr_format=2
        )  # the coordinates sit here
        y, x = group[_SRC_Y][:], group[_SRC_X][:]
    except zarr.errors.GroupNotFoundError as exc:
        raise FileNotFoundError(path) from exc
    ds = xr.open_zarr(
        store(f"{prefix}/{level}"), consolidated=False, zarr_format=2, chunks=None
    )
    return ds.assign_coords({_SRC_Y: y, _SRC_X: x})

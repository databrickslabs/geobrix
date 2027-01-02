"""HrrrZarrDownloader: hourly NOAA HRRR analysis or forecast hours as one plain Zarr v3 cube on a Unity Catalog Volume.

The public ``hrrrzarr`` archive (University of Utah, on the AWS open-data registry) keeps one Zarr v2 store per model
run and hour, ``sfc/YYYYMMDD/YYYYMMDD_HHz_anl.zarr``. Each variable sits three groups deep
(``<level>/<variable>/<level>/<variable>``), and its projection coordinates sit two groups above it, so the archive
reads as no single cube. This helper reads each hour anonymously with obstore, cuts the box, and writes the hours as
one cube of ``time, y, x`` with ``gbx_zarr_write(transactional=False)``: the first batch of hours creates it and the
later batches append. The HRRR Lambert conformal CRS goes in a CF ``grid_mapping`` variable named ``spatial_ref``,
so the cube reads back with its CRS. Data: NOAA HRRR, open to the public (NOAA Open Data Dissemination terms).

The cube is north-up: ``y`` falls from north to south (the archive lists it south to north), and the GeoZarr
transform matches, so viewers and QGIS draw it the right way round. The cube holds the box you ask for, cut from the
source grid (3 km cells). A rerun reads no hour the cube holds and adds the new ones after its last hour. The archive
holds float16 until 2024-06-01 and float32 after: a range across the change is stored as float32, widened without
loss, and a float16 cube refuses float32 hours.

Hours are read by a bounded thread pool, and a batch of hours is sized from the task memory budget, so a week is a few
writes.

The analysis (f00) carries no precipitation type or accumulation: CSNOW, CRAIN, CPOFP and PRATE are 0 there, and the
accumulations are empty. ``lead`` reads a forecast hour instead, from the run store ``..._HHz_fcst.zarr``: each valid
hour comes from the run ``lead`` hours before it, at the step whose ``forecast_period`` is ``lead``. A run store
chunks its steps as one chunk (18 steps, 48 for the 00, 06, 12 and 18Z runs), so a forecast hour reads every step of
each chunk the box touches. Over a county-sized box that is more bytes than the analysis in about the same time (a read
waits on the network); over the whole grid an hour takes about 1.7 times as long from an 18-step run and 3.25 times
from a 48-step run. Memory: each read decodes up to zarr's ``async.concurrency`` (10) chunks at once, and up to
``_READ_THREADS`` (8) reads run at once, so a whole-grid forecast read holds up to 80 decoded run chunks, about 350 MB
at 48 steps (4.3 MB a chunk), on top of the batch. It does not grow with the hours or the variables (each hour frees
its chunks once its step is copied out, and one hour's variables are read one after another), only with the box.

Since 0.6.2. Needs ``xarray``, ``zarr`` and ``obstore`` (the env6 wheel's ``zarr`` extra) and a Spark session
(``gbx_zarr_write`` writes through one). ``obstore`` is imported only when the archive is opened, so the ``_open``
test seam needs no network.
"""

from __future__ import annotations

import datetime as dt
import numbers
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Optional, Sequence, Tuple

import numpy as np

from databricks.labs.gbx.ds._listing import to_local_path

#: The public bucket of the archive (since 0.6.2).
BUCKET = "hrrrzarr"
#: The bucket's AWS region (since 0.6.2).
REGION = "us-west-1"

#: The HRRR grid CRS (since 0.6.2): Lambert conformal conic, both parallels at 38.5 N, centre 97.5 W, on a sphere of
#: 6371229 m (NCEP's grid 127 description). Its first cell, 21.138123 N and 122.719528 W, falls on x = -2697520.14 m,
#: y = -1587306.15 m, the archive's first projection coordinates.
HRRR_CRS = (
    "+proj=lcc +lat_0=38.5 +lon_0=-97.5 +lat_1=38.5 +lat_2=38.5 +x_0=0 +y_0=0 "
    "+R=6371229 +units=m +no_defs +type=crs"
)

#: (level, variable) of each array to take (since 0.6.2): 2 m temperature and the 10 m wind components.
DEFAULT_VARIABLES: Tuple[Tuple[str, str], ...] = (
    ("2m_above_ground", "TMP"),
    ("10m_above_ground", "UGRD"),
    ("10m_above_ground", "VGRD"),
)

#: The last lead every hourly run holds. The 00, 06, 12 and 18Z runs go on to f48; the others stop here.
_MAX_LEAD = 18

#: Hours in one write. ``None`` sizes a batch from the task memory budget; a number caps it (tests set 1).
_BATCH_HOURS: Optional[int] = None
#: A batch holds its hours twice (the per-hour arrays and the stack) and the writer copies it again: budget / this.
_BATCH_COPIES = 3
#: Threads reading hours and variables at once. The reads wait on the network, so a few more than the cores help.
_READ_THREADS = 8
#: One progress line per this many hours read.
_PROGRESS_HOURS = 24
#: How many hours back from the end of a range the type probe looks for one the archive holds.
_PROBE_BACK = 48

_SRC_Y, _SRC_X = "projection_y_coordinate", "projection_x_coordinate"
_HOURS_FIX = "Fix: pick hours the archive holds and rerun; the hours already written stay, and a rerun starts after them."


class _NoStore(FileNotFoundError):
    """The hour's whole store is missing from the archive (not only the array asked for)."""


_INSTALL_FIX = "Fix: install the env6 wheel with its [zarr] extra (DBR 19 or Serverless environment 6; see Installation)."


class HrrrZarrDownloader:
    """Stage a time range and box of the HRRR analysis, or of one forecast hour, as one plain Zarr v3 cube on a Volume.

    Since 0.6.2.

    ``variables`` is a tuple of ``(level, variable)`` pairs, as the archive names them (``("2m_above_ground", "TMP")``).
    The cube's variable is named by the second part, so two pairs may not share it.

    ``lead`` is ``None`` (the analysis, the default) or a forecast hour from 1 to 18: every variable is then
    read from the forecast store of the run ``lead`` hours before each valid hour. One downloader reads one of the
    two, so an analysis variable and a forecast variable go in two cubes. The forecast stores name their one-hour
    totals ``APCP_1hr_acc_fcst``, ``WEASD_1hr_acc_fcst`` and so on. The run totals (``APCP_acc_fcst``) start at f02,
    so they need a lead of 2 or more. A few arrays are one field with no steps (``ASNOW_1hr_acc_fcst``,
    ``FRZR_1hr_acc_fcst``, the day totals); a lead refuses them and names a sibling with steps.

    ``_open`` is the offline test seam: ``_open(path, t)`` returns an ``xarray.Dataset`` holding the variable that
    ``path`` ends with, on the ``projection_y_coordinate`` and ``projection_x_coordinate`` dimensions (and, for a
    forecast store, a step dimension labelled by a ``forecast_period`` coordinate in hours). ``t`` is the valid hour.
    It may be called from several threads.
    """

    def __init__(
        self,
        bucket: str = BUCKET,
        *,
        variables: Sequence[Tuple[str, str]] = DEFAULT_VARIABLES,
        lead: Optional[int] = None,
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
        self.lead = _check_lead(lead)

    @staticmethod
    def hour_path(
        t: dt.datetime, bucket: str = BUCKET, *, lead: Optional[int] = None
    ) -> str:
        """The store of the valid hour ``t`` (UTC; since 0.6.2). A ``t`` with a zone is converted to UTC.

        With no ``lead``, the analysis store, for example ``s3://hrrrzarr/sfc/20210213/20210213_06z_anl.zarr``. With a
        ``lead``, the forecast store of the run ``lead`` hours before ``t``: ``t`` = 2026-01-31 00Z and ``lead=1`` give
        ``s3://hrrrzarr/sfc/20260130/20260130_23z_fcst.zarr``.
        """
        lead = _check_lead(lead)
        t = _utc(t)
        if lead is None:
            return f"s3://{bucket}/sfc/{t:%Y%m%d}/{t:%Y%m%d}_{t:%H}z_anl.zarr"
        run = t - dt.timedelta(hours=lead)
        return f"s3://{bucket}/sfc/{run:%Y%m%d}/{run:%Y%m%d}_{run:%H}z_fcst.zarr"

    # -- reading the archive -------------------------------------------------------------------------------------

    def _dataset(self, level: str, var: str, t: dt.datetime):
        """The array of ``var`` at the valid hour ``t``, lazy, with its projection coordinates.

        With a lead, the forecast store's step whose label is the lead (by label, not position): the label array that
        runs along the array's step dimension, ``forecast_period`` on ``time`` or ``forecast_period_N`` on ``time_N``
        (the run totals, whose steps start at f02).
        """
        path = f"{self.hour_path(t, self.bucket, lead=self.lead)}/{level}/{var}"
        where = f"{var} at {t:%Y-%m-%dT%H} (UTC)"
        if self.lead is not None:
            run = t - dt.timedelta(hours=self.lead)
            where += f", f{self.lead:02d} of the {run:%Y-%m-%dT%H} run,"
        try:
            ds = self._open_path(path, t, self.lead)
        except (FileNotFoundError, KeyError) as exc:
            why = (
                "no store for that hour"
                if isinstance(exc, _NoStore)
                else type(exc).__name__
            )
            raise ValueError(
                f"{where} is not in the archive: {path} ({why}). "
                + self._missing_fix(level, var, t, exc)
            ) from exc
        if self.lead is None:
            return ds
        try:
            return _step(ds, var, self.lead, t)
        except _NoSteps as exc:
            raise ValueError(
                f"{where} cannot be read with a lead: {path} has no forecast steps ({exc}), so a lead cannot "
                f"pick one. {self._stepped_fix(level, var, t)}"
            ) from exc
        except _MissingStep as exc:
            lo, hi = int(exc.labels.min()), int(exc.labels.max())
            if lo <= self.lead <= hi:  # a hole in the steps: that hour's run lacks it
                raise ValueError(
                    f"{where} is not in the archive: {path} holds no step f{self.lead:02d}. {_HOURS_FIX}"
                ) from exc
            raise ValueError(
                f"{where} cannot be read at lead {self.lead}: the steps of {var} run from f{lo:02d} to f{hi:02d}"
                + (
                    " (a run total has no f01 step)"
                    if lo > 1 and _is_run_total(var)
                    else ""
                )
                + f". Fix: pass a lead from {lo} to {min(hi, _MAX_LEAD)}, or pick a variable with an f{self.lead:02d} "
                "step, such as APCP_1hr_acc_fcst."
            ) from exc

    def _stepped_fix(self, level: str, var: str, t: dt.datetime) -> str:
        """The ``Fix:`` for an array with no steps: a sibling of the same quantity that has steps, if the store has one.

        Only on this failure path, up to two siblings are opened: ``<base>_1hr_acc_fcst`` and ``<base>_acc_fcst``. A
        sibling is named as the fix only when it holds the lead asked for; one whose steps start later (a run total
        starts at f02) is named with the lead it needs.
        """
        import re

        m = re.match(r"^([A-Z]+)(?:0_\d_day|_1hr)?_acc_fcst$", var)
        later = None  # a sibling with steps, none of them the lead asked for
        for cand in (
            [f"{m.group(1)}_1hr_acc_fcst", f"{m.group(1)}_acc_fcst"] if m else []
        ):
            if cand == var:
                continue
            try:
                ds = self._open_path(
                    f"{self.hour_path(t, self.bucket, lead=self.lead)}/{level}/{cand}",
                    t,
                    self.lead,
                )
                labels = _step_labels(ds, cand)
            except Exception:  # noqa: BLE001 - any failure means "no such sibling"
                continue
            if labels is None:
                continue
            lo, hi = int(labels.min()), min(int(labels.max()), _MAX_LEAD)
            total = " (the total since the run began)" if "_1hr" not in cand else ""
            if self.lead in labels:
                return f"Fix: read {level}/{cand}{total} instead, which has steps f{lo:02d} to f{hi:02d}."
            later = later or (
                f"Fix: pass lead={lo} or more and read {level}/{cand}{total}, whose steps run f{lo:02d} to "
                f"f{hi:02d}; or pick a variable with an f{self.lead:02d} step, such as APCP_1hr_acc_fcst."
            )
        return (
            later
            or "Fix: pick a variable with hourly steps, such as APCP_1hr_acc_fcst."
        )

    def _open_path(self, path: str, t: dt.datetime, lead: Optional[int]):
        """Open one array: the ``_open`` seam, or the archive (reading the step labels of a forecast store only)."""
        if self._open is not None:
            return self._open(path, t)
        return _open_s3(path, steps=lead is not None)

    def _missing_fix(self, level: str, var: str, t: dt.datetime, exc) -> str:
        """The ``Fix:`` for an array that did not open: the hour, the store family, or the (level, variable) pair.

        Only on this failure path, the other family's store of the hour is opened once: a name found there was asked
        of the wrong family (``APCP_1hr_acc_fcst`` with no lead, say).
        """
        if isinstance(exc, _NoStore):
            return _HOURS_FIX
        other = 1 if self.lead is None else None
        try:
            self._open_path(
                f"{self.hour_path(t, self.bucket, lead=other)}/{level}/{var}", t, other
            )
            found = True
        except Exception:  # noqa: BLE001 - any failure means "not there either"
            found = False
        if found and self.lead is None:
            return (
                f"Fix: {level}/{var} is in the forecast stores, not the analysis: pass lead= "
                f"(1 to {_MAX_LEAD}), or pick an analysis variable."
            )
        if found:
            return (
                f"Fix: {level}/{var} is in the analysis stores, not the forecast stores: pass lead=None, or use "
                "its forecast name (the forecast stores name their 1-hour fields *_1hr_*)."
            )
        if self.lead is None and "_1hr_" in var:
            return f"Fix: the 1-hour fields (*_1hr_*) are in the forecast stores only: pass lead= (1 to {_MAX_LEAD})."
        return (
            "Fix: check the level and the variable name in that store; if they are right, pick hours the "
            "archive holds and rerun (the hours already written stay, and a rerun starts after them)."
        )

    def _read_var(self, level: str, var: str, t: dt.datetime, window):
        """``(values, attrs, y, x)`` of one variable in one hour, cut to the window, in the source's cell order."""
        ds = self._dataset(level, var, t)
        da = ds[var]
        y, x = np.asarray(ds[_SRC_Y].values), np.asarray(ds[_SRC_X].values)
        ys, xs = window(y, x)
        values = np.asarray(da.isel({_SRC_Y: ys, _SRC_X: xs}).values)
        return values, dict(da.attrs), y[ys], x[xs]

    def _probe_dtypes(self, t: dt.datetime) -> dict:
        """The type of each variable in the hour ``t`` (read from the array's metadata, so no data is fetched)."""
        return {
            var: np.dtype(self._dataset(level, var, t)[var].dtype)
            for level, var in self.variables
        }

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
        both ends. They are valid times, with or without a ``lead``: with ``lead=1``, ``start=end=H`` is the f01 of the
        run at H-1. ``bbox`` is ``(west, south, east, north)`` in degrees; ``None`` takes the whole HRRR grid
        (1059 x 1799 cells). The cube holds every source cell whose 3 km footprint touches the rectangle of grid
        coordinates around the box (the box is curved on the Lambert grid, so the rectangle reaches a little past it).

        The cube is north-up (``y`` falls). With a ``lead``, ``time`` is the valid time, and ``forecast_reference_time``
        (the run) and ``forecast_period`` (the lead, in hours) are CF coordinates along it. A cube of the same name that
        this helper wrote, for the same box, variables and lead, is reused: the hours it holds are not read again and
        the new hours are appended after its last.
        Hours before its first are refused, and so are float32 hours for a float16 cube. Any other folder of that
        name is refused and left alone. One writer per name at a time.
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
        level0, var0 = self.variables[0]
        first = self._dataset(level0, var0, hours[0])
        window = _window_of(bbox)
        y0, x0 = np.asarray(first[_SRC_Y].values), np.asarray(first[_SRC_X].values)
        ys, xs = window(y0, x0)
        src_y, src_x = y0[ys], x0[xs]

        cube = self._existing(out, src_y, src_x)
        todo = [t for t in hours if np.datetime64(t, "h") not in cube.held]
        if cube.held and todo and np.datetime64(todo[0], "h") < max(cube.held):
            raise ValueError(
                f"hour {todo[0]:%Y-%m-%dT%H} is before the cube's last hour, and a cube takes hours only after its "
                "last. Fix: start at or after the cube's first hour with no hole, or pass another name."
            )
        grid = _north_up(src_y, src_x, cube.descending)
        if cube.held and cube.needs_ref:
            self._add_grid_mapping(
                out, grid
            )  # a cube of an earlier version: add what its first write lacked
        if not todo:
            return out
        dtypes = self._cube_dtypes(cube, todo)
        os.makedirs(folder, exist_ok=True)
        self._write(
            spark,
            out,
            todo,
            window,
            (src_y, src_x),
            grid,
            created=bool(cube.held),
            dtypes=dtypes,
        )
        return out

    def _probe_last(self, todo, first: dict) -> dict:
        """The types at the end of the range: the last hour the archive holds, or ``first`` when it holds none.

        A missing hour at the end must not stop the run before a write (the hours before it are still good), so the
        probe walks back from the last hour, at most ``_PROBE_BACK`` hours, and falls back to the first hour's types.
        """
        for t in reversed(todo[1:][-_PROBE_BACK:]):
            try:
                return self._probe_dtypes(t)
            except (
                ValueError
            ):  # the archive lacks the hour: its own refusal comes when that hour is read
                continue
        return first

    def _cube_dtypes(self, cube, todo) -> dict:
        """The type each variable is stored as: the widest of the range's first and last hour, or the cube's own.

        The archive is float16 until 2024-06-01 and float32 after, so the two ends of a range may differ. Widening
        loses nothing. A cube is never narrowed or widened in place, so float32 hours for a float16 cube are refused.
        The last hour is the last the archive holds (see ``_probe_last``), so a gap at the end does not stop the run.
        """
        first = self._probe_dtypes(todo[0])
        last = self._probe_last(todo, first)
        out, widened = {}, []
        for var in first:
            wide = np.promote_types(first[var], last[var])
            held = cube.dtypes.get(var)
            if held is None:
                out[var] = wide
                if wide != first[var] or wide != last[var]:
                    widened.append(var)
            elif np.promote_types(held, wide) != held:
                raise ValueError(
                    f"the cube stores {var} as {held}, and the hours to add are {wide}. "
                    f"Fix: pass another name (a cube cannot change type in place), or ask for hours of {held} only."
                )
            else:
                out[var] = held
        if widened:
            print(
                f"... HRRR {', '.join(widened)}: the archive changes type inside this range, so the cube stores "
                f"{', '.join(str(out[v]) for v in widened)} (widened, no loss).",
                flush=True,
            )
        return out

    def _existing(self, out: str, src_y, src_x):
        """What a cube already at ``out`` holds (an empty answer when there is none).

        A folder that is not a cube of this helper for the same box and variables is refused.
        """
        none = _Cube(set(), {}, True, False)
        if not os.path.exists(out) or (os.path.isdir(out) and not os.listdir(out)):
            return none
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
            if set(("time", "y", "x")) - set(cube.variables):
                raise ValueError(
                    f"{out} exists and is not a cube of HrrrZarrDownloader. "
                    "Fix: pass another name, or remove it yourself."
                )
            held_lead = cube.attrs.get("hrrr_lead_hours")
            if held_lead != self.lead:
                raise ValueError(
                    f"{out} holds {_hours_of(held_lead)}, and this call asks for {_hours_of(self.lead)}. "
                    "Fix: pass the same lead, or another name."
                )
            if have != wanted:
                raise ValueError(
                    f"{out} holds the variables {', '.join(have)}, and this call asks for {', '.join(wanted)}. "
                    "Fix: pass the same variables, or another name."
                )
            y, x = cube["y"].values, cube["x"].values
            descending = bool(
                y.size < 2 or y[0] > y[-1]
            )  # a cube of an earlier version may be south-up
            want_y, want_x = _north_up(src_y, src_x, descending)
            if not (
                y.shape == want_y.shape
                and x.shape == want_x.shape
                and np.allclose(y, want_y)
                and np.allclose(x, want_x)
            ):
                raise ValueError(
                    f"{out} holds another box ({y.size} x {x.size} cells) than this call's ({want_y.size} x "
                    f"{want_x.size}). Fix: pass the same bbox, or another name."
                )
            held = {np.datetime64(t, "h") for t in cube["time"].values}
            dtypes = {v: cube[v].dtype for v in have}
            needs_ref = "spatial_ref" not in cube.variables
        return _Cube(held, dtypes, descending, needs_ref)

    def _read_batch(self, batch, window, src_grid, flip, dtypes, counter):
        """Read the hours of ``batch`` on a thread pool. Returns ``(stacks, attrs, hours_read, error)``: the stacked
        arrays of the leading hours that all read, and the error of the first hour that did not (``None`` if none).
        """
        src_y, src_x = src_grid

        def one(t):
            values = {}
            for level, var in self.variables:
                v, a, y, x = self._read_var(level, var, t, window)
                if not (
                    y.shape == src_y.shape
                    and x.shape == src_x.shape
                    and np.allclose(y, src_y)
                    and np.allclose(x, src_x)
                ):
                    raise ValueError(
                        f"the grid of {t:%Y-%m-%dT%H} differs from the first hour's. "
                        "Fix: cut a range over which the archive's grid does not change."
                    )
                if flip:
                    v = v[::-1]
                want = dtypes[var]
                if np.promote_types(v.dtype, want) != want:
                    raise ValueError(
                        f"{var} at {t:%Y-%m-%dT%H} is {v.dtype}, wider than the cube's {want}. "
                        "Fix: pass another name (a cube cannot change type in place)."
                    )
                values[var] = (v.astype(want, copy=False), a)
            with counter["lock"]:
                counter["done"] += 1
                if counter["done"] % _PROGRESS_HOURS == 0:
                    print(
                        f"... HRRR read {counter['done']}/{counter['total']} hours",
                        flush=True,
                    )
            return values

        results = []
        with ThreadPoolExecutor(
            max_workers=max(1, min(_READ_THREADS, len(batch)))
        ) as pool:
            futures = [pool.submit(one, t) for t in batch]
            error = None
            for f in futures:
                try:
                    results.append(f.result())
                except (
                    Exception
                ) as exc:  # noqa: BLE001 - re-raised by the caller after the hours before it are written
                    error = exc
                    break
            for f in futures:
                f.cancel()
        attrs, stacks = {}, {}
        for _, var in self.variables:
            stacks[var] = np.stack([r[var][0] for r in results]) if results else None
            attrs[var] = results[0][var][1] if results else {}
        return stacks, attrs, len(results), error

    def _batch_size(self, cells: int, dtypes: dict) -> int:
        """Hours one write holds: the task memory budget over what an hour costs, or ``_BATCH_HOURS`` if set."""
        if _BATCH_HOURS:
            return max(1, int(_BATCH_HOURS))
        per_hour = cells * sum(np.dtype(d).itemsize for d in dtypes.values())
        return max(1, _budget_bytes() // max(1, per_hour * _BATCH_COPIES))

    def _write(self, spark, out, todo, window, src_grid, grid, *, created, dtypes):
        from databricks.labs.gbx.zarr._write import gbx_zarr_write

        flip = bool(
            src_grid[0].size > 1
            and (src_grid[0][0] > src_grid[0][-1]) != (grid[0][0] > grid[0][-1])
        )
        size = self._batch_size(grid[0].size * grid[1].size, dtypes)
        counter = {"lock": threading.Lock(), "done": 0, "total": len(todo)}
        for i in range(0, len(todo), size):
            batch = todo[i : i + size]
            stacks, attrs, n, error = self._read_batch(
                batch, window, src_grid, flip, dtypes, counter
            )
            if n:
                ds = self._dataset_of(
                    batch[:n], stacks, attrs, grid, with_ref=not created
                )
                gbx_zarr_write(
                    ds,
                    out,
                    transactional=False,
                    mode="append" if created else "create",
                    **({"append_dim": "time"} if created else {"chunks": "balanced"}),
                    spark=spark,
                )
                created = True
            if error is not None:
                raise error  # the hours before it are in the cube, and a rerun starts after them
        print(f"... HRRR {len(todo)} hours written to {out}", flush=True)

    def _dataset_of(self, batch, stacks, attrs, grid, *, with_ref):
        """One ``xarray.Dataset`` of ``time, y, x`` for the hours in ``batch``."""
        import xarray as xr

        forecast = self.lead is not None
        extra = (
            {"coordinates": "forecast_reference_time forecast_period"}
            if forecast
            else {}
        )
        data = {
            var: (
                ("time", "y", "x"),
                stacks[var],
                {**_keep(attrs[var]), "grid_mapping": "spatial_ref", **extra},
            )
            for _, var in self.variables
        }
        valid = {"standard_name": "time", "long_name": "valid time"} if forecast else {}
        coords = {
            "time": ("time", np.array([np.datetime64(t, "ns") for t in batch]), valid),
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
        if with_ref:
            coords["spatial_ref"] = ((), np.int32(0), _grid_mapping())
        if forecast:
            lead = dt.timedelta(hours=self.lead)
            coords["forecast_reference_time"] = (
                "time",
                np.array([np.datetime64(t - lead, "ns") for t in batch]),
                {"standard_name": "forecast_reference_time", "long_name": "model run"},
            )
            # whole hours, as the archive stores them (the writer takes numbers, not time differences)
            coords["forecast_period"] = (
                "time",
                np.full(len(batch), self.lead, dtype="int64"),
                {"standard_name": "forecast_period", "units": "hours"},
            )
        ds = xr.Dataset(data, coords=coords)
        if forecast:
            ds.attrs = {"hrrr_lead_hours": int(self.lead), "hrrr_store": "fcst"}
        # Hours, whole: a one-hour first batch would otherwise be stored in days, and no later hour would fit
        hours = {
            "units": f"hours since {batch[0]:%Y-%m-%d %H:%M:%S}",
            "calendar": "proleptic_gregorian",
            "dtype": "int64",
        }
        ds["time"].encoding = dict(hours)
        if forecast:
            ds["forecast_reference_time"].encoding = dict(hours)
        return ds

    def _add_grid_mapping(self, out: str, grid) -> None:
        """Add the CF ``spatial_ref`` and the CRS in each array's GeoZarr attributes to a cube that lacks them.

        Only a cube made by an earlier version needs this: it was created first and given its mapping after, and a
        stop in between left it without. Metadata only; the store's consolidated metadata is refreshed.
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
            attrs = dict(root[var].attrs)
            attrs["grid_mapping"] = "spatial_ref"
            root[var].attrs.update(merge_attributes(attrs, geo))
        with warnings.catch_warnings():
            warnings.simplefilter(
                "ignore"
            )  # zarr says consolidated metadata is outside the v3 spec
            zarr.consolidate_metadata(out)


class _Cube:
    """What a cube already on disk holds: its hours, each variable's type, its y direction, a missing grid mapping."""

    def __init__(self, held, dtypes, descending, needs_ref):
        self.held, self.dtypes, self.descending, self.needs_ref = (
            held,
            dtypes,
            descending,
            needs_ref,
        )


# -- helpers -----------------------------------------------------------------------------------------------------


def _budget_bytes() -> int:
    """The decoded bytes a task may hold (``zarr._read._budget_bytes``); a batch of hours is a share of it."""
    from databricks.labs.gbx.zarr._read import _budget_bytes as budget

    return budget()


def _north_up(src_y, src_x, descending: bool = True):
    """``(y, x)`` of the cube's grid: ``y`` falling (north first) unless ``descending`` is False (an older cube)."""
    y = np.asarray(src_y)
    if y.size > 1 and (y[0] > y[-1]) != descending:
        y = y[::-1]
    return y, np.asarray(src_x)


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


def _check_lead(lead) -> Optional[int]:
    """``lead`` as an ``int`` from 1 to ``_MAX_LEAD``, or ``None`` (the analysis)."""
    if lead is None:
        return None
    if isinstance(lead, bool) or not isinstance(lead, numbers.Integral):
        raise ValueError(
            f"lead {lead!r} is not a whole number of hours. "
            f"Fix: pass an int from 1 to {_MAX_LEAD}, or None for the analysis."
        )
    lead = int(lead)
    if lead == 0:
        raise ValueError(
            "lead 0 asks for the analysis hour, and the forecast stores start at f01. "
            f"Fix: for f01 to f{_MAX_LEAD} pass a lead from 1 to {_MAX_LEAD}; for the analysis pass lead=None."
        )
    if lead < 0:
        raise ValueError(
            f"lead {lead} is before the run. Fix: pass a lead from 1 to {_MAX_LEAD}."
        )
    if lead > _MAX_LEAD:
        raise ValueError(
            f"lead {lead} is past f{_MAX_LEAD}, the last forecast hour every hourly run holds (only the 00, 06, 12 "
            f"and 18Z runs go on to f48). Fix: pass a lead from 1 to {_MAX_LEAD}."
        )
    return lead


def _hours_of(lead: Optional[int]) -> str:
    """How a message names what a cube holds: ``analysis hours`` or ``f01 hours (lead=1)``."""
    return (
        "analysis hours"
        if lead is None
        else f"f{int(lead):02d} hours (lead={int(lead)})"
    )


def _is_run_total(var: str) -> bool:
    """A total since the run began (``APCP_acc_fcst``), not a 1-hour or a day total."""
    return var.endswith("_acc_fcst") and "_1hr" not in var and "_day" not in var


class _NoSteps(Exception):
    """The array has no forecast steps: one field (no step dimension), or a step dimension with no labels."""


class _MissingStep(KeyError):
    """The array's steps are labelled, and none is the lead asked for; ``labels`` holds the leads it has."""

    def __init__(self, labels):
        super().__init__(f"no step {labels!r}")
        self.labels = labels


def _step_dims(ds, var: str):
    """``(step dimension, its label name)`` of a forecast array: ``time`` and ``forecast_period``, or ``time_N`` and
    ``forecast_period_N``; ``None`` when the array has no step dimension."""
    dims = ds[var].dims
    if len(dims) < 3:
        return None
    d = str(dims[0])
    return d, "forecast_period" + (d[len("time") :] if d.startswith("time") else "")


def _step_labels(ds, var: str):
    """The leads (hours) of the array's steps, or ``None`` when it has no labelled steps."""
    dims = _step_dims(ds, var)
    if dims is None or dims[1] not in ds.coords or ds[dims[1]].dims != (dims[0],):
        return None
    return np.asarray(ds[dims[1]].values).astype("int64")


def _step(ds, var: str, lead: int, t: dt.datetime):
    """The step of a forecast array whose label is ``lead``, checked against its valid time when the store has one.

    ``_NoSteps`` when the array has no labelled steps, ``_MissingStep`` when none is ``lead``.

    RUST-REVISIT: NO CANDIDATE (no rows touched: one label compare a variable-hour; the read is network and C decode).
    """
    dims = _step_dims(ds, var)
    if dims is None:
        raise _NoSteps("one field, with no step dimension")
    labels = _step_labels(ds, var)
    if labels is None:
        raise _NoSteps(f"no {dims[1]} labels on {dims[0]}")
    hit = np.flatnonzero(labels == lead)
    if not hit.size:
        raise _MissingStep(labels)
    i = int(hit[0])
    d = dims[0]
    if d in ds.coords and np.asarray(ds[d].values).dtype.kind == "M":
        valid = np.asarray(ds[d].values)[i].astype("datetime64[h]")
        if valid != np.datetime64(t, "h"):
            raise ValueError(
                f"step f{lead:02d} of {var} is labelled valid at {valid}, not at {t:%Y-%m-%dT%H}, so the archive's "
                "labels disagree. Fix: pick another variable or another hour."
            )
    return ds.isel({d: i})


def _utc(t: dt.datetime) -> dt.datetime:
    """``t`` as a naive UTC ``datetime`` (one with a zone is converted; a naive one is taken as UTC)."""
    if t.tzinfo is not None:
        t = t.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return t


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
    t = _utc(t)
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


def _box_rectangle(bbox) -> Tuple[float, float, float, float]:
    """``(xmin, xmax, ymin, ymax)`` in grid metres around the lon/lat box.

    The box is a curved shape on the Lambert grid, so its edges are walked (21 points a side) and the rectangle
    is that of the projected points.
    """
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
    return float(px.min()), float(px.max()), float(py.min()), float(py.max())


def _window_of(bbox):
    """A function ``(y, x) -> (slice, slice)`` of the cells that touch ``bbox`` (all of them when it is None).

    A cell touches when its footprint does: its centre is within half a cell of the rectangle around the box.
    """
    if bbox is None:
        return lambda y, x: (slice(0, len(y)), slice(0, len(x)))
    xmin, xmax, ymin, ymax = _box_rectangle(bbox)

    def cut(y, x):
        hy = abs(float(np.median(np.diff(y)))) / 2 if len(y) > 1 else 0.0
        hx = abs(float(np.median(np.diff(x)))) / 2 if len(x) > 1 else 0.0
        yi = np.flatnonzero((y >= ymin - hy) & (y <= ymax + hy))
        xi = np.flatnonzero((x >= xmin - hx) & (x <= xmax + hx))
        if not len(yi) or not len(xi):
            raise ValueError(
                f"the box {tuple(bbox)} holds no cell of the HRRR grid (CONUS and the surrounding seas, 3 km). "
                "Fix: pass a box inside the grid, about 21 to 53 N and 134 to 60 W."
            )
        return slice(int(yi[0]), int(yi[-1]) + 1), slice(int(xi[0]), int(xi[-1]) + 1)

    return cut


def _open_s3(path: str, *, steps: bool = False):
    """One array of the archive, lazy, with its projection coordinates: ``path`` is ``s3://bucket/<hour>/<lev>/<var>``.

    With ``steps`` (a forecast store), the steps get their ``forecast_period`` labels (hours), which sit beside the
    projection coordinates; an analysis read (the default) makes no such read. A missing array raises
    ``FileNotFoundError``, and ``_NoStore`` when the hour's whole store is missing.
    """
    try:
        from obstore.store import S3Store
    except ImportError as exc:
        raise ImportError(
            f"HrrrZarrDownloader reads the archive with obstore, which is not installed. {_INSTALL_FIX}"
        ) from exc
    import xarray as xr
    import zarr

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
        root = (
            prefix[: prefix.index(".zarr") + len(".zarr")]
            if ".zarr" in prefix
            else prefix
        )
        try:  # only on this failure path: is the hour's whole store missing, or only this array?
            zarr.open_group(store(root), mode="r", zarr_format=2)
        except zarr.errors.GroupNotFoundError:
            raise _NoStore(path) from exc
        raise FileNotFoundError(path) from exc
    ds = xr.open_zarr(
        store(f"{prefix}/{level}"), consolidated=False, zarr_format=2, chunks=None
    )
    ds = ds.assign_coords({_SRC_Y: y, _SRC_X: x})
    # a forecast array's steps get the labels that run along its step dimension; the analysis read skips this
    dims = _step_dims(ds, var) if steps and var in ds else None
    if dims is not None:
        d, label = dims
        for name, value in _read_step_labels(group, d, label).items():
            ds = ds.assign_coords({name: (d, value)})
    return ds


def _read_step_labels(group, d: str, label: str) -> dict:
    """The labels of the step dimension ``d``: ``label`` (leads, in hours) and ``d`` (valid times, decoded from
    ``hours since 1970-01-01``), each when the group holds it as a 1-D array. The archive writes
    ``forecast_period_N`` with the units of a time, but its values are leads (2, 3, ...), so they are read as numbers.
    """
    out = {}
    for name in (label, d):
        try:
            arr = group[name]
        except KeyError:
            continue
        if len(arr.shape) != 1:
            continue
        values = np.asarray(arr[...])
        if name == label:
            out[name] = values.astype("int64")
        elif arr.attrs.get("units") == "hours since 1970-01-01":
            out[name] = np.datetime64("1970-01-01T00", "h") + values.astype("int64")
    return out

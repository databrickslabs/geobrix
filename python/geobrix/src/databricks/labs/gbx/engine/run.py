"""One engine call on ``osgeo`` (the light tier).

1. The input bytes are written to ``/vsimem/gbx-spec/<uuid>/in<i>.tif`` and their headers read (size, bands, type,
   CRS); each tile must be within the read cap and the call within the decoded budget. Bytes without the GeoTIFF
   magic (a PNG, netCDF or HFA tile kept in its own driver) are written as ``src<i>.bin`` and read under the light
   bytes rule (``_gdal_policy.open_bytes``): a driver that can name other files (the manifest's
   ``bytes_refused_light`` class: a VRT, a label format) is named from the bytes and refused with a Fix before
   anything is opened, and any other allowed driver reads them. They are judged by the cap and budget from their
   header, and only then translated to ``in<i>.tif`` (GTiff, no other option); the source goes before the run.
2. The text arguments (a color table) are checked and written to ``arg_<k>.txt`` under the call's prefix; the argv is
   bound (``argv.build``) and checked; the algorithm is instantiated (single use), parsed, run and
   finalized; the output is read from ``/vsimem``.
3. Every file under the call's prefix is removed, whatever happened.

``osgeo`` comes only from the shared-GDAL helper (``_osgeo.bindings``), which refuses an ``osgeo`` that is not
rasterio's GDAL. Every GDAL call is judged on its return value with GDAL's exceptions off, after ``ErrorReset``:
- GDAL's run failing is a data error (an error tile with GDAL's message, its ``/vsimem`` names shown as
  ``<input>``/``<output>``);
- GDAL refusing the argv is a data error when the call bound a ``bad: data`` value (that value is the cause),
  else a parameter error;
- a map-algebra expression GDAL cannot evaluate is a parameter error, found by a dry run once per expression.

The engine's own GDAL settings (``ENGINE_SETTINGS``) are thread-local for the call, so the user's process keeps its
own configuration. The virtual-tile driver policy (design section 4) has two GDAL-level parts: a virtual tile's own
file must identify with a driver on the manifest's allowlist (``virtual_source``), and the manifest's refused drivers
are deregistered from this process once, before the engine's first call (``apply_driver_policy``), because GDAL
opens a VRT's sources, an index's tiles and a pipeline's inputs itself, through the same registry.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import math
import os
import shutil
import threading
import uuid
from dataclasses import dataclass
from typing import Iterable, Mapping, Optional, Sequence

from databricks.labs.gbx import _gdal_policy, manifest
from databricks.labs.gbx.engine import argv as argv_mod
from databricks.labs.gbx.engine import command as command_mod
from databricks.labs.gbx.engine.spec import (
    DataError,
    OverCap,
    ParamError,
    output_format,
)

PREFIX = "/vsimem/gbx-spec"
_TIFF_MAGIC = (
    b"II*\x00",
    b"MM\x00*",
    b"II+\x00",
    b"MM\x00+",
)  # TIFF and BigTIFF, both byte orders
# The engine's GDAL settings, set thread-local for each call, so they never change the user's process: one thread per call (a Spark task is one core), no Python
# in a VRT pixel function, and no VRT raw band (it reads a file's bytes as pixels without a driver, which a driver
# policy cannot judge). Process-wide settings stay as the process has them: the raster block cache size (GDALManager's 512 MB on the
# JVM, GDAL's default in Python), GDAL_PAM_ENABLED (on: a tile's NoData may live in its .aux.xml; the engine's own
# sidecars are under the call's prefix and go with it) and GDAL_SKIP, which only acts when drivers register (the
# policy deregisters the refused drivers instead). Pinned by a golden row.
ENGINE_SETTINGS = {
    "GDAL_NUM_THREADS": "1",
    "GDAL_VRT_ENABLE_PYTHON": "NO",
    "GDAL_VRT_ENABLE_RAWRASTERBAND": "NO",
}
_validated: dict = (
    {}
)  # dry-run outcomes of map-algebra expressions, by (expression, inputs)
_validated_lock = threading.Lock()


class MissingSourceError(FileNotFoundError):
    """A virtual tile's file (or a FILE reference's) is still missing after the transient retries: raised, never an
    error tile or a NULL, so Spark retries the task (a UC Volume read can lag a write) and the failure names the path.
    """


@dataclass(frozen=True)
class PathSource:
    """An input GDAL opens by its path, read-only, instead of tile bytes the engine writes to /vsimem: the local file of a
    virtual tile that is nothing but a whole file (``in_read: "path"``). Nothing is materialized, so a raster over the
    read cap is read the way GDAL reads it, block by block. The caller keeps the file until the call returns.
    """

    path: str


@dataclass(frozen=True)
class Result:
    """A call's outcome: the output GeoTIFF, or the reason it failed (an error tile), and the argv it ran."""

    raster: Optional[bytes]
    error: Optional[str]
    command: Optional[str]
    # a features output: one tuple per feature, in layer order: (WKB or None, the declared fields' values...). A list, or for
    # a streamed output (``FeatureStream``) an iterator that reads them from a file on local disk; the caller closes it.
    features: Optional[Iterable] = None
    # a JSON output: GDAL's text, with the engine's /vsimem names shown as <input>
    text: Optional[str] = None
    # the failure is the call over the decoded size this compute holds (``spec.OverCap``), not the data
    over_cap: bool = False
    # the SRID of the first input (its header's EPSG or ESRI code; 0 when none): a native session stamps it on the geometry
    # of a features output, from the dataset this call already opened
    srid: int = 0
    # the first input has a CRS with no integer SRID: a native session refuses a features result for it (``srid`` is 0 as for no CRS)
    crs_without_code: bool = False


@functools.lru_cache(maxsize=1)
def _gdal():
    from databricks.labs.gbx import _osgeo

    return _osgeo.bindings("the GDAL spec engine").gdal


@functools.lru_cache(maxsize=1)
def unavailable_reason() -> Optional[str]:
    """None when this process can run the engine: ``osgeo`` is rasterio's GDAL, at the manifest's pin, and every
    allowlisted algorithm instantiates. Otherwise why not (taken once per process)."""
    try:
        gdal = _gdal()
    except ImportError as exc:
        return str(exc)
    pin = manifest.load().gdal.pin
    release = gdal.VersionInfo("RELEASE_NAME")
    if release != pin:
        return f"the GDAL spec engine needs GDAL {pin}; osgeo here is GDAL {release}"
    for alg in manifest.load().gdal.allow:
        try:
            _instantiate(alg)
        except Exception as exc:  # noqa: BLE001 - an algorithm this build lacks
            return f"GDAL {release} has no '{alg}' ({exc})"
    return None


def gdal_release() -> str:
    return _gdal().VersionInfo("RELEASE_NAME")


def _instantiate(path: str):
    """A new (single-use) algorithm for `path` ('raster slope'), and its parent group, which it outlives."""
    top, sub = path.split(" ", 1)
    group = _gdal().GetGlobalAlgorithmRegistry().InstantiateAlg(top)
    return group.InstantiateSubAlgorithm(sub), group


def usage_json(path: str) -> str:
    alg, _group = _instantiate(path)
    return alg.GetUsageAsJSON()


def decoded_budget() -> int:
    """The decoded bytes one call may hold (its inputs plus its estimated output): the cap the registration carried to
    this worker, else the worker's own budget (``budget.call_decoded_budget``)."""
    from databricks.labs.gbx.pyrx.core.budget import call_decoded_budget

    return call_decoded_budget()


@contextlib.contextmanager
def engine_settings():
    """The engine's GDAL settings (``ENGINE_SETTINGS``) for this thread, for the duration of the block, and ``CPL_TMPDIR``
    set to the canonical local temp: an algorithm that keeps work files on disk (fill-nodata's index and value files) names
    them from ``CPL_TMPDIR``, else ``TMPDIR``, else ``/tmp``, with no check that the directory exists, while Python's
    temp directory is a checked one."""
    from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root

    settings = {**ENGINE_SETTINGS, "CPL_TMPDIR": local_temp_root()}
    with _gdal().config_options(settings, thread_local=True):
        yield


@contextlib.contextmanager
def _gdal_status():
    """GDAL's exceptions off and its error state clear: the caller reads each call's return value and then
    ``GetLastErrorMsg()``."""
    gdal = _gdal()
    with gdal.ExceptionMgr(useExceptions=False):
        gdal.ErrorReset()
        yield gdal


def virtual_drivers() -> tuple:
    """The drivers a virtual tile's own file may open with: every raster driver GeoBrix opens (the manifest's
    classification, ``_gdal_policy.allowed_names``). The refused drivers are gone from the process at activation.
    """
    return _gdal_policy.allowed_names()


def refused_drivers() -> tuple:
    """The drivers the policy refuses (``_gdal_policy.refused_names``)."""
    return _gdal_policy.refused_names()


def apply_driver_policy() -> dict:
    """The process's driver policy: activated at package import, idempotent (``_gdal_policy.activate``)."""
    return _gdal_policy.activate()


# What the policy refused, for a GDAL message raised while a virtual tile was read (the shared mapping).
policy_reason = _gdal_policy.policy_reason


def virtual_source(sql_name: str, path: str) -> None:
    """Raise DataError unless `path` (a virtual tile's own file) identifies with a driver on the virtual-tile
    allowlist, and, for a VRT, opens as a VRT. Only the header is read: a driver off the allowlist is identified,
    never opened. Its sources are not walked here: GDAL opens them when the tile is read, and the refused drivers are
    not registered then (``apply_driver_policy``); a source with a driver off the allowlist is read as GDAL allows.
    The path is data: a remote location is refused first (``_gdal_policy.data_path``), before GDAL reads anything.
    """
    _gdal_policy.data_path(path, f"{sql_name}: the virtual tile's file")
    apply_driver_policy()
    key = _identity_key(path)
    if key is not None:
        # the same file under the same driver policy (on or off, and its driver lists) and the same remote-path switch:
        # a pass with remote paths allowed, or with the policy off, is no pass without them
        key = (
            key,
            _gdal_policy.enabled(),
            virtual_drivers(),
            refused_drivers(),
            _gdal_policy.remote_paths_allowed(),
        )
    if key is not None and key in _PASSED_SOURCES:
        return  # the same file passed already in this process: a mosaic's many tiles are judged once
    _judge_virtual_source(sql_name, path)
    if key is not None:
        with _PASSED_LOCK:
            if len(_PASSED_SOURCES) >= _PASSED_MAX:
                _PASSED_SOURCES.clear()
            _PASSED_SOURCES.add(key)


# The files that passed virtual_source in this process, by path, identity and driver policy: a rewritten file is
# judged again.
_PASSED_SOURCES: set = set()
_PASSED_MAX = 4096
_PASSED_LOCK = threading.Lock()


def _identity_key(path: str):
    """``(path, inode, size, mtime_ns, ctime_ns)`` of a local file, or None when it cannot be stat'ed (a URL, a vsi
    path): such a path is judged at every call."""
    try:
        st = os.stat(path)
    except (OSError, ValueError, TypeError):
        return None
    return path, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _judge_virtual_source(sql_name: str, path: str) -> None:
    """The driver check of :func:`virtual_source`, which raises for a file it refuses. A VRT's tree is walked, and the
    open runs under GDAL's network barrier (``_gdal_policy.network_scope``)."""
    with _gdal_policy.network_scope(path), engine_settings(), _gdal_status() as gdal:
        drv = gdal.IdentifyDriverEx(
            path, gdal.OF_RASTER, allowed_drivers=list(virtual_drivers())
        )
        if drv is None:
            gdal.ErrorReset()
            if gdal.VSIStatL(
                path
            ) is None and not _gdal_policy._names_a_refused_connection(
                path, at_start=True
            ):
                # a file that is not there is no driver's to identify: a missing file, which the caller retries
                # (a UC Volume path can lag a write) and then raises, never a data error
                raise FileNotFoundError(f"{path}: {_gdal_policy._MISSING}")
            other = gdal.IdentifyDriverEx(path, gdal.OF_RASTER)
            what = (
                f"a {other.ShortName} file"
                if other is not None
                else "a file no driver on the virtual-tile allowlist reads"
            )
            raise DataError(
                f"{sql_name}: the virtual tile's file {path} is {what}, which GeoBrix does not open for a virtual tile"
            )
        if drv.ShortName != "VRT":
            return
        ds = gdal.OpenEx(
            path, gdal.OF_RASTER | gdal.OF_READONLY, allowed_drivers=["VRT"]
        )
        if ds is None:
            raise DataError(
                f"{sql_name}: {gdal.GetLastErrorMsg() or path + ' is not a readable VRT'}"
            )
        ds = None


def _open_source(gdal, sql_name: str, name: str, drivers: Sequence[str]):
    """The input `name` opened read-only with the `drivers` the call allows (its header is read from this handle), else
    a DataError carrying GDAL's reason."""
    gdal.ErrorReset()
    ds = gdal.OpenEx(
        name, gdal.OF_RASTER | gdal.OF_READONLY, allowed_drivers=list(drivers)
    )
    if ds is None:
        raise DataError(
            gdal.GetLastErrorMsg()
            or f"{sql_name}: the input is not a raster GeoBrix reads"
        )
    return ds


def _srid_of(ds) -> int:
    """The integer SRID of an open GDAL dataset's CRS: its EPSG or ESRI authority code; 0 when it has no CRS or no code."""
    sr = ds.GetSpatialRef()
    if sr is None:
        return 0
    name, code = sr.GetAuthorityName(None), sr.GetAuthorityCode(None)
    if name in ("EPSG", "ESRI") and code and str(code).isdigit():
        return int(code)
    return 0


def _crs_without_code(ds) -> bool:
    """True when the dataset has a CRS and it has no integer SRID (a custom projection): a native session refuses it."""
    return ds.GetSpatialRef() is not None and _srid_of(ds) == 0


def _props(
    gdal,
    sql_name: str,
    name: str,
    needs_crs: bool,
    drivers: Sequence[str] = ("GTiff",),
    no_band_ok: bool = False,
) -> argv_mod.RasterProps:
    """The header of the input `name`. A dataset with no band (a netCDF or HDF container of subdatasets) is a DataError,
    unless the row only describes it (`no_band_ok`, a JSON row): its props then hold no band.
    """
    ds = _open_source(gdal, sql_name, name, drivers)
    try:
        if ds.RasterCount == 0:
            if not no_band_ok:
                raise DataError(f"{sql_name}: the tile has no band to read")
            return argv_mod.RasterProps(ds.RasterXSize, ds.RasterYSize, 0, "Byte")
        # a tile georeferenced by ground control points has a CRS: its GCP projection
        if (
            needs_crs
            and ds.GetSpatialRef() is None
            and not (ds.GetGCPCount() and ds.GetGCPSpatialRef() is not None)
        ):
            raise DataError(
                f"{sql_name}: the tile has no CRS, so it cannot be reprojected. "
                "Fix: set its CRS first with gbx_rst_setcrs"
            )
        band = ds.GetRasterBand(1)
        gt = ds.GetGeoTransform()
        own, declared = _mask_flags(gdal, ds)
        return argv_mod.RasterProps(
            ds.RasterXSize,
            ds.RasterYSize,
            ds.RasterCount,
            gdal.GetDataTypeName(band.DataType),
            band.GetNoDataValue(),
            px_x=abs(gt[1]),
            px_y=abs(gt[5]),
            mask=own or not declared,  # _carries_mask
            fill_mask=own or _alpha_index(gdal, ds) is not None,
            srid=_srid_of(ds),
            crs_without_code=_crs_without_code(ds),
            alpha_bands=tuple(
                i + 1
                for i in range(ds.RasterCount)
                if ds.GetRasterBand(i + 1).GetColorInterpretation()
                == gdal.GCI_AlphaBand
            ),
        )
    finally:
        ds = None


BYTES_FIX = _gdal_policy.BYTES_FIX


def _open_drivers(section) -> tuple:
    """The drivers an open of tile bytes may use: the allowlist this call runs under less the light bytes rule's
    refused class (``_gdal_policy.open_bytes`` lists the same)."""
    refused = set(section.bytes_refused_light_drivers)
    return tuple(n for n in section.allowed_drivers if n not in refused)


def _bytes_source(
    gdal, sql_name: str, i: int, src: str, data: bytes, drivers: Sequence[str]
) -> None:
    """Raise DataError (with a Fix) unless the tile bytes `data` (written at `src`, without the TIFF magic) are read
    under the light tier's bytes rule (``_gdal_policy.open_bytes``): a driver that can name other files (a VRT, a
    label format: the manifest's ``bytes_refused_light`` class) is named from the bytes and never opened, and any
    other driver of `drivers` (the allowed ones less that class: netCDF, HFA, ...) reads them. Only the header is read.
    The JVM's ``TileBytes`` applies the same rule to the heavy functions that read tile bytes.
    """
    mode = apply_driver_policy()["mode"]
    refused = _gdal_policy._class_of_bytes(data[:4096], mode)
    if refused is not None:
        raise DataError(
            f"{sql_name}: input {i} is a {refused} raster, a format that can name other files, "
            f"{_gdal_policy.REFUSED_PHRASE} from tile bytes. {BYTES_FIX}"
        )
    gdal.ErrorReset()
    if (
        gdal.IdentifyDriverEx(src, gdal.OF_RASTER, allowed_drivers=list(drivers))
        is None
    ):
        raise DataError(
            f"{sql_name}: input {i} is not a raster GeoBrix reads from tile bytes. {BYTES_FIX}"
        )


def _to_gtiff(gdal, sql_name: str, src: str, dst: str, drivers: Sequence[str]) -> None:
    """Translate `src` (raster bytes in another driver) to the GeoTIFF `dst`, then remove `src`: the engine's
    algorithms read GeoTIFF inputs."""
    gdal.ErrorReset()
    ds = gdal.OpenEx(
        src, gdal.OF_RASTER | gdal.OF_READONLY, allowed_drivers=list(drivers)
    )
    if ds is None:
        raise DataError(
            gdal.GetLastErrorMsg()
            or f"{sql_name}: the input is not a raster GeoBrix reads"
        )
    try:
        gdal.ErrorReset()
        out = gdal.Translate(dst, ds, options=["-of", "GTiff"])
        if out is None:
            raise DataError(
                gdal.GetLastErrorMsg()
                or f"{sql_name}: the input could not be converted to GeoTIFF"
            )
        out = None
    finally:
        ds = None
    gdal.Unlink(src)


def _describe_in_place(gdal, tokens, names, sources, drivers) -> list:
    """The argv of a JSON row with each input that was not a GeoTIFF read where it is, in the driver that identifies it
    (its `src<i>.bin`, already judged by the light bytes rule), not the translated GeoTIFF.
    """
    out = list(tokens)
    for i, src in sources.items():
        drv = gdal.IdentifyDriverEx(src, gdal.OF_RASTER, allowed_drivers=list(drivers))
        out = [
            (
                f"--input={src}"
                if t == f"--input={names[i]}"
                else (
                    f"--input-format={drv.ShortName}"
                    if t == "--input-format=GTiff"
                    else t
                )
            )
            for t in out
        ]
    return out


def _drop_stored_statistics(gdal, paths) -> None:
    """Remove the STATISTICS_* tags a staged input carries. ``raster info --stats`` returns a band's stored statistics
    instead of computing them, so a tile whose tags came from its source (a clip, a derived tile) would report the
    source's minimum, maximum and mean. Each path is the engine's own staged copy under the call's /vsimem prefix (never
    the caller's bytes), opened as GTiff only; a tile in another format stores no such tag in its bytes and is left as
    it is."""
    for path in paths:
        ds = _open_geotiff(gdal, path, update=True)
        if ds is None:
            continue
        try:
            for k in range(1, ds.RasterCount + 1):
                band = ds.GetRasterBand(k)
                md = band.GetMetadata() or {}
                kept = {n: v for n, v in md.items() if not n.startswith("STATISTICS_")}
                if len(kept) != len(md):
                    band.SetMetadata(kept)
        finally:
            ds.FlushCache()
            ds = None


def _read(gdal, name: str) -> bytes:
    size = gdal.VSIStatL(name).size
    fh = gdal.VSIFOpenL(name, "rb")
    try:
        return bytes(gdal.VSIFReadL(1, size, fh))
    finally:
        gdal.VSIFCloseL(fh)


def _position(
    gdal,
    osr,
    sql_name: str,
    name: str,
    x: float,
    y: float,
    h: float,
    src_text: str,
    drivers: Sequence[str] = ("GTiff",),
) -> str:
    """The observer as ``x,y,h`` in the CRS of the input `name`: moved from its own CRS when it has one that differs. Both
    references take the traditional GIS axis order (x east, y north), so the same digits come out on every tier. A point
    that cannot be moved into the input's CRS is a DataError.
    """
    ds = _open_source(gdal, sql_name, name, drivers)
    try:
        dst = ds.GetSpatialRef()
        if src_text and dst is not None:
            src = argv_mod._osr_reference(src_text)
            dst = dst.Clone()
            for sr in (src, dst):
                sr.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
            if not src.IsSame(dst):
                with osr.ExceptionMgr(useExceptions=True):
                    try:
                        x, y, _z = osr.CoordinateTransformation(
                            src, dst
                        ).TransformPoint(x, y)
                    except RuntimeError as exc:
                        raise DataError(
                            f"{sql_name}: the observer cannot be moved into the raster's CRS ({exc})"
                        ) from None
                if not (math.isfinite(x) and math.isfinite(y)):
                    raise DataError(
                        f"{sql_name}: the observer cannot be moved into the raster's CRS"
                    )
    finally:
        ds = None
    f = argv_mod.fmt_double
    return f"{f(x)},{f(y)},{f(h)}"


def _place_observer(gdal, fn, values, tokens, name: str, command, shown, on_path=False):
    """``(tokens, command)`` with the observer's placeholder replaced by its position in the input's CRS; both as they
    were for a row without an observer."""
    if argv_mod.observer_arg(fn) is None:
        return tokens, command
    obs = argv_mod.observer_of(fn, values)
    drivers = virtual_drivers() if on_path else ("GTiff",)
    pos = _position(gdal, argv_mod._osgeo().osr, fn.sql_name, name, *obs, drivers)
    tokens = [t.replace(argv_mod.OBSERVER, pos) for t in tokens]
    return tokens, _shown(" ".join([fn.gdal.alg] + tokens), shown)


def _remask_zero_for_flat(gdal, src: str, out: str) -> None:
    """Aspect with ``--zero-for-flat``: GDAL drops the output's NoData value, so every cell it cannot compute (the
    border, a cell whose 3 x 3 window holds NoData) comes out 0, which reads as a valid aspect. Declare NoData -9999
    again and write it in those cells; a flat cell keeps its 0. The cells are the input's: a cell is computed when it
    and its 8 neighbours are data (not the NoData value, not NaN or infinite)."""
    import numpy as np

    sds = _open_geotiff(gdal, src)
    band = sds.GetRasterBand(1)
    w, h = sds.RasterXSize, sds.RasterYSize
    z = np.frombuffer(
        band.ReadRaster(0, 0, w, h, buf_type=gdal.GDT_Float64), dtype="<f8"
    ).reshape(h, w)
    nodata = band.GetNoDataValue()
    valid = np.isfinite(z) if nodata is None else (np.isfinite(z) & (z != nodata))
    del band, sds
    invalid = np.ones((h, w), bool)
    if h > 2 and w > 2:
        inner = np.ones((h - 2, w - 2), bool)
        for dy in range(3):
            for dx in range(3):
                inner &= valid[dy : h - 2 + dy, dx : w - 2 + dx]
        invalid[1:-1, 1:-1] = ~inner
    ods = gdal.OpenEx(out, gdal.OF_RASTER | gdal.OF_UPDATE, allowed_drivers=["GTiff"])
    ob = ods.GetRasterBand(1)
    a = np.frombuffer(
        ob.ReadRaster(0, 0, w, h, buf_type=gdal.GDT_Float32), dtype="<f4"
    ).reshape(h, w)
    a = np.where(invalid, np.float32(-9999.0), a).astype("<f4")
    ob.WriteRaster(0, 0, w, h, a.tobytes(), buf_type=gdal.GDT_Float32)
    ob.SetNoDataValue(-9999.0)
    ob.FlushCache()
    del ob, ods


def _open_geotiff(gdal, name: str, update: bool = False):
    """The engine's own GeoTIFF `name` (its input or its output under the call's /vsimem prefix), opened as GTiff only."""
    flags = gdal.OF_RASTER | (gdal.OF_UPDATE if update else gdal.OF_READONLY)
    return gdal.OpenEx(name, flags, allowed_drivers=["GTiff"])


def _keeps_input(gdal, fn, tokens, name: str) -> bool:
    """True when the row keeps a tile already in the CRS it asks for (``same_crs: "keep"``) and the input `name` is in
    that CRS: the result is the input as it is, not a warp of it. The CRSs are compared as CRSs (``core.crs.crs_equal``),
    so a source whose WKT carries no authority node, or spells the CRS differently, is still the target. A tile with no
    CRS is warped.
    """
    if fn.gdal.same_crs != "keep":
        return False
    target = next(
        (t.split("=", 1)[1] for t in tokens if t.startswith("--output-crs=")), None
    )
    ds = _open_geotiff(gdal, name)
    try:
        have = ds.GetSpatialRef() if ds is not None else None
        if target is None or have is None:
            return False
        from databricks.labs.gbx.core.crs import crs_equal

        return crs_equal(have.ExportToWkt(), target)
    finally:
        ds = None


def _warp_grid(gdal, sql_name: str, name: str, tokens, drivers=("GTiff",)):
    """The grid GDAL's reprojection picks for the input `name` before any ``--size`` or ``--resolution`` is applied
    (``gdal.SuggestedWarpOutput``, the call the algorithm makes): a ``WarpGrid`` in the units of the target CRS
    (``--output-crs``, else the input's), or None where GDAL gives none. Only the header is read. It accounts for a
    rotated or GCP-georeferenced tile and for a target CRS that changes the pixel count, which the input's own size and
    north-up pixel size do not.
    """
    target = next(
        (t.split("=", 1)[1] for t in tokens if t.startswith("--output-crs=")), None
    )
    ds = _open_source(gdal, sql_name, name, drivers)
    try:
        try:
            got = gdal.SuggestedWarpOutput(
                ds, [] if target is None else [f"DST_SRS={target}"]
            )
        except (
            Exception
        ):  # noqa: BLE001 - no grid GDAL can suggest: the estimate falls back to the input's size
            return None
        if got is None:
            return None
        gt = got.geotransform
        return argv_mod.WarpGrid(
            int(got.width), int(got.height), abs(gt[1]), abs(gt[5])
        )
    finally:
        ds = None


def _mask_flags(gdal, ds) -> tuple:
    """``(own, declared)`` of the open GeoTIFF `ds`: whether it has a mask band of its own (not an alpha band: JPEG-compressed
    imagery often has one), and whether it declares NoData or has an alpha band. Neither reads a pixel.

    A GeoTIFF has one mask for the whole dataset (its internal mask supports only ``GMF_PER_DATASET``) and one NoData
    value for all its bands (the TIFF tag holds a single value), so band 1 speaks for every band: a source whose bands
    differ cannot reach the engine in a GeoTIFF, and the translation to GeoTIFF of one that has them (a per-band mask in
    another driver) keeps band 1's.
    """
    bands = [ds.GetRasterBand(i + 1) for i in range(ds.RasterCount)]
    own = bands[0].GetMaskFlags() == gdal.GMF_PER_DATASET
    declared = any(b.GetNoDataValue() is not None for b in bands) or any(
        b.GetColorInterpretation() == gdal.GCI_AlphaBand for b in bands
    )
    return own, declared


def _alpha_index(gdal, ds) -> Optional[int]:
    """The index of the open dataset `ds`'s alpha band when its last band is one and it has another band, else None: the
    band that holds which pixels are transparent, not a band of values."""
    n = ds.RasterCount
    if n >= 2 and ds.GetRasterBand(n).GetColorInterpretation() == gdal.GCI_AlphaBand:
        return n
    return None


def _alpha_of(gdal, name: str) -> Optional[int]:
    """``_alpha_index`` of the engine's GeoTIFF `name`."""
    ds = _open_geotiff(gdal, name)
    try:
        return _alpha_index(gdal, ds)
    finally:
        ds = None


def _carries_mask(gdal, ds) -> bool:
    """Whether a warp of `ds` carries a mask band (see ``_mask_to_carry``)."""
    own, declared = _mask_flags(gdal, ds)
    return own or not declared


def _mask_to_carry(gdal, ds):
    """What a warp of the open source `ds` must carry as a mask, as ``(own, inverted)``, else None.

    The source's own mask band is carried (``own``): its 255/0 bytes are the valid pixels (the dataset's mask, see
    ``_mask_flags``). A source that declares no NoData in any band and has no alpha band gets its footprint as a mask
    (``own`` False: every source pixel is valid): GDAL's warp fills the pixels no source pixel reaches with 0, which reads
    as a valid value, and GeoBrix never makes a value where data is missing. ``inverted`` is then False: a pixel the warp
    does not reach is masked. With a NoData value (or an alpha band) the pixels outside the footprint are already NoData
    (or transparent), so only a source's own mask is carried, ``inverted``: a pixel no source pixel reaches stays as the
    warp left it. Nothing is read here: the mask is read a band of rows at a time (``_mask_rows``).
    """
    own, declared = _mask_flags(gdal, ds)
    if not own and declared:
        return None
    return own, declared


# The steps of a command that move pixels to another grid: the footprint mask goes through these alone.
_GRID_STEPS = ("reproject", "resize", "clip")


def _mask_pipeline(tokens, mask_in: str, mask_out: str) -> list:
    """The argv of the command's grid steps alone (its `reproject`, `resize` and `clip` steps, in order, with nearest
    resampling) over the mask raster: the mask lands on the same grid as the command's output, whatever value steps
    (slope, scale ...) ran between them."""
    steps = command_mod.steps_of(tokens)[1:-1]
    out = ["read", f"--input={mask_in}", "--input-format=GTiff"]
    for step in steps:
        if step[0] in _GRID_STEPS:
            keep = [t for t in step if not t.startswith("--resampling=")]
            out += (
                ["!"]
                + keep
                + (
                    ["--resampling=nearest"]
                    if step[0] in ("reproject", "resize")
                    else []
                )
            )
    return out + ["!", "write", f"--output={mask_out}", "--output-format=GTiff"]


# The rows of a mask the engine holds at once, as a share of the call's decoded budget: a band of rows of the mask and its
# work copies (``_mask_rows``). The whole mask in one band where the budget is none (0) or the mask fits the share.
_MASK_BAND_SHARE = 16


def _mask_rows(width: int, height: int, budget: int) -> int:
    """The rows of a `width`-pixel mask the engine reads, tests and writes at once: a band that holds a share of the call's
    decoded `budget` (``_MASK_BAND_SHARE``), at least one row; the whole mask where the budget is none (0).
    """
    if not budget:
        return max(1, height)
    return max(1, min(height, (budget // _MASK_BAND_SHARE) // max(1, width)))


def _bands_of_rows(height: int, rows: int):
    """``(row, count)`` of each band of `rows` rows over a raster `height` rows high, top to bottom."""
    for row in range(0, height, rows):
        yield row, min(rows, height - row)


def _carry_mask(
    gdal,
    tokens,
    src: str,
    out: str,
    prefix: str,
    shown,
    alg="raster reproject",
    window: bool = False,
    budget: int = 0,
) -> None:
    """The output's own mask band, from the source (see ``_mask_to_carry``): the mask is warped like the pixels, as data
    (nearest), by the same arguments (for a command, by its grid steps). The output gets no mask band when every pixel of
    it is valid; the bands stay as they are (no alpha band is added). With `window` the command ends on a window around
    an observer (a viewshed with ``--max-distance``): the mask, on the grid the steps before it leave, is cut to the
    output's own pixels. The masks are read, tested and written a band of rows at a time (``_mask_rows`` of the call's
    decoded `budget`), and the work files go under `prefix` (the call's /vsimem prefix, or its folder on local disk).
    """
    import numpy as np

    ds = (
        _open_geotiff(gdal, src)
        if src.startswith(PREFIX) and not src.endswith(".vrt")
        else _open_source(gdal, "gbx_rst_gdal", src, virtual_drivers())
    )
    try:
        carry = _mask_to_carry(gdal, ds)
        if carry is None:
            return
        own, inverted = carry
        w, h = ds.RasterXSize, ds.RasterYSize
        rows = _mask_rows(w, h, budget)
        src_mask = ds.GetRasterBand(1).GetMaskBand() if own else None

        def coverage(row, n):
            # a pixel the mask warp does not reach is 0: valid pixels are written 255 (or, inverted, masked ones 255)
            if src_mask is None:
                return np.full(w * n, 255, "u1")
            valid = np.frombuffer(src_mask.ReadRaster(0, row, w, n), "u1")
            return (
                np.where(valid == 0, np.uint8(255), np.uint8(0)) if inverted else valid
            )

        if inverted and not any(
            coverage(row, n).any() for row, n in _bands_of_rows(h, rows)
        ):
            return
        mem = gdal.GetDriverByName("GTiff").Create(
            f"{prefix}/mask_in.tif", w, h, 1, gdal.GDT_Byte
        )
        if ds.GetGCPCount():
            # a tile georeferenced by ground control points: the mask warps on the same points, not on a default grid
            mem.SetGCPs(ds.GetGCPs(), ds.GetGCPSpatialRef())
        else:
            mem.SetGeoTransform(ds.GetGeoTransform())
            mem.SetProjection(ds.GetProjection())
        band = mem.GetRasterBand(1)
        for row, n in _bands_of_rows(h, rows):
            band.WriteRaster(0, row, w, n, coverage(row, n).tobytes())
        band = None
        mem.FlushCache()
        mem = None
    finally:
        src_mask = None
        ds = None
    # the mask is a GeoTIFF the engine wrote, whatever the driver of the source (a file read by its path, a VRT)
    args = [
        t
        for t in tokens
        if not t.startswith(
            (
                "--input=",
                "--input-format=",
                "--output=",
                "--creation-option=",
                "--resampling=",
            )
        )
    ]
    mask_out = f"{prefix}/mask_out.tif"
    if alg == command_mod.PIPELINE_ALG:
        mask_argv = _mask_pipeline(tokens, f"{prefix}/mask_in.tif", mask_out)
    else:
        mask_argv = [
            f"--input={prefix}/mask_in.tif",
            "--input-format=GTiff",
            f"--output={mask_out}",
            "--resampling=nearest",
        ] + args
    _execute(gdal, alg, mask_argv, shown, DataError)
    wd = _open_geotiff(gdal, mask_out)
    od = None
    try:
        warped_band = wd.GetRasterBand(1)
        col, top, ow, oh = (
            _output_window(gdal, out, wd)
            if window
            else (0, 0, wd.RasterXSize, wd.RasterYSize)
        )
        rows = _mask_rows(ow, oh, budget)

        def out_valid(row, n):
            warped = np.frombuffer(warped_band.ReadRaster(col, top + row, ow, n), "u1")
            return (
                np.where(warped == 0, np.uint8(255), np.uint8(0))
                if inverted
                else warped
            )

        if all(out_valid(row, n).all() for row, n in _bands_of_rows(oh, rows)):
            return
        with gdal.config_options({"GDAL_TIFF_INTERNAL_MASK": "YES"}, thread_local=True):
            od = _open_geotiff(gdal, out, update=True)
            if (od.RasterXSize, od.RasterYSize) != (ow, oh):
                raise DataError(
                    "the source's mask band does not warp onto the output grid"
                )
            od.CreateMaskBand(gdal.GMF_PER_DATASET)
            mask = od.GetRasterBand(1).GetMaskBand()
            for row, n in _bands_of_rows(oh, rows):
                mask.WriteRaster(0, row, ow, n, out_valid(row, n).tobytes())
            mask = None
            od.FlushCache()
    finally:
        warped_band = None
        od = wd = None


def _output_window(gdal, out: str, wd) -> tuple:
    """``(col, row, width, height)`` of the output `out`'s pixels on the grid of the dataset `wd`: a window of that grid,
    found by its geotransform. DataError when the output is not a whole-pixel window of it.
    """
    od = _open_geotiff(gdal, out)
    try:
        ow, oh, ogt = od.RasterXSize, od.RasterYSize, od.GetGeoTransform()
    finally:
        od = None
    if (ow, oh) == (wd.RasterXSize, wd.RasterYSize):
        return 0, 0, ow, oh
    gt = wd.GetGeoTransform()
    col, row = (ogt[0] - gt[0]) / gt[1], (ogt[3] - gt[3]) / gt[5]
    c, r = round(col), round(row)
    fits = (
        abs(col - c) < 1e-3
        and abs(row - r) < 1e-3
        and math.isclose(ogt[1], gt[1], rel_tol=1e-9)
        and math.isclose(ogt[5], gt[5], rel_tol=1e-9)
        and 0 <= c
        and 0 <= r
        and c + ow <= wd.RasterXSize
        and r + oh <= wd.RasterYSize
    )
    if not fits:
        raise DataError("the source's mask band does not warp onto the output grid")
    return c, r, ow, oh


def _remove(gdal, prefix: str) -> None:
    for rel in gdal.ReadDirRecursive(prefix) or ():
        if not rel.endswith("/"):
            gdal.Unlink(f"{prefix}/{rel}")
    gdal.RmdirRecursive(
        prefix
    )  # nothing left to remove is not an error here (exceptions are off)


SCRATCH_PREFIX = "gbx_spec_"
_swept = False


def _output_name(block, prefix: str):
    """``(the output's name, the folder it needs removed or None)``: a GeoTIFF under the call's /vsimem prefix, or for a
    streamed features output a GeoPackage in a new folder on local disk, which holds what GDAL has written so memory does
    not."""
    if block.out_kind == "features" and block.out_stream:
        scratch = _local_scratch()
        return f"{scratch}/out.gpkg", scratch
    return f"{prefix}/out.tif", None


def _cleanup(gdal, prefix: str, scratch: Optional[str]) -> None:
    """Remove the call's /vsimem files and its local folder (None when a stream took it over)."""
    _remove(gdal, prefix)
    if scratch is not None:
        shutil.rmtree(scratch, ignore_errors=True)


def _shown(text: str, names: Mapping[str, str]) -> str:
    """`text` with the call's own file names shown as their placeholders (`names`: real name -> placeholder), and the
    call's own ``/vsimem`` folder (``PREFIX/<uuid hex>/``, taken from `names`) dropped from any other file of it. Only
    those are rewritten: a value of the tile's own (a metadata tag in a summary) that names some other ``/vsimem`` path,
    or merely holds ``PREFIX``, is the user's text and is kept as it is."""
    for real, placeholder in names.items():
        text = text.replace(real, placeholder)
    for own in _own_folders(names):
        text = text.replace(own, "")
    return text


def _own_folders(names) -> set:
    """The call folders (``PREFIX/<uuid hex>/``) the names in `names` lie in."""
    out = set()
    for name in names:
        if name.startswith(PREFIX + "/"):
            uid = name[len(PREFIX) + 1 :].split("/", 1)[0]
            if len(uid) == 32:
                out.add(f"{PREFIX}/{uid}/")
    return out


def _same(x):
    return x


def _features(gdal, alg, fields, snap=None) -> list:
    """The output layer's features as (ISO WKB, field values...) tuples, read before ``Finalize`` (which releases the
    in-memory dataset). A field that is unset or NULL on a feature is None. ``snap`` is ``(layer field, function)``
    (``argv.level_snapper``): the function gives the exact contour level back from the layer's rounded one.
    """
    fix = {src: snap[1] for _n, _t, src in fields if snap and src == snap[0]}
    ds = alg.Output()
    if ds is None:
        raise DataError(gdal.GetLastErrorMsg() or "GDAL returned no output layer")
    lyr = ds.GetLayer(0)
    if lyr is None:
        raise DataError("GDAL returned no output layer")
    lyr.ResetReading()
    out = list(_layer_rows(lyr, fields, fix))
    del lyr, ds
    return out


_READ = {
    "DOUBLE": "GetFieldAsDouble",
    "INT": "GetFieldAsInteger",
    "BIGINT": "GetFieldAsInteger64",
    "STRING": "GetFieldAsString",
}


def _layer_rows(lyr, fields, fix=None):
    """The features of the layer `lyr` one at a time, as (ISO WKB, field values...) tuples."""
    fix = fix or {}
    for f in lyr:
        g = f.GetGeometryRef()
        yield (None if g is None else bytes(g.ExportToIsoWkb()),) + tuple(
            (
                fix.get(src, _same)(getattr(f, _READ[t])(src))
                if f.IsFieldSetAndNotNull(src)
                else None
            )
            for _name, t, src in fields
        )


class FeatureStream:
    """The features of a streamed output, read one at a time from the GeoPackage GDAL wrote on this worker's local disk.

    A feature whose value is NaN or infinite is left out, as a NoData pixel is: a NaN pixel is not data, and its polygon is
    a hole in its neighbours', as a masked pixel's would be. (The file stores a NaN as NULL.) The file and its folder are
    removed when the stream ends, is closed or is collected: the caller iterates it once and calls ``close``.

    Before the first row the file is opened and its feature count read (``expected``); a file that fails that check is a
    ``DataError`` with ``expected`` still ``None``. After it, ``read`` counts the features read from the file (a skipped NaN
    one too), and a read that fails or a file that ends short of ``expected`` is a ``DataError`` with ``expected`` set: a
    caller that must not give a partial result tells the two apart by it.
    """

    def __init__(self, gdal, path: str, scratch: str, fields):
        self._gdal, self._path, self._scratch, self._fields = (
            gdal,
            path,
            scratch,
            fields,
        )
        self._used = False
        self.expected: Optional[int] = None
        self.read = 0

    def __iter__(self):
        if self._used:
            raise RuntimeError("a feature stream is read once")
        self._used = True
        gdal = self._gdal
        ds = lyr = None
        try:
            # the file is read back outside the engine's call, where GDAL may raise: a read that fails is the call's
            # DataError (the table function ends the stream), not a RuntimeError out of the task
            try:
                ds = gdal.OpenEx(
                    self._path,
                    gdal.OF_VECTOR | gdal.OF_READONLY,
                    allowed_drivers=["GPKG"],
                )
                lyr = ds.GetLayer(0) if ds is not None else None
                count = lyr.GetFeatureCount() if lyr is not None else None
            except RuntimeError as exc:
                raise DataError(
                    f"GDAL's output could not be read back ({exc})"
                ) from None
            if lyr is None:
                raise DataError(
                    gdal.GetLastErrorMsg() or "GDAL's output could not be read back"
                )
            if count is None or count < 0:
                raise DataError("GDAL's output has no readable feature count")
            self.expected = count
            doubles = [
                i + 1 for i, (_n, t, _s) in enumerate(self._fields) if t == "DOUBLE"
            ]
            rows = _layer_rows(lyr, self._fields)
            while True:
                try:
                    row = next(rows)
                except StopIteration:
                    break
                except RuntimeError as exc:  # GDAL's read of a feature
                    if type(exc) is not RuntimeError:  # RecursionError and the like
                        raise
                    raise DataError(
                        f"GDAL's output could not be read back ({exc})"
                    ) from None
                self.read += 1
                # the file stores a NaN as NULL
                if all(row[i] is not None and math.isfinite(row[i]) for i in doubles):
                    yield row
            if self.read < count:
                raise DataError("GDAL's output ended before its last feature")
        finally:
            lyr = ds = None
            self.close()

    def close(self) -> None:
        """Remove the file and its folder (safe to call again)."""
        scratch, self._scratch = self._scratch, None
        if scratch is not None:
            shutil.rmtree(scratch, ignore_errors=True)

    def __del__(self):
        self.close()


_failure_lock = threading.Lock()


@contextlib.contextmanager
def _failures(gdal, strict: bool):
    """The failures GDAL reports (CE_Failure and worse) during the block, as a list of messages; nothing is collected unless
    `strict`. GDAL reports a read that fails inside an algorithm's own threads, where this thread's error state and handler
    stack cannot see it, so a process-wide handler is held for the block (one call at a time), then the default handler is
    put back."""
    failed: list = []
    if not strict:
        yield failed
        return

    def handler(err_class, _err_no, msg):
        if err_class >= gdal.CE_Failure:
            failed.append(msg)

    with _failure_lock:
        gdal.SetErrorHandler(handler)
        try:
            yield failed
        finally:
            gdal.SetErrorHandler(None)


def _execute(gdal, alg_path: str, tokens, shown, refused, collect=None, strict=False):
    """Instantiate, parse, run and finalize. `refused(message)` makes the exception for a refused argv. `collect(alg)`
    reads the output after the run and before ``Finalize``; its value is returned. With `strict` a failure GDAL reports
    while the algorithm runs is a DataError even when the run itself succeeds: an algorithm that reads its file block by
    block carries on past a block it could not read (the pixels are zeros), and that is no result.
    """
    alg, group = _instantiate(alg_path)
    try:
        gdal.ErrorReset()
        if not alg.ParseCommandLineArguments(tokens):
            raise refused(
                _shown(gdal.GetLastErrorMsg() or "GDAL refused the arguments", shown)
            )
        gdal.ErrorReset()
        with _failures(gdal, strict) as failed:
            if not alg.Run():
                raise DataError(gdal.GetLastErrorMsg() or f"GDAL's {alg_path} failed")
            got = collect(alg) if collect is not None else None
            if not alg.Finalize():
                raise DataError(gdal.GetLastErrorMsg() or f"GDAL's {alg_path} failed")
        if failed:
            raise DataError("; ".join(dict.fromkeys(failed)))
        return got
    finally:
        del alg, group  # release both handles, the step before its group


def _fill_bands(
    gdal, alg: str, tokens, src: str, out: str, prefix: str, shown, refused, bands: int
) -> None:
    """A per-band algorithm (``GdalSpec.per_band``) over an input of several bands. GDAL's fill writes the one band it is
    given, so the engine runs it once for each band (``--band=k``) and writes each result into the same band of a copy of
    the input made with the call's creation options: every other property of the tile (NoData, colour interpretation,
    georeferencing, the bands the algorithm does not touch) is the input's. ``out`` holds band 1's result on entry and
    the whole tile on return.
    """
    first = f"{prefix}/band_1.tif"
    gdal.Rename(out, first)
    work, copy = _work_copy(gdal, src, prefix)
    try:
        for k in range(1, bands + 1):
            part = first if k == 1 else f"{prefix}/band_{k}.tif"
            if k > 1:
                toks = [
                    (
                        f"--band={k}"
                        if t == "--band=1"
                        else f"--output={part}" if t.startswith("--output=") else t
                    )
                    for t in tokens
                ]
                _execute(gdal, alg, toks, shown, refused)
            _copy_band(
                gdal, part, copy.GetRasterBand(k), copy.RasterXSize, copy.RasterYSize
            )
            gdal.Unlink(part)
        copy.FlushCache()
    finally:
        copy = None
    _finish_copy(gdal, work, out, tokens)


def _work_copy(gdal, src: str, prefix: str):
    """``(name, open dataset)`` of a copy of the engine's GeoTIFF `src` under `prefix` that the per-band fill writes into,
    one band at a time: uncompressed and band-interleaved (``compression.engine_work_options``), so a band written is
    its own blocks, written once. ``_finish_copy`` gives it the call's creation options.
    """
    from databricks.labs.gbx.pyrx.core.compression import engine_work_options

    work = f"{prefix}/work.tif"
    gdal.ErrorReset()
    sds = _open_geotiff(gdal, src)
    try:
        copy = gdal.Translate(
            work,
            sds,
            options=gdal.TranslateOptions(
                format="GTiff",
                creationOptions=engine_work_options(sds.RasterXSize, sds.RasterYSize),
            ),
        )
    finally:
        sds = None
    if copy is None:
        raise DataError(gdal.GetLastErrorMsg() or "the tile could not be copied")
    return work, copy


def _finish_copy(gdal, work: str, out: str, tokens) -> None:
    """The work copy `work` written as the output `out` with the call's creation options, then removed."""
    co = [t.split("=", 1)[1] for t in tokens if t.startswith("--creation-option=")]
    gdal.ErrorReset()
    wds = _open_geotiff(gdal, work)
    try:
        done = gdal.Translate(
            out, wds, options=gdal.TranslateOptions(format="GTiff", creationOptions=co)
        )
    finally:
        wds = None
    if done is None:
        raise DataError(gdal.GetLastErrorMsg() or "the tile could not be written")
    done = None
    gdal.Unlink(work)


def _band_bytes(gdal, band, w: int, h: int):
    """The pixels of `band` as a flat numpy array of its own type."""
    import numpy as np

    from databricks.labs.gbx.pyrx.core.compression import _GDAL_DTYPES

    dtype = _GDAL_DTYPES[gdal.GetDataTypeName(band.DataType)]
    return np.frombuffer(band.ReadRaster(0, 0, w, h), dtype).copy()


def _fill_under_alpha(
    gdal, alg: str, tokens, src: str, out: str, prefix: str, shown, refused, alpha: int
) -> None:
    """The fill of a tile whose last band is an alpha band (``_alpha_index``): the alpha is the tile's mask, never a band
    of values. Left to GDAL it is neither: over a declared NoData its transparent pixels are filled as data (they become
    opaque, a value the tile never held), and with none the fill reads no mask from it, so a transparent pixel is not
    filled.

    Each data band `k` is filled with GDAL's ``--mask`` set to ``valid for the band AND opaque``, so a transparent pixel
    is a hole to fill and only opaque, valid pixels are sources. The alpha band is copied as it is, except that a
    transparent pixel the search reached in every data band becomes opaque (the largest alpha of the tile's opaque
    pixels): where a band was not reached the pixel stays transparent, so no
    value is shown that the fill did not make. Which pixels the search reaches is found by GDAL, as in
    ``_unmask_filled``: the same fill over the mask itself. A tile with its own mask band besides gets the reached pixels
    added to it. The bands are written into a work copy (``_work_copy``) and then given the call's creation options.
    """
    import numpy as np

    sds = _open_geotiff(gdal, src)
    try:
        w, h, n = sds.RasterXSize, sds.RasterYSize, sds.RasterCount
        gt = sds.GetGeoTransform()
        a = _band_bytes(gdal, sds.GetRasterBand(alpha), w, h)
        own = sds.GetRasterBand(1).GetMaskFlags() == gdal.GMF_PER_DATASET
    finally:
        sds = None
    opaque = (
        a > 0
    )  # 0, negative and NaN are transparent, as _alpha_into_mask reads them
    reached = np.ones(w * h, bool)
    mask_in, cover = f"{prefix}/fill_mask.tif", f"{prefix}/fill_cover.tif"
    work, copy = _work_copy(gdal, src, prefix)
    try:
        own_valid = (
            np.frombuffer(
                copy.GetRasterBand(1).GetMaskBand().ReadRaster(0, 0, w, h), "u1"
            )
            != 0
            if own
            else None
        )
        for k in (b for b in range(1, n + 1) if b != alpha):
            valid = np.frombuffer(
                copy.GetRasterBand(k).GetMaskBand().ReadRaster(0, 0, w, h), "u1"
            )
            mem = gdal.GetDriverByName("MEM").Create("", w, h, 1, gdal.GDT_Byte)
            mem.SetGeoTransform(gt)
            mband = mem.GetRasterBand(1)
            mband.SetNoDataValue(0)
            mband.WriteRaster(
                0,
                0,
                w,
                h,
                np.where((valid != 0) & opaque, np.uint8(1), np.uint8(0)).tobytes(),
            )
            del valid
            gdal.GetDriverByName("GTiff").CreateCopy(mask_in, mem)
            mem = mband = None
            part = f"{prefix}/band_{k}.tif"
            toks = [
                (
                    f"--band={k}"
                    if t == "--band=1"
                    else f"--output={part}" if t.startswith("--output=") else t
                )
                for t in tokens
            ] + [f"--mask={mask_in}"]
            _execute(gdal, alg, toks, shown, refused)
            _copy_band(gdal, part, copy.GetRasterBand(k), w, h)
            gdal.Unlink(part)
            reached &= _reached(gdal, alg, tokens, mask_in, cover, shown, refused, w, h)
            gdal.Unlink(mask_in)
        # the tile's own full opacity: the largest alpha of its opaque pixels (a filled pixel is reached from one)
        top = a[opaque].max() if opaque.any() else 0
        made = reached & ~opaque
        if made.any():
            a[made] = top
            copy.GetRasterBand(alpha).WriteRaster(0, 0, w, h, a.tobytes())
        if own:
            keep = np.where(own_valid | reached, np.uint8(255), np.uint8(0))
            copy.GetRasterBand(1).GetMaskBand().WriteRaster(0, 0, w, h, keep.tobytes())
        copy.FlushCache()
    finally:
        copy = None
    _finish_copy(gdal, work, out, tokens)


def _reached(gdal, alg: str, tokens, mask_in: str, cover: str, shown, refused, w, h):
    """The pixels GDAL's fill reaches from the valid pixels of the Byte raster `mask_in` (1 valid, NoData 0): the same
    fill (same ``--max-distance``, no smoothing) over that raster, read back as a flat bool array.
    """
    import numpy as np

    toks = [
        (
            f"--input={mask_in}"
            if t.startswith("--input=")
            else (
                f"--output={cover}"
                if t.startswith("--output=")
                else (
                    "--smoothing-iterations=0"
                    if t.startswith("--smoothing-iterations=")
                    else "--band=1" if t.startswith("--band=") else t
                )
            )
        )
        for t in tokens
        if not t.startswith(("--creation-option=", "--input-format="))
    ]
    _execute(gdal, alg, toks, shown, refused)
    cds = _open_geotiff(gdal, cover)
    try:
        got = np.frombuffer(cds.GetRasterBand(1).ReadRaster(0, 0, w, h), "u1") != 0
    finally:
        cds = None
    gdal.Unlink(cover)
    return got


def _unmask_filled(
    gdal, alg: str, tokens, src: str, out: str, prefix: str, shown, refused
) -> None:
    """A source whose validity is its own mask band (not a NoData value): GDAL's fill reads that mask and leaves it as it was,
    so a pixel it filled would still read as masked. The output mask is made ``input valid OR filled by GDAL``; a pixel the
    search did not reach stays masked.

    Which pixels GDAL fills is found by GDAL: the same fill (same ``--max-distance``, no smoothing) over a Byte raster of 1
    where the input is valid and NoData (0) elsewhere. A pixel the fill reaches comes back 1, so the answer needs no
    comparison of values, which a filled value equal to the masked one would defeat.
    """
    import numpy as np

    sds = _open_geotiff(gdal, src)
    try:
        if sds.GetRasterBand(1).GetMaskFlags() != gdal.GMF_PER_DATASET:
            return
        w, h = sds.RasterXSize, sds.RasterYSize
        valid = np.frombuffer(
            sds.GetRasterBand(1).GetMaskBand().ReadRaster(0, 0, w, h), "u1"
        )
        gt = sds.GetGeoTransform()
    finally:
        sds = None
    if valid.all():
        return
    mem = gdal.GetDriverByName("MEM").Create("", w, h, 1, gdal.GDT_Byte)
    mem.SetGeoTransform(gt)
    band = mem.GetRasterBand(1)
    band.SetNoDataValue(0)
    band.WriteRaster(0, 0, w, h, (valid != 0).astype("u1").tobytes())
    cover_in, cover_out = f"{prefix}/cover_in.tif", f"{prefix}/cover_out.tif"
    gdal.GetDriverByName("GTiff").CreateCopy(cover_in, mem)
    mem = band = None
    toks = [
        (
            f"--input={cover_in}"
            if t.startswith("--input=")
            else (
                f"--output={cover_out}"
                if t.startswith("--output=")
                else (
                    "--smoothing-iterations=0"
                    if t.startswith("--smoothing-iterations=")
                    else t
                )
            )
        )
        for t in tokens
        if not t.startswith("--creation-option=")
    ]
    _execute(gdal, alg, toks, shown, refused)
    cds = _open_geotiff(gdal, cover_out)
    try:
        filled = np.frombuffer(cds.GetRasterBand(1).ReadRaster(0, 0, w, h), "u1") != 0
    finally:
        cds = None
    mask = np.where((valid != 0) | filled, np.uint8(255), np.uint8(0)).tobytes()
    with gdal.config_options({"GDAL_TIFF_INTERNAL_MASK": "YES"}, thread_local=True):
        od = _open_geotiff(gdal, out, update=True)
        try:
            if od.GetRasterBand(1).GetMaskFlags() != gdal.GMF_PER_DATASET:
                od.CreateMaskBand(gdal.GMF_PER_DATASET)
            od.GetRasterBand(1).GetMaskBand().WriteRaster(0, 0, w, h, mask)
            od.FlushCache()
        finally:
            od = None


# the bytes of one strip of rows `_alpha_into_mask` reads at a time (as Float64): what it holds, not the tile's size
_MASK_STRIP_BYTES = 4 << 20


def _alpha_into_mask(gdal, src: str, band: int, prefix: str) -> None:
    """A tile whose last band is an alpha band that GDAL does not read as the mask of `band` (GDAL derives a mask from alpha
    only for 2 and 4 bands, and not over a declared NoData): the pixels the algorithm leaves out are made the tile's own
    mask band, ``valid for the band AND opaque``. The tile's transparent pixels are no data on every level, as its NoData
    pixels are. The alpha band itself is judged by its own mask, as GDAL judges it.

    It works a strip of rows at a time (``_MASK_STRIP_BYTES``), so it holds a strip, not the tile: the mask is built into a
    DEFLATE GeoTIFF under the call's `prefix` first (the band's mask is read before the tile has a mask band of its own,
    which would then be what GDAL reads), then copied into the tile's mask band.
    """
    import numpy as np

    ds = _open_geotiff(gdal, src)
    built = f"{prefix}/alpha_mask.tif"
    try:
        n = ds.RasterCount
        alpha, data = ds.GetRasterBand(n), ds.GetRasterBand(band)
        if (
            n < 2
            or band == n
            or alpha.GetColorInterpretation() != gdal.GCI_AlphaBand
            or data.GetMaskFlags() & gdal.GMF_ALPHA
        ):
            return
        w, h = ds.RasterXSize, ds.RasterYSize
        rows = max(1, _MASK_STRIP_BYTES // (8 * w))
        mds = gdal.GetDriverByName("GTiff").Create(
            built, w, h, 1, gdal.GDT_Byte, options=["COMPRESS=DEFLATE", "TILED=YES"]
        )
        if mds is None:
            raise DataError(
                f"the alpha mask could not be made ({gdal.GetLastErrorMsg() or 'GDAL gave no reason'})"
            )
        valid_band, out = data.GetMaskBand(), mds.GetRasterBand(1)
        for y in range(0, h, rows):
            k = min(rows, h - y)
            valid = np.frombuffer(valid_band.ReadRaster(0, y, w, k), "u1") != 0
            opaque = (
                np.frombuffer(
                    alpha.ReadRaster(0, y, w, k, buf_type=gdal.GDT_Float64), "f8"
                )
                > 0
            )  # 0, negative and NaN are transparent
            strip = np.where(valid & opaque, np.uint8(255), np.uint8(0))
            out.WriteRaster(0, y, w, k, strip.tobytes())
        out = mds = None
    finally:
        ds = alpha = data = valid_band = None
    try:
        with gdal.config_options({"GDAL_TIFF_INTERNAL_MASK": "YES"}, thread_local=True):
            od, mds = _open_geotiff(gdal, src, update=True), _open_geotiff(gdal, built)
            try:
                if od.GetRasterBand(1).GetMaskFlags() != gdal.GMF_PER_DATASET:
                    od.CreateMaskBand(gdal.GMF_PER_DATASET)
                dst, built_band = od.GetRasterBand(1).GetMaskBand(), mds.GetRasterBand(
                    1
                )
                for y in range(0, h, rows):
                    k = min(rows, h - y)
                    dst.WriteRaster(0, y, w, k, built_band.ReadRaster(0, y, w, k))
                od.FlushCache()
            finally:
                od = mds = dst = built_band = None
    finally:
        gdal.Unlink(built)


def _prepare_input(gdal, fn, tokens, props, names, prefix: str, shown) -> None:
    """The checks and input changes one algorithm needs before it runs: a map-algebra expression is checked on blank
    inputs, and polygonize reads a transparent pixel as masked (``_alpha_into_mask``).
    """
    alg = fn.gdal.alg
    if alg == "raster calc":
        _check_expression(gdal, fn, tokens, props, names, prefix, shown)
    elif alg == "raster polygonize":
        _alpha_into_mask(
            gdal, names[0], int(argv_mod._token_value(tokens, "band") or 1), prefix
        )


def _copy_band(gdal, part: str, band, w: int, h: int) -> None:
    """The pixels of band 1 of the GeoTIFF `part`, written into `band` (same size and type)."""
    ds = _open_geotiff(gdal, part)
    try:
        if (
            band.WriteRaster(0, 0, w, h, ds.GetRasterBand(1).ReadRaster(0, 0, w, h))
            != 0
        ):
            raise DataError(gdal.GetLastErrorMsg() or "a band could not be written")
    finally:
        ds = None


def _blank_inputs(gdal, names, props, prefix, shown) -> dict:
    """For each input name, a blank GeoTIFF with only its props (size, bands, type; no pixels written, no
    georeferencing): what the expression check runs on. Returns real name -> blank name; ``shown`` names each
    blank as its input."""
    blanks = {}
    drv = gdal.GetDriverByName("GTiff")
    for i, (name, p) in enumerate(zip(names, props)):
        blank = f"{prefix}/check{i}.tif"
        ds = drv.Create(
            blank,
            p.width,
            p.height,
            p.bands,
            gdal.GetDataTypeByName(p.dtype),
            options=["SPARSE_OK=TRUE"],
        )
        if ds is None:
            raise DataError(
                gdal.GetLastErrorMsg() or f"cannot make the check input for {name}"
            )
        ds = None
        blanks[name] = blank
        shown[blank] = shown.get(name, name)
    return blanks


def _check_expression(gdal, fn, tokens, props, names, prefix, shown) -> None:
    """A map-algebra expression GDAL cannot evaluate is a parameter error: GDAL's own check (through a VRT output,
    so no pixel is computed) runs once per expression and input props, before the first real run. It runs on blank
    inputs made from the props alone (``_blank_inputs``), so its outcome is a function of its cache key: a fault of
    the data itself (inputs whose CRS differ) is left to the real run, where it is that row's error tile and is not
    cached."""
    key = tuple(t for t in tokens if t.startswith(("--calc=", "--dialect="))) + tuple(
        props
    )
    with _validated_lock:
        known = _validated.get(key)
    if known is None:
        blanks = _blank_inputs(gdal, names, props, prefix, shown)
        dry = [t for t in tokens if not t.startswith(("--output", "--creation-option"))]
        for real, blank in blanks.items():
            dry = [t.replace(real, blank) for t in dry]
        dry += [f"--output={prefix}/check.vrt", "--output-format=VRT"]
        try:
            _execute(gdal, fn.gdal.alg, dry, shown, ParamError)
            known = ""
        except (DataError, ParamError) as exc:
            known = str(exc)
        with _validated_lock:
            if len(_validated) > 1024:
                _validated.clear()
            _validated[key] = known
    if known:
        expr = next(t for t in tokens if t.startswith("--calc=")).split("=", 1)[1]
        raise ParamError(
            f"{fn.sql_name}: GDAL cannot evaluate the expression '{expr}' ({known})"
        )


def _input_names(rasters, prefix: str) -> list:
    """The name GDAL opens each input by: the file of a ``PathSource``, else a GeoTIFF the engine writes under `prefix`."""
    return [
        r.path if isinstance(r, PathSource) else f"{prefix}/in{i}.tif"
        for i, r in enumerate(rasters)
    ]


def _held_sizes(rasters, props) -> list:
    """The decoded bytes the engine holds for each input, for the read cap: none for a ``PathSource``, which GDAL reads
    from its file."""
    return [
        (
            0
            if isinstance(r, PathSource)
            else p.width * p.height * p.bands * argv_mod._ITEMSIZE.get(p.dtype, 8)
        )
        for r, p in zip(rasters, props)
    ]


def _path_input_format(gdal, tokens, path: str, on_path: bool) -> list:
    """`tokens`, with ``--input-format`` naming the driver of the file `path` when the input is read by its path (the argv
    names GeoTIFF, the format of bytes the engine writes): a virtual tile's file may be a COG, a VRT or another driver the
    virtual-tile policy allows."""
    if not on_path:
        return tokens
    drv = gdal.IdentifyDriverEx(
        path, gdal.OF_RASTER, allowed_drivers=list(virtual_drivers())
    )
    if drv is None:
        raise DataError(f"{path} is not a raster GeoBrix reads")
    return [
        f"--input-format={drv.ShortName}" if t == "--input-format=GTiff" else t
        for t in tokens
    ]


def _streaming_cache(on_path: bool, budget: int = 0, held: int = 0):
    """GDAL's block cache held to what the call's decoded `budget` leaves after what it `held`s
    (``budget.streaming_cache_bytes``) while an algorithm reads a file by its path: it reads the raster block by block,
    so the cache, not the raster's size, is what it holds. Nothing for bytes in /vsimem.
    """
    if not on_path:
        return contextlib.nullcontext()
    from databricks.labs.gbx.pyrx._env import capped_block_cache
    from databricks.labs.gbx.pyrx.core.budget import streaming_cache_bytes

    return capped_block_cache(streaming_cache_bytes(budget, held))


def _stage(gdal, fn, rasters, names, prefix, shown, section, src_sizes) -> tuple:
    """``(sources, drivers, props)`` of the call's inputs, written under its prefix. A raster with the GeoTIFF magic is
    written as ``in<i>.tif``. Any other is read under the light bytes rule (a driver that can name other files is
    refused) as ``src<i>.bin``, and translated to GeoTIFF once the budget holds (its props are its header's):
    `sources` maps its index to that name. `src_sizes` marks a raster that is a decimated read of its window. A
    ``PathSource`` is written nowhere: `names[i]` is its path and its header is read from there.
    """
    block = fn.gdal
    sources, payloads = {}, {}
    for i, raster in enumerate(rasters):
        if isinstance(raster, PathSource):
            continue
        data = bytes(raster)
        if data[:4] in _TIFF_MAGIC:
            gdal.FileFromMemBuffer(names[i], data)
        else:
            sources[i] = f"{prefix}/src{i}.bin"
            shown[sources[i]] = shown.get(names[i], f"<input{i}>")
            gdal.FileFromMemBuffer(sources[i], data)
            payloads[i] = data
    drivers = _open_drivers(section or manifest.load().gdal)
    describes = block.out_kind == "json"
    for i, src in sources.items():
        _bytes_source(gdal, fn.sql_name, i, src, payloads[i], drivers)
    props = [
        (
            _props(gdal, fn.sql_name, n, block.needs_crs, virtual_drivers(), describes)
            if isinstance(rasters[i], PathSource)
            else (
                _props(
                    gdal, fn.sql_name, sources[i], block.needs_crs, drivers, describes
                )
                if i in sources
                else _props(gdal, fn.sql_name, n, block.needs_crs, no_band_ok=describes)
            )
        )
        for i, n in enumerate(names)
    ]
    if src_sizes:
        props = [
            (dataclasses.replace(p, src_width=ss[0], src_height=ss[1]) if ss else p)
            for p, ss in zip(props, src_sizes)
        ]
    return sources, drivers, props


def _suggest(gdal, ds, target: str):
    """``(width, height, px_x, px_y, ox, oy)`` of the grid GDAL's reprojection picks for the open dataset `ds` (its header
    alone) into `target`, or None where GDAL gives none."""
    try:
        got = gdal.SuggestedWarpOutput(ds, [f"DST_SRS={target}"])
    except Exception:  # noqa: BLE001 - no grid GDAL can suggest
        return None
    if got is None:
        return None
    gt = got.geotransform
    return int(got.width), int(got.height), abs(gt[1]), abs(gt[5]), gt[0], gt[3]


class _PipeGeo:
    """The geometry calls a command's output estimate needs (``argv.NoGeo``), from GDAL: the grid a reprojection picks
    for a state (read from the input's own header while the state is still the input, else from a header-only VRT of
    the state: no pixels are allocated), and a box moved between CRSs."""

    def __init__(self, gdal, sql_name: str, name: str, drivers):
        self.gdal, self.sql_name, self.name, self.drivers = (
            gdal,
            sql_name,
            name,
            drivers,
        )

    def _reference(self, crs_text: str):
        """The OSR reference of a CRS the estimate re-reads: a DataError, with the Fix, where GDAL cannot build it."""
        try:
            return argv_mod._osr_reference(crs_text)
        except ValueError as exc:
            raise DataError(f"{self.sql_name}: {exc}") from None

    def warp(self, st, target):
        gdal = self.gdal
        if st.fresh:
            ds = _open_source(gdal, self.sql_name, self.name, self.drivers)
            try:
                return _suggest(gdal, ds, target)
            finally:
                ds = None
        if st.crs is None or st.px_x <= 0:
            return None
        sr = self._reference(st.crs)
        vrt = gdal.GetDriverByName("VRT").Create("", st.width, st.height, 0)
        try:
            vrt.SetGeoTransform((st.ox, st.px_x, 0.0, st.oy, 0.0, -st.px_y))
            vrt.SetSpatialRef(sr)
            return _suggest(gdal, vrt, target)
        finally:
            vrt = None

    def envelope(self, bbox, from_crs, to_crs):
        osr = argv_mod._osgeo().osr
        src, dst = self._reference(from_crs), self._reference(to_crs)
        for sr in (src, dst):
            sr.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
        if src.IsSame(dst):
            return tuple(bbox)
        x0, y0, x1, y1 = bbox
        try:
            with osr.ExceptionMgr(useExceptions=True):
                tr = osr.CoordinateTransformation(src, dst)
                pts = [
                    tr.TransformPoint(x, y)[:2]
                    for x in (x0, (x0 + x1) / 2, x1)
                    for y in (y0, (y0 + y1) / 2, y1)
                ]
        except RuntimeError:
            return None
        xs, ys = [p[0] for p in pts], [p[1] for p in pts]
        if not all(map(math.isfinite, xs + ys)):
            return None
        return min(xs), min(ys), max(xs), max(ys)


def _pipe_start(gdal, sql_name: str, name: str, props, drivers):
    """The ``argv.PipeState`` of a command's input: the header of the open dataset `name`."""
    ds = _open_source(gdal, sql_name, name, drivers)
    try:
        sr = ds.GetSpatialRef() or (ds.GetGCPSpatialRef() if ds.GetGCPCount() else None)
        # a tile with no geotransform has GDAL's identity one (1-unit pixels), which GDAL's own steps refuse: not a size
        raw = ds.GetGeoTransform(can_return_null=True)
        gt = raw or (0.0, 1.0, 0.0, 0.0, 0.0, 1.0)
        known = (
            raw is not None
            and not ds.GetGCPCount()
            and gt[2] == 0
            and gt[4] == 0
            and gt[1]
            and gt[5]
        )
        return argv_mod.PipeState(
            props.width,
            props.height,
            abs(gt[1]) if known else 0.0,
            abs(gt[5]) if known else 0.0,
            gt[0],
            gt[3],
            argv_mod._export_crs(sr) if sr is not None else None,
            props.bands,
            argv_mod._ITEMSIZE.get(props.dtype, 8),
            fresh=True,
        )
    finally:
        ds = None


def _judge_read_cap(fn, sizes, cap: Optional[int] = None) -> int:
    """OverCap (with a Fix) when an input the engine holds is decoded over the read cap: the cap of every tile read from
    bytes (light's ``_serde.open_tile``), judged from its header; ``cap`` replaces this compute's. A ``PathSource`` holds
    nothing (size 0): GDAL reads it block by block, so only the decoded budget (``_judge_budget``) judges it, by its output.
    Returns the cap it judged by.
    """
    from databricks.labs.gbx.pyrx.core.budget import read_cap_refusal, tile_read_cap

    cap = tile_read_cap() if cap is None else cap
    for size in sizes:
        if size > cap:
            raise OverCap(f"{fn.sql_name}: {read_cap_refusal(size, cap)}")
    return cap


# The algorithms whose call over the decoded budget runs streamed (``_judge_budget``): GDAL warps a block at a time, and
# its ``raster calc`` evaluates the expression a block at a time, each writing its output on local disk.
_STREAMED_ALGS = ("raster reproject", "raster calc")
# The one of them whose streamed call is also bound by what it holds (``budget.streamed_hold_ceiling``): the band math
# that streams since 0.6.1. A streamed warp keeps its earlier rule, refused only when its output tile passes the read cap.
_HOLD_BOUND_ALGS = ("raster calc",)


def _judge_budget(
    gdal,
    fn,
    tokens,
    props,
    names,
    sources,
    drivers,
    decoded,
    budget,
    read_cap,
    encoded: int = 0,
) -> tuple:
    """``(held, streamed)``: the decoded bytes the call holds (its inputs and its estimated output), and whether it runs
    streamed. OverCap (with a Fix) unless they fit the decoded budget at once (spec 4.1), or the call is a warp or a
    band calculation (``_STREAMED_ALGS``), or a command with a reproject step, that can run streamed
    (``_streamed_hold``): it then holds no whole raster (``run``), only what its mask bands, GDAL's warp chunks and any
    step GDAL holds in memory take (``_STREAMED_STEP_SHARE``). A streamed band calculation (not a warp) also holds
    its inputs' `encoded` bytes and its output tile, which must stay under ``budget.streamed_hold_ceiling``. A
    reprojection's output grid is the one GDAL picks (``_warp_grid``), read from the header. A command is judged by the
    largest state any of its steps leaves (``argv.pipeline_peak``): each step is sized from the one before it.
    """
    if fn.gdal.alg == command_mod.PIPELINE_ALG:
        if not budget:
            return decoded, False
        name = sources.get(0, names[0])
        drv = (
            drivers
            if 0 in sources
            else ("GTiff",) if names[0].startswith(PREFIX) else virtual_drivers()
        )
        start = _pipe_start(gdal, fn.sql_name, name, props[0], drv)
        geo = _PipeGeo(gdal, fn.sql_name, name, drv)
        out = argv_mod.pipeline_peak(tokens, start, geo)
        if props[0].mask and any(
            s[0] == "reproject" for s in command_mod.steps_of(tokens)[1:-1]
        ):  # the footprint mask is carried through the geometry steps: a byte a pixel, in and out
            out += 4 * props[0].width * props[0].height + 3 * (
                out // max(start.bands * start.item, 1)
            )
        need = decoded + out
        if need > budget and any(
            s[0] == "reproject" for s in command_mod.steps_of(tokens)[1:-1]
        ):
            # a command that reprojects streams as a warp does, unless a step GDAL holds in memory needs the budget
            held, tile = argv_mod.pipeline_streamed(tokens, start, geo)
            streamed = _streamed_hold(budget, held, tile, read_cap)
            if streamed is not None:
                return streamed, True
    else:
        grid = None
        # a --size fixes the output's pixels (argv._output_pixels), so the grid GDAL would pick is not read for it
        sized = argv_mod._token_value(tokens, "size") is not None
        if fn.gdal.alg == "raster reproject" and not sized:
            grid = (
                _warp_grid(gdal, fn.sql_name, sources[0], tokens, drivers)
                if 0 in sources
                else _warp_grid(gdal, fn.sql_name, names[0], tokens)
            )
        need = decoded + argv_mod.estimate_output(fn, tokens, props, grid)
        if budget and need > budget and fn.gdal.alg in _STREAMED_ALGS:
            # the output is a tile: decoded, it must fit the read cap of the functions that read it
            tile = argv_mod.estimate_output(
                fn,
                tokens,
                [dataclasses.replace(props[0], mask=False), *props[1:]],
                grid,
            )
            streamed = _streamed_hold(budget, 0, tile, read_cap)
            if streamed is not None and fn.gdal.alg in _HOLD_BOUND_ALGS:
                from databricks.labs.gbx.pyrx.core.budget import streamed_hold_ceiling

                ceiling = streamed_hold_ceiling()
                if encoded + tile > ceiling:
                    raise OverCap(
                        f"{fn.sql_name}: the call needs {need // 2**20} MiB decoded (input and output), over this "
                        f"compute's {budget // 2**20} MiB, and streamed it would still hold {encoded >> 20} MiB of "
                        f"input bytes and a {tile >> 20} MiB output, over the {ceiling >> 20} MiB a call may hold. "
                        "Fix: retile the inputs (gbx_rst_retile) or use fewer inputs"
                    )
            if streamed is not None:
                return streamed, True
    if budget and need > budget:
        raise OverCap(
            f"{fn.sql_name}: the call needs {need // 2**20} MiB decoded (input and output), over this "
            f"compute's {budget // 2**20} MiB. Fix: retile the tile first (gbx_rst_retile), or ask for a "
            "smaller output"
        )
    return need, False


# A streamed warp holds GDAL's warp buffers (GDAL warps in chunks of at most its default warp memory, 64 MB, of source
# and output pixels together) and a band of rows of its masks (``_mask_rows``); GDAL's block cache gets the tile share
# (``budget.block_cache_bytes``, 4 MiB on Serverless), so the call holds the whole budget (``budget.streaming_cache_bytes``
# of nothing spare). A step GDAL holds in memory may take at most the budget less a quarter (``_STREAMED_STEP_SHARE``).
# MEASURED in the dev container at a 64 MiB budget, peak RSS over the process: a 4393 x 3842 Byte tile to EPSG:4326,
# 50 MiB (142 MiB held in memory); a 2500 x 2500 float32 tile to EPSG:32610, 68 MiB (94 MiB), one 64 MB warp chunk.
# A smaller warp memory (gdalwarp -wm 8 MB) peaks at 22 MiB, but its chunk edges move GDAL's approximate transform: 4.4% of
# that float tile's pixels took a neighbour's value. The pixels would then depend on the compute, so it is not used.
_STREAMED_STEP_SHARE = 4


def _streamed_hold(budget: int, held: int, tile: int, read_cap: int) -> Optional[int]:
    """What a streamed call holds of its decoded `budget` (all of it: GDAL's cache gets its tile share), or None when it
    cannot run streamed: its output `tile` must fit the read cap of the functions that read it, and its in-memory steps
    (`held`) must leave GDAL's warp a quarter of the budget."""
    if tile > read_cap or held > budget - budget // _STREAMED_STEP_SHARE:
        return None
    return budget


def _local_scratch() -> str:
    """A new folder on local disk for the call's files, named for this process; the folders of processes that are gone
    are swept once a process (a worker ended with os._exit leaves its folder)."""
    from databricks.labs.gbx.pyrx.core.local_temp import (
        gc_stale_local_temp,
        new_local_temp_dir,
    )

    global _swept
    if not _swept:
        _swept = True
        gc_stale_local_temp(SCRATCH_PREFIX, pid_owned=True)
    # the folder is named for this process: a stream read longer than the stale age is no orphan while its owner lives
    return new_local_temp_dir(f"{SCRATCH_PREFIX}{os.getpid()}_")


def _output_in(folder: str, tokens, out: str, shown) -> tuple:
    """``(tokens, out)`` with the call's output moved from `out` to ``out.tif`` in `folder` (a folder on local disk)."""
    moved = f"{folder}/out.tif"
    shown[moved] = "<output>"
    return [f"--output={moved}" if t == f"--output={out}" else t for t in tokens], moved


def _read_bands(ds, xoff, yoff, xsize, ysize, w, n, bands):
    """`bands` of `ds` over the window, read onto `n` rows of `w` pixels (GDAL resamples when the window is another size), as
    a `(len(bands), n, w)` array of the bands' own type."""
    import numpy as np

    arr = ds.ReadAsArray(
        xoff, yoff, xsize, ysize, buf_xsize=w, buf_ysize=n, band_list=list(bands)
    )
    return np.asarray(arr).reshape(len(bands), n, w)


def _unnamed_groups(gdal, sources, w: int, block: int):
    """`[(ds, [(band, nodata)])]` with each source's bands split into groups whose one row (`w` pixels of each band, at the
    band's own size) fits `block` bytes, and the bytes of one row of the largest group. With no budget (0) one group each.
    """
    groups, widest = [], 1
    for ds, keep in sources:
        size = max(
            gdal.GetDataTypeSize(ds.GetRasterBand(b).DataType) // 8 or 8
            for b, _ in keep
        )
        per = max(1, (block // max(1, w * size)) if block else len(keep))
        for k in range(0, len(keep), per):
            part = keep[k : k + per]
            groups.append((ds, part))
            widest = max(widest, w * size * len(part))
    return groups, widest


def _mask_unnamed(gdal, fn, tokens, names, props, out: str, budget: int) -> None:
    """Map algebra: make the output NoData where a band its expression does not name is NoData.

    GDAL's `raster calc --propagate-nodata` propagates the NoData of the bands the expression names only. The others are read
    here after GDAL has run and compared with their own NoData value, a vectorised test per read: a pixel is NoData where any
    band of any input is. A band with no NoData value cannot be NoData, so it is not read (a NaN or an infinity in it is data,
    as GDAL reads it); a band whose NoData is NaN is NoData where it holds NaN. An input whose size differs from the output's
    (GDAL reads it onto the output's grid) is read through GDAL's resampling to the output size.

    Every read stays inside the call's decoded budget: the bands are read in groups whose rows fit a share of it
    (``_MASK_BAND_SHARE``), at each band's own size, and the rows of a block follow the widest group, so a stack of hundreds of
    float64 bands reads as many groups, never one block of all of them.
    """
    if fn.gdal.alg != "raster calc" or not any(
        a.type == "calc_envelope" for a in fn.gdal.args
    ):
        return
    todo = argv_mod.unnamed_bands(tokens, names, [p.bands for p in props])
    if not todo:
        return
    import numpy as np

    sources = []
    for i, bands in todo.items():
        # the engine's own GeoTIFF under the call's prefix, else the virtual tile's file with the drivers it allows
        drivers = ("GTiff",) if names[i].startswith(PREFIX) else virtual_drivers()
        ds = gdal.OpenEx(
            names[i], gdal.OF_RASTER | gdal.OF_READONLY, allowed_drivers=list(drivers)
        )
        if ds is None:
            raise DataError(
                gdal.GetLastErrorMsg() or f"cannot read input {i} for its NoData"
            )
        keep = []
        for b in bands:
            nd = ds.GetRasterBand(b).GetNoDataValue()
            if nd is not None:
                keep.append((b, float(nd)))
        if keep:
            sources.append((ds, keep))
        else:
            ds = None
    if not sources:
        return
    dst = _open_geotiff(gdal, out, update=True)
    try:
        band = dst.GetRasterBand(1)
        fill = band.GetNoDataValue()
        w, h = dst.RasterXSize, dst.RasterYSize
        block = (budget // _MASK_BAND_SHARE) if budget else 0
        groups, widest = _unnamed_groups(gdal, sources, w, block)
        rows = max(1, min(h, block // widest)) if block else h
        for row, n in _bands_of_rows(h, rows):
            mask = np.zeros((n, w), dtype=bool)
            for ds, keep in groups:
                sy = ds.RasterYSize / h
                yoff, ysize = int(round(row * sy)), max(1, int(round(n * sy)))
                ysize = min(ysize, ds.RasterYSize - yoff)
                arr = _read_bands(
                    ds, 0, yoff, ds.RasterXSize, ysize, w, n, [b for b, _ in keep]
                )
                nds = np.array([nd for _, nd in keep], dtype="float64")
                nan = np.isnan(nds)
                if (~nan).any():
                    mask |= (arr[~nan] == nds[~nan][:, None, None]).any(axis=0)
                if nan.any():
                    mask |= np.isnan(arr[nan]).any(axis=0)
                arr = None
            if mask.any():
                data = band.ReadAsArray(0, row, w, n)
                data[mask] = fill
                if band.WriteArray(data, 0, row) != 0:
                    raise DataError(
                        gdal.GetLastErrorMsg() or "the NoData mask could not be written"
                    )
        band.FlushCache()
    finally:
        dst = None
        sources = groups = None


def _carry_output_mask(
    gdal, block, tokens, src: str, out: str, prefix: str, shown, budget: int
) -> None:
    """The mask a warp carries onto its output (``_carry_mask``): a reprojection's, and a command's that reprojects. A
    command that reprojects keeps the footprint, as gbx_rst_transformcrs does: GDAL fills what no source pixel reaches
    with 0, a value the tile never held. A command that ends on a window around an observer (a viewshed with
    --max-distance) cuts the mask to that window; one that changes the grid after the window has no mask on its grid,
    and keeps no footprint."""
    if block.alg == "raster reproject":
        _carry_mask(gdal, tokens, src, out, prefix, shown, budget=budget)
        return
    if block.alg != command_mod.PIPELINE_ALG or argv_mod.window_mask(tokens) == "skip":
        return
    if any(st[0] == "reproject" for st in command_mod.steps_of(tokens)[1:-1]):
        _carry_mask(
            gdal,
            tokens,
            src,
            out,
            prefix,
            shown,
            command_mod.PIPELINE_ALG,
            window=argv_mod.window_mask(tokens) == "cut",
            budget=budget,
        )


def _warps(alg: str, tokens) -> bool:
    """Whether the call warps its input: a reprojection, or a command with a reproject step."""
    if alg == "raster reproject":
        return True
    return alg == command_mod.PIPELINE_ALG and any(
        st[0] == "reproject" for st in command_mod.steps_of(tokens)[1:-1]
    )


# The sampled read that tells a mask from a band of values (``_is_mask``): a decimated read, from the overviews where the
# file has them, of at most this many pixels a side.
_ALPHA_SAMPLE_PX = 512
# The opaque value of an alpha mask, by band type: a mask holds only 0 and this.
_ALPHA_FULL = {"Byte": 255, "UInt16": 65535}


def _is_mask(gdal, band) -> bool:
    """Whether a band declared alpha is a mask: it holds only 0 (transparent) and the type's full value (opaque), as an
    alpha band GDAL derives a mask from does. A band of other values (NAIP's near-infrared, declared alpha by its files, or
    a soft edge's partial alpha) is data. Read once, decimated (``_ALPHA_SAMPLE_PX``).
    """
    import numpy as np

    full = _ALPHA_FULL.get(gdal.GetDataTypeName(band.DataType))
    if full is None:
        return False
    w, h = band.XSize, band.YSize
    vals = band.ReadAsArray(
        buf_xsize=min(w, _ALPHA_SAMPLE_PX), buf_ysize=min(h, _ALPHA_SAMPLE_PX)
    )
    if vals is None:
        raise DataError(gdal.GetLastErrorMsg() or "the alpha band could not be read")
    return bool(np.isin(vals, (0, full)).all())


def _alpha_as_data(gdal, fn, tokens, names, props, prefix: str, shown):
    """``(tokens, names, bands)``: a warp reads each band the input declares alpha and that holds values, not a mask, as a
    band of values, as gbx_rst_align_to does; `bands` are those bands (1-based), declared alpha again on the output
    (``_alpha_again``).

    GDAL's warp takes a band declared alpha as the mask of the others and writes the full value wherever a pixel is valid.
    A NAIP file declares its near-infrared band alpha, so a resampled NAIP tile lost its near-infrared. An alpha band that
    holds only 0 and the full value (``_is_mask``) is a mask, and GDAL's warp keeps using it as one: the colour of a
    transparent pixel stays out of its neighbours'. Any other band declared alpha is read through a VRT that relabels it
    (no pixel is copied, and the source's overviews stay in reach); the tile's bytes are never opened writable. The input
    is opened only when its header declares an alpha band.
    """
    if not _warps(fn.gdal.alg, tokens) or not props[0].alpha_bands:
        return tokens, names, []
    src = names[0]
    ds = (
        _open_geotiff(gdal, src)
        if src.startswith(prefix)
        else _open_source(gdal, fn.sql_name, src, virtual_drivers())
    )
    try:
        bands = [
            b for b in props[0].alpha_bands if not _is_mask(gdal, ds.GetRasterBand(b))
        ]
        if not bands:
            return tokens, names, []
        vrt = f"{prefix}/alpha_as_data.vrt"
        relabelled = gdal.Translate(vrt, ds, format="VRT")
        if relabelled is None:
            raise DataError(
                gdal.GetLastErrorMsg() or f"{fn.sql_name}: the input could not be read"
            )
        for b in bands:
            relabelled.GetRasterBand(b).SetColorInterpretation(gdal.GCI_Undefined)
        relabelled = None
    finally:
        ds = None
    shown[vrt] = shown.get(src, "<input>")
    swapped, at_input = [], False
    for t in tokens:
        if t == f"--input={src}":
            swapped.append(f"--input={vrt}")
            at_input = True
        elif at_input and t.startswith("--input-format="):
            swapped.append("--input-format=VRT")
            at_input = False
        else:
            swapped.append(t)
    return swapped, [vrt] + list(names[1:]), bands


def _alpha_again(gdal, out: str, bands, count: int) -> None:
    """Declare `bands` of the warp's output alpha again, as its input declared them (``_alpha_as_data``), when the output
    has the input's `count` of bands (a command that selects bands has another layout, and keeps what it wrote).
    """
    if not bands:
        return
    ds = gdal.OpenEx(out, gdal.OF_RASTER | gdal.OF_UPDATE, allowed_drivers=["GTiff"])
    if ds is None:
        return
    try:
        if ds.RasterCount != count:
            return
        for b in bands:
            ds.GetRasterBand(b).SetColorInterpretation(gdal.GCI_AlphaBand)
    finally:
        ds = None


def run(
    fn,
    rasters: Sequence[bytes],
    values: Mapping,
    section=None,
    src_sizes=None,
    cap: Optional[int] = None,
) -> Optional[Result]:
    """One call of `fn`'s spec over `rasters` (raster bytes: GeoTIFF, or another driver GeoBrix reads, translated
    first) with `values` (param -> value): its Result, or
    None for a NULL result. Raises ParamError for a value the function refuses. `section` is the allowlist
    (default the manifest's `gdal` section). `src_sizes` is one ``(width, height)`` or None per raster: the
    window's own size where the raster is a decimated read of it, which a size taken from a factor is a share of.
    `cap` is the decoded size each input and the whole call (inputs and estimated output) may hold, in place of this
    compute's read cap and budget (a Unity Catalog function's, ``engine.uc``); over it the Result has ``over_cap``.
    """
    apply_driver_policy()
    block = fn.gdal
    prefix = f"{PREFIX}/{uuid.uuid4().hex}"
    names = _input_names(rasters, prefix)
    on_path = any(isinstance(r, PathSource) for r in rasters)
    out, scratch = _output_name(block, prefix)
    placeholders = (
        ["<input>"]
        if block.inputs[0][1] == "raster"
        else [f"<input{i}>" for i in range(len(rasters))]
    )
    shown = {**dict(zip(names, placeholders)), out: "<output>"}
    command = None
    # a virtual tile's file is read by GDAL by its path (and what it names): under the network barrier for it
    files = [r.path for r in rasters if isinstance(r, PathSource)]
    with _gdal_policy.network_scope(*files), engine_settings(), _gdal_status() as gdal:
        try:
            sources, drivers, props = _stage(
                gdal, fn, rasters, names, prefix, shown, section, src_sizes
            )
            sizes = _held_sizes(rasters, props)
            read_cap = _judge_read_cap(fn, sizes, cap)
            decoded = sum(sizes)
            budget = decoded_budget() if cap is None else cap
            # the texts of the call's text arguments (a color table) are files of their own under the prefix
            texts = argv_mod.text_values(fn, values)
            text_names = [f"{prefix}/arg_{k}.txt" for k in range(len(texts))]
            for k, (name, text) in enumerate(zip(text_names, texts)):
                gdal.FileFromMemBuffer(name, text.encode("utf-8"))
                shown[name] = f"<text{k}>"
            tokens = argv_mod.build(
                fn, values, props, names, out, section, texts=text_names
            )
            if tokens is None:
                return None
            tokens = _path_input_format(gdal, tokens, names[0], on_path)
            command = _shown(" ".join([block.alg] + tokens), shown)
            fmt = next(
                t.split("=", 1)[1] for t in tokens if t.startswith("--output-format=")
            )
            if fmt != output_format(block):
                raise ParamError(
                    f"{fn.sql_name}: the engine does not write {fmt} for a {block.out_kind} output"
                )
            data = argv_mod.data_bound(fn, values)

            def refused(msg):
                return (DataError if data else ParamError)(f"{fn.sql_name}: {msg}")

            # A tile that is already in the CRS the row asks for comes back as its own bytes, before the budget is judged
            # (nothing is decoded or written) and before a translation. A tile read in another driver is judged after it
            # is translated: the bytes returned are the GeoTIFF's.
            if 0 not in sources and _keeps_input(gdal, fn, tokens, names[0]):
                return Result(_read(gdal, names[0]), None, command)
            held, streamed = _judge_budget(
                gdal,
                fn,
                tokens,
                props,
                names,
                sources,
                drivers,
                decoded,
                budget,
                read_cap,
                sum(len(r) for r in rasters if not isinstance(r, PathSource)),
            )
            work = prefix
            if streamed:
                # a warp over the budget: GDAL writes the output, and the engine the mask's work files, on local disk,
                # so memory holds GDAL's block cache and a band of rows, not the rasters
                scratch = work = _local_scratch()
                tokens, out = _output_in(work, tokens, out, shown)
            if block.out_kind == "json":
                # a JSON row describes the tile as it is: in its own driver, not translated (a container has no band
                # to translate)
                tokens = _describe_in_place(gdal, tokens, names, sources, drivers)
                command = _shown(" ".join([block.alg] + tokens), shown)
                _drop_stored_statistics(
                    gdal, [sources.get(i, names[i]) for i in range(len(names))]
                )
            else:
                for i, src in sources.items():
                    _to_gtiff(gdal, fn.sql_name, src, names[i], drivers)
            if 0 in sources and _keeps_input(gdal, fn, tokens, names[0]):
                return Result(_read(gdal, names[0]), None, command)
            _prepare_input(gdal, fn, tokens, props, names, prefix, shown)
            tokens, names, alpha_bands = _alpha_as_data(
                gdal, fn, tokens, names, props, prefix, shown
            )
            tokens, command = _place_observer(
                gdal,
                fn,
                values,
                tokens,
                names[0],
                command,
                shown,
                on_path,
            )
            if block.out_kind == "json":
                text = _execute(
                    gdal,
                    block.alg,
                    tokens,
                    shown,
                    refused,
                    lambda alg: str(alg["output-string"]),
                )
                return Result(None, None, command, text=_shown(text, shown))
            if block.out_kind == "features" and block.out_stream:
                _execute(gdal, block.alg, tokens, shown, refused)
                stream = FeatureStream(gdal, out, scratch, block.out_fields)
                scratch = None  # the stream removes it
                return Result(
                    None,
                    None,
                    command,
                    features=stream,
                    srid=props[0].srid,
                    crs_without_code=props[0].crs_without_code,
                )
            if block.out_kind == "features":
                feats = _execute(
                    gdal,
                    block.alg,
                    tokens,
                    shown,
                    refused,
                    lambda alg: _features(
                        gdal,
                        alg,
                        block.out_fields,
                        argv_mod.level_snapper(fn, values),
                    ),
                )
                return Result(
                    None,
                    None,
                    command,
                    features=feats,
                    srid=props[0].srid,
                    crs_without_code=props[0].crs_without_code,
                )
            alpha = (
                _alpha_of(gdal, names[0]) if block.alg == "raster fill-nodata" else None
            )
            if alpha is not None:
                # the tile's alpha band is its mask: it is never filled as a band of values
                _fill_under_alpha(
                    gdal,
                    block.alg,
                    tokens,
                    names[0],
                    out,
                    prefix,
                    shown,
                    refused,
                    alpha,
                )
                return Result(_read(gdal, out), None, command)
            with _streaming_cache(on_path or streamed, budget, held):
                _execute(gdal, block.alg, tokens, shown, refused, strict=on_path)
                _carry_output_mask(
                    gdal, block, tokens, names[0], out, work, shown, budget
                )
                _mask_unnamed(gdal, fn, tokens, names, props, out, budget)
            _alpha_again(gdal, out, alpha_bands, props[0].bands)
            if block.per_band and props[0].bands > 1:
                _fill_bands(
                    gdal,
                    block.alg,
                    tokens,
                    names[0],
                    out,
                    prefix,
                    shown,
                    refused,
                    props[0].bands,
                )
            if block.alg == "raster fill-nodata":
                _unmask_filled(
                    gdal, block.alg, tokens, names[0], out, prefix, shown, refused
                )
            if block.alg == "raster aspect" and "--zero-for-flat" in tokens:
                _remask_zero_for_flat(gdal, names[0], out)
            return Result(_read(gdal, out), None, command)
        except DataError as exc:
            return Result(
                None,
                _shown(str(exc), shown),
                command,
                over_cap=isinstance(exc, OverCap),
            )
        finally:
            _cleanup(gdal, prefix, scratch)

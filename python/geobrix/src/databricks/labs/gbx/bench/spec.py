"""Benchmark function registry.

Each FnSpec binds a pyrx function to: its SQL name, category, supported timing
modes, default args, and two call adapters:
  core_fn(ds, args) -> Any           # pure-core: rasterio DatasetReader in
  col_fn(tile_col, args) -> Column   # spark-path: build a Spark Column

Only standard ds-in functions live here for the representative set. Special-
shaped functions (rasterize_geom, aggregators, multi-output tiling) get their
own adapters in a later task and are added with the appropriate `modes`.
"""

from __future__ import annotations

import functools
import json
import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Callable, Dict, List, Optional

import shapely.geometry
import shapely.wkb
from pyspark.sql import functions as F

from databricks.labs.gbx.pygx import functions as pgx
from databricks.labs.gbx.pyrx import functions as prx
from databricks.labs.gbx.pyrx.core import accessors
from databricks.labs.gbx.pyrx.core import agg as agg_core
from databricks.labs.gbx.pyrx.core import analysis as analysis_core
from databricks.labs.gbx.pyrx.core import (
    binning,
    chm,
    coords,
    derivedband,
    edit,
    features,
    focal,
    gridagg,
    h3fit,
    ops,
    stretch,
    terrain,
    tessellate,
    tileparent,
    tiling,
    tin,
    warp,
    xyz,
)
from databricks.labs.gbx.pyrx.core.compression import source_profile
from databricks.labs.gbx.pyvx import functions as pyvx
from databricks.labs.gbx.rasterx import functions as rx
from databricks.labs.gbx.vectorx import functions as vx


def _engine_core(sql_name: str, values) -> Callable:
    """The pure-core body of an engine-only row: the GDAL spec engine on the open dataset's GeoTIFF bytes,
    returning the result raster's bytes (what ``col_fn`` runs, minus Spark). Raises the engine's reason when
    it has no raster. `values` is a dict, or a function of the open dataset that gives one (an argument that
    depends on the tile, such as a point at its centre)."""

    def _core(ds):
        from databricks.labs.gbx import manifest
        from databricks.labs.gbx.engine import run

        res = run.run(
            manifest.load().functions[sql_name],
            [prx._dataset_to_gtiff_bytes(ds)],
            dict(values(ds) if callable(values) else values),
        )
        if res.raster is None:
            raise RuntimeError(res.error)
        return res.raster

    return _core


def _engine_features(sql_name: str, values: dict) -> Callable:
    """The pure-core body of an engine row that returns features: the GDAL spec engine on the open dataset's GeoTIFF
    bytes, returning ``[{"geom_wkb": ..., <field>: ...}]``. Raises the engine's reason when GDAL fails.
    """

    def _core(ds):
        from databricks.labs.gbx import manifest
        from databricks.labs.gbx.engine import l3, run

        fn = manifest.load().functions[sql_name]
        res = run.run(fn, [prx._dataset_to_gtiff_bytes(ds)], dict(values))
        if res.error is not None:
            raise RuntimeError(res.error)
        return l3._value(fn, res)

    return _core


def _engine_json(sql_name: str, values: dict) -> Callable:
    """The pure-core body of an engine row that returns JSON: the GDAL spec engine on the open dataset's GeoTIFF bytes,
    returning GDAL's text. Raises the engine's reason when GDAL fails."""

    def _core(ds):
        from databricks.labs.gbx import manifest
        from databricks.labs.gbx.engine import run

        res = run.run(
            manifest.load().functions[sql_name],
            [prx._dataset_to_gtiff_bytes(ds)],
            dict(values),
        )
        if res.error is not None:
            raise RuntimeError(res.error)
        return res.text

    return _core


# Fixed 3x3 normalised mean kernel for rst_convolve. Hardcoded identically here
# (Python core_fn + col_fn) and in the Scala BenchDispatch case so the two engines
# convolve with the same coefficients; the bench args carry only `kernel_size` for
# documentation (a 2-D kernel cannot ride the stringly-typed Scala args map).
_CONVOLVE_KERNEL = [[1.0 / 9.0] * 3 for _ in range(3)]

# --- Complex-arg constants (geometry / expression / band-map / func) -
# Each of these rides identically through the pyrx core_fn, the pyrx col_fn, AND
# the Scala BenchDispatch case (same as the convolve kernel) — a stringly-typed
# bench args map cannot carry a band-map, an expression's variable bindings, or a
# Python pixel-function body, so they are hardcoded in both engines.

# rst_index: the generic dispatcher needs a formula name + a band-map wiring the
# formula's named bands to 1-based indices. "ndvi" needs red+nir, both present in
# the 2-band corpus. Hardcoded identically here and in the Scala case.
_INDEX_NAME = "ndvi"
_INDEX_BAND_MAP = {"red": 1, "nir": 2}

# rst_mapalgebra: band 1 of the (single) input binds to A; "A*2" is CRS- and
# band-count-independent. The GDAL engine's muparser reads it.
_MAPALGEBRA_EXPR = "A*2"

# rst_derivedband: a GDAL VRT Python pixel-function body. Both engines exec this
# exact source in-process and fill out_ar in place, so the algorithm is identical
# (not merely analogous). A trivial per-pixel mean of all input bands.
_DERIVEDBAND_FUNC_NAME = "mean_bands"
_DERIVEDBAND_PYFUNC = (
    "import numpy as np\n"
    "def mean_bands(in_ar, out_ar, xoff, yoff, xsize, ysize,\n"
    "               raster_xsize, raster_ysize, buf_radius, gt, **kwargs):\n"
    "    stack = np.array(in_ar, dtype='float64')\n"
    "    out_ar[:] = stack.mean(axis=0)\n"
)

# rst_clip (timing-only): clip needs a geometry. No single literal geometry can
# intersect every tile across the multi-CRS corpus (EPSG:4326 degrees, 3857 /
# 32618 / 27700 metres), so clip is timing-only and never compared. A FIXED box
# (e.g. box(-500,-500,500,500)) is out-of-extent for a UTM (EPSG:32618) tile and
# makes rasterio.mask raise "Input shapes do not overlap raster." Instead the
# core_fn derives the cutline per-tile from ``ds.bounds`` (shrunk 50% about the
# tile center, in the tile's own CRS) so every tile gets an in-extent clip. The
# col_fn (spark-path) is mode-filtered out (clip is pure-core-only), so the
# static WKB below is unused at runtime and kept only for the col_fn signature.
_CLIP_GEOM_WKB = shapely.geometry.box(-500.0, -500.0, 500.0, 500.0).wkb


def _shrunk_bounds_box_wkb(ds) -> bytes:
    """WKB of the tile's bounds box shrunk 50% about its center, in the tile CRS.

    Guarantees an in-extent cutline for ``rst_clip`` timing on every corpus CRS.
    """
    left, bottom, right, top = ds.bounds
    cx, cy = (left + right) / 2.0, (bottom + top) / 2.0
    hw, hh = (right - left) / 4.0, (top - bottom) / 4.0
    return shapely.geometry.box(cx - hw, cy - hh, cx + hw, cy + hh).wkb


def _tile_center_xy(ds) -> tuple:
    """World (x, y) of the tile center in the tile's own CRS (in-extent observer)."""
    left, bottom, right, top = ds.bounds
    return ((left + right) / 2.0, (bottom + top) / 2.0)


# rst_sample (timing-only): sample needs a POINT in-extent for the tile. No single
# world point is in-extent across the multi-CRS corpus, so sample is timing-only
# and never compared. (0, 0) is a valid POINT for the timing call (out-of-extent
# points return null, which is fine for timing).
_SAMPLE_POINT_WKB = shapely.geometry.Point(0.0, 0.0).wkb

# rst_viewshed (timing-only): needs an observer point; like sample, no single
# world point is in-extent across the multi-CRS corpus, and a fixed (0, 0)
# observer falls outside the UTM/3857 tile x/y ranges. The core_fn derives the
# observer from the tile center (``ds.bounds``) so it is in-extent on every CRS.
# (The observer is what keeps it timing-only.) The col_fn is
# mode-filtered out (viewshed is pure-core-only), so the static WKB below is
# unused at runtime and kept only for the col_fn signature.
_VIEWSHED_OBSERVER_WKB = shapely.geometry.Point(0.0, 0.0).wkb

# rst_color_relief (timing-only): the color table is a text argument, a gdaldem ramp. It has no heavyweight level. The
# runner does not invoke color_relief's core_fn for fingerprinting (it is fingerprint=False).
_COLOR_RAMP_TEXT = "nv 0 0 0\n0% 0 0 255\n50% 0 255 0\n100% 255 0 0\n"


def _synthetic_rgb_tile(ds) -> bytes:
    """Generate a synthetic 3-band RGB GTiff tile matching the input tile's grid.

    Used for benchmarking rst_land_cover, which requires >=3 bands. Creates a
    deterministic RGB (uint8) tile with the same geotransform and bounds as the
    input dataset, suitable for land-cover classification testing.
    """
    import numpy as np
    from rasterio.io import MemoryFile

    # Create deterministic synthetic RGB data: H x W x 3
    h, w = ds.height, ds.width
    # Seed RNG with tile bounds for reproducibility
    seed = hash((int(ds.bounds.left), int(ds.bounds.bottom))) % (2**31)
    rng = np.random.RandomState(seed)
    rgb = (rng.rand(h, w, 3) * 255).astype(np.uint8)

    # Build a 3-band GTiff with the input tile's geotransform and CRS
    profile = source_profile(ds.profile, unless_jpeg=True)
    profile.update(driver="GTiff", count=3, dtype="uint8")
    with MemoryFile() as mf:
        with mf.open(**profile) as dst:
            for i in range(3):
                dst.write(rgb[:, :, i], i + 1)
        return mf.read()


def _land_cover_classify_bytes(ds, method, n_clusters, smooth) -> bytes:
    """Classify an open rasterio DatasetReader into land-cover labels (bytes).

    The core_fn for rst_land_cover: reads the tile, transposes to HxWxbands,
    calls land_cover.classify, and emits the int32 label raster as GTiff bytes.
    """
    from databricks.labs.gbx.pyrx.core import land_cover as land_cover_core
    from databricks.labs.gbx.pyrx.core._nodata import emit

    arr = ds.read().transpose(1, 2, 0)  # (bands,H,W) -> HxWxbands
    labels, _names = land_cover_core.classify(
        arr, method=str(method), n_clusters=int(n_clusters), smooth=int(smooth)
    )
    return emit(ds, labels, -1, labels == -1, "int32")


def _ds_to_gtiff_bytes(ds) -> bytes:
    """Re-serialize an open rasterio DatasetReader to GTiff bytes.

    The core functions that take raster *bytes* (``frombands``, ``merge``, ...) get them here, but the
    bench runner hands core_fn an already-open ``DatasetReader``. Round-trip the open
    dataset through an in-memory GTiff so the call gets the bytes it expects,
    byte-for-byte the same grid the column path sees.
    """
    from rasterio.io import MemoryFile

    profile = source_profile(ds.profile, unless_jpeg=True)
    profile.update(driver="GTiff")
    with MemoryFile() as mf:
        with mf.open(**profile) as dst:
            dst.write(ds.read())
        return mf.read()


def _tile_extent_size_srid(ds) -> tuple:
    """(xmin, ymin, xmax, ymax, width_px, height_px, srid) from an open tile.

    The geometry-input constructors (rst_rasterize / rst_gridfrompoints /
    rst_dtmfromgeoms) burn/interpolate into a NEW raster whose extent, size, and
    CRS must match the tile the geometry was derived from so the output grid
    aligns on every corpus CRS (the heavy tier reads the SAME extent from the same
    tile, so the two grids are pixel-comparable). ``srid`` falls back to 0 when the
    tile carries no EPSG (none of the corpus tiles do, but stay defensive).
    """
    from databricks.labs.gbx.core.crs import authority_srid_of

    left, bottom, right, top = ds.bounds
    epsg = authority_srid_of(ds.crs)
    return (
        float(left),
        float(bottom),
        float(right),
        float(top),
        int(ds.width),
        int(ds.height),
        int(epsg) if epsg is not None else 0,
    )


@dataclass(frozen=True)
class FnSpec:
    name: str
    sql_name: str
    category: str
    modes: tuple
    args: dict = field(default_factory=dict)
    min_bands: int = 1
    core_fn: Callable = None  # (ds, args) -> Any
    col_fn: Callable = None  # (tile_col, args) -> Column
    core: bool = False  # in the fast "core" benchmark set
    fingerprint: bool = (
        True  # emit a comparable output fingerprint; False = timing-only
    )
    # What the runners feed the core_fn / heavy dispatch for this function:
    #   "tile"  (default): the opened raster -- rasterio DatasetReader (pyrx) /
    #            GDAL Dataset (heavy). Preserves every pre-existing function.
    #   "bytes": the corpus tile's RAW BYTES -- core_fn(raster_bytes, args);
    #            the heavy dispatch opens the bytes itself (vsimem). Used by the
    #            reader/constructor fns whose input is content, not an open ds
    #            (rst_tryopen, rst_fromcontent).
    #   "path":  the corpus tile's FILE PATH -- core_fn(path, args); the heavy
    #            dispatch opens the path itself (rst_fromfile). pure-core only,
    #            since the spark-path tile DataFrame carries no path column.
    #   "geometry": the opened raster tile PLUS the tile's geometry set from the
    #            geometry corpus -- core_fn(ds, args, geom) where ``geom`` is the
    #            tile's ``manifest.GeometrySet`` (boxes/points/zpoints as WKB +
    #            burn values, in the tile CRS). Used by geometry-input functions
    #            (rst_clip / rst_rasterize / rst_dtmfromgeoms) and geometry
    #            aggregators. Geometry is in-extent for the tile and identical
    #            across both engines (write-once-read-both via geometry.json).
    input_kind: str = "tile"
    # How the runner fingerprints this function's output. The default ``"auto"``
    # preserves every pre-existing function: the runner inspects the output value
    # (bytes -> raster, list-of-bytes -> raster_collection, list-of-scalars ->
    # scalar_list, else scalar). Functions whose output shape the auto-detector
    # cannot classify declare an explicit kind:
    #   "dggs_grid":  a discrete-global-grid output (the bucket-B grid fns). The
    #                 core_fn returns a per-band list of cell records
    #                 (``gridagg.raster_to_grid``) or, for tessellation, a single
    #                 band wrapping ``[(cellid, bytes)]`` -- a list-of-lists that
    #                 the auto-detector would mis-read as a scalar_list. The runner
    #                 routes it through ``fingerprint_dggs_grid``.
    #   "vector":     a vector-feature output (the bucket-B vector fns) routed
    #                 through ``fingerprint_vector``.
    #   "collection": force the raster_collection fingerprint.
    # Honored only by the pure-core fingerprint pass (the spark-path mode never
    # fingerprints its output).
    fingerprint_kind: str = "auto"
    # Optional per-function relative tolerance for the fingerprint comparison.
    # ``None`` (default) means use the comparator's global ``REL_TOL``. A function
    # whose two engines run genuinely different algorithms with a small, inherent
    # numeric spread (e.g. rst_contour: GDAL's contour generator vs the lightweight
    # marching-squares segmentation differ ~1.5% on segment measures/attrs) sets a
    # looser per-fn tol so the comparator does not flag that inherent spread as a
    # divergence -- WITHOUT loosening the strict global tol for every other function.
    rel_tol: float | None = None
    # Repo-relative file paths whose CONTENT defines this function's heavy+light
    # behavior (the pyrx core module(s) the core_fn calls, plus the heavy Scala
    # RST_<Name> expression and any shared heavy helper it delegates to). This
    # powers change-aware benchmarking: a changed file -> the set of functions to
    # re-bench. Deliberately EXCLUDES the bench harness (this file, BenchDispatch)
    # so editing the registry does not mark every function stale.
    sources: tuple = ()
    # Route this function's pure-core sweep to the Great-Britain-overlapping corpus
    # tile (``TileEntry.role == "bng_gb"``) instead of the ordinary sweep tiles.
    # The BNG raster->grid / tessellate functions reproject the tile to EPSG:27700
    # internally and drop out-of-GB pixels, so on the NYC-ish sweep tiles they bin
    # an EMPTY grid (a vacuous both-empty cross-tier match). Set on those fns so
    # they bench REAL cells; every other fn leaves it False and skips the GB tile,
    # keeping its tile selection unchanged.
    gb_tile: bool = False
    # This function's LIGHTWEIGHT implementation is a Python UDTF (a table-valued
    # function), NOT a scalar Column. The pyrx ``prx.<fn>(...)`` wrapper for a UDTF
    # deliberately RAISES ``NotImplementedError`` (with a LATERAL hint) because a
    # UDTF cannot be expressed as a scalar column -- it must be invoked as a SQL
    # ``LATERAL`` table function against a registered name (``gbx_<fn>``). The
    # spark-path runner branches on this flag: udtf=True fns time
    # ``SELECT ... FROM <df> [AS t], LATERAL <sql_name>(t.tile, <scalar args>) ...``
    # (the realistic distributed per-tile cost) instead of the scalar
    # ``.select(col_fn(...))`` path (which would raise). The col_fn is left as the
    # NotImplementedError-raising wrapper for the FnSpec contract; the udtf branch
    # never calls it. The scalar args ride from ``args`` in signature order (all the
    # grid-family UDTFs take numeric scalars only: resolution / width / height /
    # overlap / min_z / max_z), passed as SQL literals after ``t.tile``.
    # The raster-to-grid reducers have no JVM form any more: the light UDTF is the only one.
    udtf: bool = False
    # Optional explicit disposition for a scalar accessor on a virtual input:
    # "deferred" (header-only) or "materialized" (reads pixels). None => derive
    # from the pixel-reading allowlist below. Ignored for tile-returning ops
    # (their disposition is sampled from the output tile at run time).
    virtual_disposition: Optional[str] = None
    # Optional geometry set name for functions that operate on scalar geometry
    # input (VectorX ST functions). When set, the bench uses geom_corpus.sets[geometry_set]
    # for that function's geometry input. When None, uses the default srid/source_tile
    # matching behavior (so raster geometry aggregators that reuse srid_4326/srid_27700
    # are UNAFFECTED).
    geometry_set: Optional[str] = None
    # A second bench case of a registered function, run with non-default args (e.g.
    # rst_h3_tessellate_centroid times rst_h3_tessellate in centroid mode). ``name``
    # is then a case id, not a function: ``variant_of`` names the registered
    # function, and coverage checks count the case under it. None for the
    # function's own entry.
    variant_of: Optional[str] = None
    # False when the function has no JVM form left (its heavyweight companion is deleted and
    # BenchDispatch no longer knows the name): the heavyweight run skips it and only the
    # lightweight run times it.
    heavy: bool = True


_BOTH = ("pure-core", "spark-path")

# Accessors that MUST read pixels (statistics over pixel values); everything
# else in the accessor category reads only the header/metadata via open_header.
# Verified against pyrx: these route through pixel-reading UDFs, the rest through
# _header_accessor_udf (open_header, no pixel I/O).
_PIXEL_READING_ACCESSORS = frozenset(
    {
        "rst_avg",
        "rst_min",
        "rst_max",
        "rst_median",
        "rst_pixelcount",
        "rst_summary",
        "rst_histogram",
        # rst_isempty scans every band's valid-pixel values (accessors.isempty ->
        # _valid_values per band) to decide all-NoData, so it reads pixels and
        # materializes on a virtual tile -- NOT a header-only accessor.
        "rst_isempty",
    }
)


def accessor_disposition(name: str, fs: "FnSpec | None" = None) -> str:
    """Disposition of a scalar accessor on a virtual input tile."""
    if fs is not None and fs.virtual_disposition is not None:
        return fs.virtual_disposition
    return "materialized" if name in _PIXEL_READING_ACCESSORS else "deferred"


# --- source-path groups (DRY) ----------------------------------------------
# Editing the registry must NOT re-bench everything, so the harness files
# (spec.py / BenchDispatch.scala) are never listed. Each tuple is the set of
# repo-relative files whose content defines a function's heavy+light behavior.
_PYRX = "python/geobrix/src/databricks/labs/gbx/pyrx/core/"
_HEAVY = "src/main/scala/com/databricks/labs/gbx/rasterx/expressions/"
_OPS = "src/main/scala/com/databricks/labs/gbx/rasterx/operations/"
_GDAL = "src/main/scala/com/databricks/labs/gbx/rasterx/gdal/"
_NODATA = _PYRX + "_nodata.py"
# tile (de)serialization — the reader/constructor fns (fromcontent/fromfile)
# have no dedicated core module; their behavior is the _serde tile round-trip.
_PYRX_SERDE = "python/geobrix/src/databricks/labs/gbx/pyrx/_serde.py"

# pyrx core module + shared _nodata, by module (added to per-function sources
# together with that function's heavy Scala expression / helpers).
_ACCESSORS_LIGHT = (_PYRX + "accessors.py", _NODATA)
# the GDAL spec engine: the light form of every function with a `gdal` block (terrain, band math, warps)
_ENGINE_LIGHT = (
    "python/geobrix/src/databricks/labs/gbx/engine/run.py",
    "python/geobrix/src/databricks/labs/gbx/engine/argv.py",
)
_EDIT_LIGHT = (_PYRX + "edit.py", _NODATA)
_FOCAL_LIGHT = (_PYRX + "focal.py", _NODATA)
_FEATURES_LIGHT = (_PYRX + "features.py", _NODATA)
# TIN / IDW constructors (gridfrompoints -> idw_grid, dtmfromgeoms ->
# delaunay_dtm) live in core/tin.py; it does NOT import _nodata (grep-confirmed).
_TIN_LIGHT = (_PYRX + "tin.py",)
# these core modules do NOT import _nodata (grep-confirmed)
_WARP_LIGHT = (_PYRX + "warp.py",)
_COORDS_LIGHT = (_PYRX + "coords.py",)
_TILING_LIGHT = (_PYRX + "tiling.py",)
_XYZ_LIGHT = (_PYRX + "xyz.py",)
_TERRAIN_LIGHT = (_PYRX + "terrain.py", _PYRX + "xyz.py")
_OPS_LIGHT = (_PYRX + "ops.py",)
_ANALYSIS_LIGHT = (_PYRX + "analysis.py",)
_STRETCH_LIGHT = (_PYRX + "stretch.py", _NODATA)
_DERIVEDBAND_LIGHT = (_PYRX + "derivedband.py",)
# multi-tile reducers (bucket C, group C3) live in core/agg.py; it does NOT
# import _nodata (grep-confirmed).
_AGG_LIGHT = (_PYRX + "agg.py",)
# bucket B, group B-grid (DGGS). raster->grid lives in core/gridagg.py; H3
# tessellation in core/tessellate.py (which delegates the per-cell clip to
# core/edit.py). The GridX index helpers of the H3 and quadbin cells are
# gridx/grid/{H3,Quadbin}.scala.
# Neither light module imports _nodata (grep-confirmed).
_GRIDX = "src/main/scala/com/databricks/labs/gbx/gridx/grid/"
_GRIDAGG_LIGHT = (_PYRX + "gridagg.py",)
# BNG raster->grid / rasterize / tessellate additionally route cell math through
# pygx._bng (the single source of truth), so the BNG bench sources add it.
_PYGX = "python/geobrix/src/databricks/labs/gbx/pygx/"
_BNG_LIB = _PYGX + "_bng.py"
_QUADBIN_LIB = _PYGX + "_quadbin.py"
_TESSELLATE_LIGHT = (_PYRX + "tessellate.py", _PYRX + "edit.py")
# H3 rasterize aggregator (cellid,value rows -> one tile, pixel-centroid burn).
# Light burn math + gridspec port live in core/cellraster.py.
_CELLRASTER_LIGHT = (_PYRX + "cellraster.py",)
# LiDAR functions: binning (binpoints/binpoints_agg), isoband, chm.
_BINNING_LIGHT = (_PYRX + "binning.py",)
_CHM_LIGHT = (_PYRX + "chm.py",)

# --- cellfill grouped aggregators (gbx_<grid>_cellfill) source paths ----------
# The four gbx_<grid>_cellfill aggregators share one fill core across tiers:
#   light  -> pygx/_cellfill.py (fill + BINARY encode/decode) + the four UDFs in
#             pygx/functions.py (the h3 hollow-ring adapter _h3_k_loop lives there
#             too; quadbin/bng/custom route through their per-grid k_loop libs).
#   heavy  -> gridx/CellFill.scala (grid-generic fill + array<struct> builder) +
#             gridx/grid/GridSystem.scala (the kLoop contract) + the per-grid
#             {H3,BNG,Custom}_CellFill.scala expression (quadbin has none: light only) + the
#             per-grid GridSystem impl (grid/{H3,Quadbin,BNG,CustomGridSystem}.scala).
_GRIDX_ROOT = "src/main/scala/com/databricks/labs/gbx/gridx/"
_PYGX_FUNCTIONS = _PYGX + "functions.py"
_CELLFILL_CORE_LIGHT = (_PYGX + "_cellfill.py", _PYGX_FUNCTIONS)
_CELLFILL_CORE_HEAVY = (_GRIDX_ROOT + "CellFill.scala", _GRIDX + "GridSystem.scala")
_CUSTOM_LIB = _PYGX + "_custom.py"

# VectorX (pyvx/vectorx) source paths for light and heavy tiers.
_PYVX = "python/geobrix/src/databricks/labs/gbx/pyvx/"
_VECTORX = "src/main/scala/com/databricks/labs/gbx/vectorx/expressions/"
# Light-only CRS, antimeridian, validity, cleaning, and coverage functions.
_PYVX_CRS_LIGHT = (_PYVX + "_crs.py",)
_PYVX_ANTIMERIDIAN_LIGHT = (_PYVX + "_antimeridian.py",)
_PYVX_VALIDITY_LIGHT = (_PYVX + "_validity.py",)
_PYVX_CLEANING_LIGHT = (_PYVX + "_cleaning.py",)
_PYVX_COVERAGE_LIGHT = (_PYVX + "_coverage.py",)
_PYVX_MVT_LIGHT = (_PYVX + "_mvt.py", _PYVX + "_serde.py")
# The TIN functions' conforming mode and shared snap, on both levels.
_TIN_CONFORMING = (
    _PYVX + "_conforming.py",
    _PYVX + "_quadedge.py",
    _PYVX + "_jmath.py",
    "rust/gbxrs/src/tin.rs",  # the same steps in Rust, run where the wheel carries the module
    "rust/gbxrs/src/jmath.rs",
    "src/main/scala/com/databricks/labs/gbx/vectorx/jts/InterpolateElevation.scala",
    "src/main/scala/com/databricks/labs/gbx/vectorx/jts/JTSConformingDelaunayTriangulationBuilder.scala",
)

# --- rst_h3_rasterize_agg: fixed deterministic cell set + EXPLICIT grid --------
# PARITY CONTRACT (must stay byte-for-byte in sync with the Scala BenchDispatch
# h3Aggregate branch -- see BenchDispatch.scala "H3 rasterize aggregate"):
#   1. CELL SET RECIPE: the res-9 H3 cell at (lat, lng) = (40.7128, -74.0060)
#      (NYC), grid-disk'd to k=10 -> 331 cells. The Python `h3` lib and the Scala
#      `com.uber.h3core` lib share the H3 C spec, so latlng_to_cell/geoToH3 +
#      grid_disk/kRing yield the IDENTICAL cell-id set (order-independent). The
#      bench runner ASSERTS this cross-tier sameness is plausible by checking the
#      cell count + the center cell id (test_runner exercises the builder).
#   2. EXPLICIT GRID: derived ONCE via cellraster.compute_gridspec(cells,
#      srid=4326, pixel_size=0.0025, kring_pad=1) and HARDCODED below. Both tiers
#      receive these exact grid constants (NOT auto-derived per tier), so the
#      burn lands on the identical canvas and the masks/fingerprints compare.
# A FIXED pixel_size (0.0025, an exact decimal) is used instead of the auto-
# derived hexagon-edge pixel so the grid constants are unambiguous literals with
# no float-formatting drift between Python and Scala.
_H3RAGG_RES = 9
_H3RAGG_CENTER_LAT = 40.7128
_H3RAGG_CENTER_LNG = -74.0060
_H3RAGG_K = 10
_H3RAGG_SRID = 4326
_H3RAGG_PIXEL_SIZE = 0.0025
_H3RAGG_KRING_PAD = 1
_H3RAGG_MODE = "centroids"
# Hardcoded explicit grid (== compute_gridspec(cells, 4326, 0.0025, kring_pad=1)).
# Mirrored EXACTLY in BenchDispatch.scala. If the recipe above changes, recompute
# (see docs/scripts or just re-run compute_gridspec) and update BOTH files.
_H3RAGG_XMIN = -74.055
_H3RAGG_YMIN = 40.6825
_H3RAGG_XMAX = -73.9575
_H3RAGG_YMAX = 40.7425
_H3RAGG_WIDTH = 39
_H3RAGG_HEIGHT = 24
_H3RAGG_N_CELLS = 331  # grid_disk(center, k=10) count -- a cross-tier sanity check.


def h3_rasterize_cells() -> List[int]:
    """The fixed deterministic H3 cell-id set the bench rasterizes (both tiers).

    The res-9 cell at the fixed NYC lat/lng, grid-disk'd to k=10. Returns signed
    Spark-Long cell ids (h3.str_to_int gives the unsigned 64-bit id; values >
    2^63 wrap negative, which is exactly what the Spark LONG column carries and
    the heavy tier sign-extends back). Deterministic + order-stable (sorted).
    """
    import h3

    center = h3.latlng_to_cell(_H3RAGG_CENTER_LAT, _H3RAGG_CENTER_LNG, _H3RAGG_RES)
    cells = sorted(h3.grid_disk(center, _H3RAGG_K))
    out = []
    for c in cells:
        v = h3.str_to_int(c)
        # Map unsigned 64-bit -> signed Spark Long (two's complement).
        out.append(v - (1 << 64) if v >= (1 << 63) else v)
    return out


# The explicit grid 8-tuple passed identically to both tiers (xmin..height, srid).
_H3RAGG_GRID = (
    _H3RAGG_XMIN,
    _H3RAGG_YMIN,
    _H3RAGG_XMAX,
    _H3RAGG_YMAX,
    _H3RAGG_WIDTH,
    _H3RAGG_HEIGHT,
    _H3RAGG_SRID,
)

# --- rst_quadbin_rasterize_agg: fixed deterministic cell set (PARITY CONTRACT) --
# Must stay byte-for-byte in sync with the Scala BenchDispatch quadbinRagg* block
# (search "rst_quadbin_rasterize_agg: fixed cell set"):
#   CELL SET RECIPE: the zoom-15 quadbin cell at (lat, lng) = (40.7128, -74.0060)
#   (NYC), kRing'd (Chebyshev) to k=3 -> (2*3+1)^2 = 49 cells. The Python `quadbin`
#   lib and the Scala Quadbin share the CARTO spec, so pointToCell + kRing yield
#   the IDENTICAL cell-id set (order-independent). Unlike H3, the quadbin/BNG
#   aggregators AUTO-DERIVE the grid from the cell set (deterministic given the
#   fixed set), so no explicit-grid constants are hardcoded -- the 2-arg overload
#   (cellid, value) is used on both tiers.
_QBRAGG_ZOOM = 15
_QBRAGG_CENTER_LAT = 40.7128
_QBRAGG_CENTER_LNG = -74.0060
_QBRAGG_K = 3
_QBRAGG_SRID = 4326
_QBRAGG_N_CELLS = (2 * _QBRAGG_K + 1) * (2 * _QBRAGG_K + 1)  # 49 (cross-tier check)


def quadbin_rasterize_cells() -> List[int]:
    """The fixed deterministic quadbin cell-id set the bench rasterizes (both tiers).

    The zoom-15 NYC cell, kRing'd to k=3. ``pygx._quadbin`` returns signed Spark
    Longs (the CARTO cell ids already fit the signed 64-bit space at zoom 15), the
    SAME ids the Scala Quadbin.kRing yields. Deterministic + order-stable (sorted).
    """
    from databricks.labs.gbx.pygx import _quadbin as _qb

    center = _qb.point_as_cell(_QBRAGG_CENTER_LNG, _QBRAGG_CENTER_LAT, _QBRAGG_ZOOM)
    return sorted(_qb.k_ring(center, _QBRAGG_K))


# --- rst_bng_rasterize_agg: fixed deterministic cell set (PARITY CONTRACT) ------
# Must stay in sync with the Scala BenchDispatch bngRagg* block (search
# "rst_bng_rasterize_agg: fixed cell set"):
#   CELL SET RECIPE: the res-3 (1km) BNG cell at British National Grid
#   easting/northing (530000, 180000) (central London -- BNG expects EPSG:27700
#   eastings/northings, NOT WGS84 lon/lat), kRing'd to k=3 -> 49 cells. BNG cell
#   ids are OS grid REFERENCE STRINGS (pygx._bng.format of the internal Long id),
#   the SAME string ids the Scala BNG.format emits -- so the aggregator streams a
#   STRING cellid column. BNG is 27700-native (srid forced to 27700); the 2-arg
#   overload auto-derives the 27700 grid from the cell set.
#   resolution 3 == "1km" (BNG.resolutionMap); NEVER metres-as-Int.
_BNGRAGG_RES = 3
_BNGRAGG_EASTING = 530000.0
_BNGRAGG_NORTHING = 180000.0
_BNGRAGG_K = 3
_BNGRAGG_SRID = 27700
_BNGRAGG_N_CELLS = (2 * _BNGRAGG_K + 1) * (2 * _BNGRAGG_K + 1)  # 49 (cross-tier check)


def bng_rasterize_cells() -> List[str]:
    """The fixed deterministic BNG cell-id set the bench rasterizes (both tiers).

    The res-3 (1km) central-London cell, kRing'd to k=3. Returns OS grid REFERENCE
    STRINGS (``pygx._bng.format``), the SAME string ids the Scala BNG.format emits
    and the light ``rst_bng_rasterize_agg`` UDF parses back via ``pygx._bng.parse``.
    Deterministic + order-stable (sorted).
    """
    from databricks.labs.gbx.pygx import _bng

    center = _bng.point_to_cell_id(_BNGRAGG_EASTING, _BNGRAGG_NORTHING, _BNGRAGG_RES)
    return sorted(_bng.format(c) for c in _bng.k_ring(center, _BNGRAGG_K))


# --- rst_custom_rasterize_agg: fixed custom grid + cell set (LIGHTWEIGHT ONLY) -
# The heavyweight BenchDispatch has no custom-grid branch (the grid is a STRUCT
# argument), so this spec times the lightweight tier only (fingerprint=False).
#   GRID: a BNG-shaped 27700 grid -- bounds 0..700000 x 0..1300000, root cells of
#   100 km split 10 ways per resolution, so resolution 2 is 1 km cells.
#   CELL SET RECIPE: the res-2 cell at (530000, 180000) (central London), kRing'd to
#   k=3 -> 49 cells (the same shape as the quadbin and BNG sets). The aggregator
#   auto-derives its raster grid from the cell set, as quadbin and BNG do.
_CUSTOMRAGG_GRID = dict(
    bound_x_min=0,
    bound_x_max=700000,
    bound_y_min=0,
    bound_y_max=1300000,
    cell_splits=10,
    root_cell_size_x=100000,
    root_cell_size_y=100000,
    srid=27700,
)
_CUSTOMRAGG_RES = 2
_CUSTOMRAGG_EASTING = 530000.0
_CUSTOMRAGG_NORTHING = 180000.0
_CUSTOMRAGG_K = 3
_CUSTOMRAGG_N_CELLS = (2 * _CUSTOMRAGG_K + 1) * (2 * _CUSTOMRAGG_K + 1)  # 49


def custom_rasterize_cells() -> List[int]:
    """The fixed deterministic custom-grid cell-id set the bench rasterizes.

    The res-2 central-London cell of ``_CUSTOMRAGG_GRID``, kRing'd to k=3. Cell ids
    are BIGINTs (``pygx._custom``); deterministic + order-stable (sorted).
    """
    from databricks.labs.gbx.pygx import _custom

    conf = _custom.CustomGridConf(**_CUSTOMRAGG_GRID)
    center = _custom.point_to_cell_id(
        conf, _CUSTOMRAGG_EASTING, _CUSTOMRAGG_NORTHING, _CUSTOMRAGG_RES
    )
    return sorted(_custom.k_ring(conf, center, _CUSTOMRAGG_K))


def custom_grid_column():
    """The ``_CUSTOMRAGG_GRID`` grid spec as a struct literal Column (CUSTOM_GRID_SCHEMA).

    A literal, not ``gbx_custom_grid(...)``, so the leg needs no registered UDF.
    """
    g = _CUSTOMRAGG_GRID
    longs = ("bound_x_min", "bound_x_max", "bound_y_min", "bound_y_max")
    return F.struct(
        *[
            (F.lit(v).cast("long") if k in longs else F.lit(v)).alias(k)
            for k, v in g.items()
        ]
    )


# --- cellfill grouped aggregators: fixed deterministic (cellid, value) corpus --
# PARITY CONTRACT (must stay byte-for-byte in sync with the Scala BenchDispatch
# cellfill block -- search "cellfill: fixed (cellid, value) corpus"):
#   A cellfill over an ALL-VALID cell set is vacuous (nothing to fill), so the
#   bench pre-flight rejects it. The corpus therefore REUSES each grid's fixed
#   rasterize cell set (a dense kRing disk -> every cell has in-set neighbours)
#   and NULLs a deterministic subset of the values: cell i (in the recipe's
#   sorted order) is NULL when ``i % _CELLFILL_NULL_STRIDE == 0``, else carries
#   the value ``float(i)``. NULL cells are a minority (~1/4) inside a dense disk,
#   so each has valid 1-ring neighbours and the default-k=1 fill produces real
#   filled values -- a non-vacuous, cross-tier-identical corpus. The sorted order
#   is identical across tiers (signed Long sort for H3/quadbin, lexicographic
#   String sort for BNG), so the i-th (cellid, value) pair matches exactly.
_CELLFILL_NULL_STRIDE = 4


def _cellfill_values(n: int) -> List[Optional[float]]:
    """Deterministic value column for a cellfill corpus of ``n`` cells.

    ``None`` (SQL NULL, covered-but-missing) every ``_CELLFILL_NULL_STRIDE``-th
    cell, else ``float(i)``. Mirrored EXACTLY in BenchDispatch.scala.
    """
    return [None if (i % _CELLFILL_NULL_STRIDE == 0) else float(i) for i in range(n)]


def h3_cellfill_cells() -> "List[tuple]":
    """Fixed H3 cellfill corpus: (LONG cellid, value|None), NULL subset included."""
    cells = h3_rasterize_cells()
    return list(zip(cells, _cellfill_values(len(cells))))


def quadbin_cellfill_cells() -> "List[tuple]":
    """Fixed Quadbin cellfill corpus: (LONG cellid, value|None), NULL subset."""
    cells = quadbin_rasterize_cells()
    return list(zip(cells, _cellfill_values(len(cells))))


def bng_cellfill_cells() -> "List[tuple]":
    """Fixed BNG cellfill corpus: (STRING cellid, value|None), NULL subset.

    Cell ids are OS grid reference STRINGS (``pygx._bng.format``); the light UDF
    parses them back to the internal Long via ``pygx._bng.parse_safe`` before
    filling, and the heavy BNG_CellFill renders filled ids back to strings.
    """
    cells = bng_rasterize_cells()
    return list(zip(cells, _cellfill_values(len(cells))))


def pin_light_level(spark, sql_names) -> None:
    """Register ``sql_names`` in ``spark`` at the light level (L3), whatever the session offers.

    The functions the benchmark times as the light tier (``col_fn``, the readers' ``rst_avg``) are called through
    the generated ``rasterx`` API, which registers a name at the level the manager picks on first use: on a session
    with the JAR that can be a JVM companion, and a light-versus-heavy comparison would time heavy against heavy.
    Registering the name here, forced to L3, on the session that runs the timing, makes the API call a set lookup
    that keeps this level. A name with no manifest row or no L3 level is left to the API.
    """
    from databricks.labs.gbx import manifest
    from databricks.labs.gbx import register as _register

    fns = manifest.load().functions
    forced = {
        n: ("L3", "-")
        for n in dict.fromkeys(sql_names)
        if n in fns and "L3" in fns[n].levels
    }
    if forced:
        _register(spark, only=list(forced), _levels=forced)


@functools.lru_cache(maxsize=1)
def _terrain_bench_png() -> bytes:
    """The input of the terrain decode bench: a 256 x 256 terrain-rgb PNG of a ramp from 0 to about 300 m."""
    import numpy as np

    row, col = np.mgrid[0:256, 0:256]
    rgb, _ = terrain.encode(0.5 * col + 0.25 * row, "terrain-rgb")
    return terrain.write_image(rgb, "PNG")


def _lateral_only(*_args, **_kwargs):
    """The ``col_fn`` of a table function (a UDTF): it has no scalar Column form, so a runner path that builds one
    fails here, naming the cause, instead of on ``None.alias``. The spark-path runner routes ``udtf=True`` specs
    through SQL ``FROM t, LATERAL gbx_<fn>(...)`` and never calls it."""
    raise NotImplementedError(
        "this function is a table function: call it as FROM t, LATERAL gbx_<fn>(...), not as a Column"
    )


_TILEPARENT_CHILDREN: Dict[str, list] = {}


def _tileparent_children(ds, a) -> list:
    """The four child tiles ``(x, y, bytes)`` of the parent web tile ``(z, x, y)``, rendered once per dataset so the
    bench times the parent build and not the four renders."""
    key = f"{getattr(ds, 'name', id(ds))}|{a['z']}|{a['x']}|{a['y']}"
    kids = _TILEPARENT_CHILDREN.get(key)
    if kids is None:
        kids = [
            (
                2 * a["x"] + dx,
                2 * a["y"] + dy,
                xyz.render_tile(
                    ds, a["z"] + 1, 2 * a["x"] + dx, 2 * a["y"] + dy, "PNG", 256
                ),
            )
            for dx in (0, 1)
            for dy in (0, 1)
        ]
        _TILEPARENT_CHILDREN.clear()
        _TILEPARENT_CHILDREN[key] = kids
    return kids


REGISTRY: Dict[str, FnSpec] = {
    "rst_width": FnSpec(
        "rst_width",
        "gbx_rst_width",
        "accessor",
        _BOTH,
        {},
        core=True,
        core_fn=lambda ds, a: accessors.width(ds),
        col_fn=lambda t, a: rx.rst_width(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_avg": FnSpec(
        "rst_avg",
        "gbx_rst_avg",
        "accessor",
        _BOTH,
        {},
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=True,
        core_fn=lambda ds, a: accessors.avg(ds),
        col_fn=lambda t, a: rx.rst_avg(t),
    ),
    "rst_slope": FnSpec(
        "rst_slope",
        "gbx_rst_slope",
        "terrain",
        _BOTH,
        {"unit": "degrees"},
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the GDAL spec engine's JVM form measured no faster than light
        core=True,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_slope", {"unit": a["unit"], "xscale": None, "yscale": None}
        )(ds),
        col_fn=lambda t, a: rx.rst_slope(t, a["unit"]),
    ),
    # gbx_rst_gdal: the cost is the command's. One step (slope) is timed; the engine, not the step, is what this row
    # measures, so it is timing-only.
    "rst_gdal": FnSpec(
        "rst_gdal",
        "gbx_rst_gdal",
        "terrain",
        ("pure-core",),
        {"command": "slope --unit=degree"},
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the light level only
        core=False,
        fingerprint=False,
        core_fn=lambda ds, a: _engine_core("gbx_rst_gdal", {"command": a["command"]})(
            ds
        ),
        col_fn=lambda t, a: rx.rst_gdal(t, F.lit(a["command"])),
    ),
    "rst_ndvi": FnSpec(
        "rst_ndvi",
        "gbx_rst_ndvi",
        "band-math",
        _BOTH,
        {"red_band": 1, "nir_band": 2},
        min_bands=2,
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_ndvi", {"red_idx": a["red_band"], "nir_idx": a["nir_band"]}
        )(ds),
        col_fn=lambda t, a: rx.rst_ndvi(t, a["red_band"], a["nir_band"]),
    ),
    "rst_transform": FnSpec(
        "rst_transform",
        "gbx_rst_transform",
        "warp",
        _BOTH,
        {"target_srid": 3857},
        sources=_WARP_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: warp.reproject_to_srid(ds, a["target_srid"]),
        col_fn=lambda t, a: rx.rst_transform(t, a["target_srid"]),
    ),
    # --- accessors (scalar; accessors.py; empty args) ---
    "rst_height": FnSpec(
        "rst_height",
        "gbx_rst_height",
        "accessor",
        _BOTH,
        {},
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: accessors.height(ds),
        col_fn=lambda t, a: rx.rst_height(t),
    ),
    "rst_numbands": FnSpec(
        "rst_numbands",
        "gbx_rst_numbands",
        "accessor",
        _BOTH,
        {},
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: accessors.numbands(ds),
        col_fn=lambda t, a: rx.rst_numbands(t),
    ),
    "rst_min": FnSpec(
        "rst_min",
        "gbx_rst_min",
        "accessor",
        _BOTH,
        {},
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=True,
        core_fn=lambda ds, a: accessors.minimum(ds),
        col_fn=lambda t, a: rx.rst_min(t),
    ),
    "rst_max": FnSpec(
        "rst_max",
        "gbx_rst_max",
        "accessor",
        _BOTH,
        {},
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=True,
        core_fn=lambda ds, a: accessors.maximum(ds),
        col_fn=lambda t, a: rx.rst_max(t),
    ),
    "rst_median": FnSpec(
        "rst_median",
        "gbx_rst_median",
        "accessor",
        _BOTH,
        {},
        sources=_ACCESSORS_LIGHT,
        core=True,
        core_fn=lambda ds, a: accessors.median(ds),
        col_fn=lambda t, a: rx.rst_median(t),
        heavy=False,
    ),
    "rst_pixelcount": FnSpec(
        "rst_pixelcount",
        "gbx_rst_pixelcount",
        "accessor",
        _BOTH,
        {},
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=True,
        core_fn=lambda ds, a: accessors.pixelcount(ds),
        col_fn=lambda t, a: rx.rst_pixelcount(t),
    ),
    # --- terrain (bytes; the GDAL spec engine) ---
    "rst_aspect": FnSpec(
        "rst_aspect",
        "gbx_rst_aspect",
        "terrain",
        _BOTH,
        {"trigonometric": False, "zero_for_flat": False},
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_aspect",
            {
                "trigonometric": a["trigonometric"],
                "zero_for_flat": a["zero_for_flat"],
            },
        )(ds),
        col_fn=lambda t, a: rx.rst_aspect(t, a["trigonometric"], a["zero_for_flat"]),
    ),
    "rst_hillshade": FnSpec(
        "rst_hillshade",
        "gbx_rst_hillshade",
        "terrain",
        _BOTH,
        {"azimuth": 315.0, "altitude": 45.0, "z_factor": 1.0},
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_hillshade",
            {
                "azimuth": a["azimuth"],
                "altitude": a["altitude"],
                "z_factor": a["z_factor"],
                "xscale": None,
                "yscale": None,
                "variant": "regular",
            },
        )(ds),
        col_fn=lambda t, a: rx.rst_hillshade(
            t, a["azimuth"], a["altitude"], a["z_factor"]
        ),
    ),
    "rst_tri": FnSpec(
        "rst_tri",
        "gbx_rst_tri",
        "terrain",
        _BOTH,
        {},
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core("gbx_rst_tri", {})(ds),
        col_fn=lambda t, a: rx.rst_tri(t),
    ),
    "rst_tpi": FnSpec(
        "rst_tpi",
        "gbx_rst_tpi",
        "terrain",
        _BOTH,
        {},
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core("gbx_rst_tpi", {})(ds),
        col_fn=lambda t, a: rx.rst_tpi(t),
    ),
    "rst_roughness": FnSpec(
        "rst_roughness",
        "gbx_rst_roughness",
        "terrain",
        _BOTH,
        {},
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core("gbx_rst_roughness", {})(ds),
        col_fn=lambda t, a: rx.rst_roughness(t),
    ),
    # --- band-math (bytes; the GDAL spec engine) ---
    "rst_ndwi": FnSpec(
        "rst_ndwi",
        "gbx_rst_ndwi",
        "band-math",
        _BOTH,
        {"green_idx": 1, "nir_idx": 2},
        min_bands=2,
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_ndwi", {"green_idx": a["green_idx"], "nir_idx": a["nir_idx"]}
        )(ds),
        col_fn=lambda t, a: rx.rst_ndwi(t, a["green_idx"], a["nir_idx"]),
    ),
    "rst_nbr": FnSpec(
        "rst_nbr",
        "gbx_rst_nbr",
        "band-math",
        _BOTH,
        {"nir_idx": 1, "swir_idx": 2},
        min_bands=2,
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_nbr", {"nir_idx": a["nir_idx"], "swir_idx": a["swir_idx"]}
        )(ds),
        col_fn=lambda t, a: rx.rst_nbr(t, a["nir_idx"], a["swir_idx"]),
    ),
    # --- warp (bytes; warp.py) ---
    "rst_to_webmercator": FnSpec(
        "rst_to_webmercator",
        "gbx_rst_to_webmercator",
        "warp",
        _BOTH,
        {"resampling": "bilinear"},
        sources=_WARP_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=True,
        core_fn=lambda ds, a: warp.reproject_to_srid(
            ds, 3857, resampling=a["resampling"]
        ),
        col_fn=lambda t, a: rx.rst_to_webmercator(t, a["resampling"]),
    ),
    # --- scalar accessors (no args; accessors.py) -------------------------------
    # All core=False. Most produce a cross-engine-identical scalar/array
    # fingerprint, so they run both modes. Two exceptions run pure-core-only.
    # WHY pure-core-only (no spark-path): both are fingerprint-suppressed
    # (fingerprint=False), so a spark-path cell would be timing-only and never
    # cross-engine-compared (spark-path is a noop-write timing pass that emits no
    # fingerprint). Pure-core captures their timing without spending the
    # spark-path/cluster budget on an uncomparable `na` cell; the heavy column()
    # dispatch keeps an exhaustive form for them only so its match is total.
    #   - rst_memsize: heavy returns the on-disk file size while the lightweight
    #     side opens a vsimem MemoryFile (no file size), so the values cannot be
    #     made identical; its fingerprint is suppressed in the scorecard.
    #   - rst_type: a per-band string array; BenchFingerprint has no
    #     array-of-strings constructor to match on the heavy side.
    "rst_srid": FnSpec(
        "rst_srid",
        "gbx_rst_srid",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.srid(ds),
        col_fn=lambda t, a: rx.rst_srid(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_pixelwidth": FnSpec(
        "rst_pixelwidth",
        "gbx_rst_pixelwidth",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.pixelwidth(ds),
        col_fn=lambda t, a: rx.rst_pixelwidth(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_pixelheight": FnSpec(
        "rst_pixelheight",
        "gbx_rst_pixelheight",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.pixelheight(ds),
        col_fn=lambda t, a: rx.rst_pixelheight(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_upperleftx": FnSpec(
        "rst_upperleftx",
        "gbx_rst_upperleftx",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.upperleftx(ds),
        col_fn=lambda t, a: rx.rst_upperleftx(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_upperlefty": FnSpec(
        "rst_upperlefty",
        "gbx_rst_upperlefty",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.upperlefty(ds),
        col_fn=lambda t, a: rx.rst_upperlefty(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_scalex": FnSpec(
        "rst_scalex",
        "gbx_rst_scalex",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.scalex(ds),
        col_fn=lambda t, a: rx.rst_scalex(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_scaley": FnSpec(
        "rst_scaley",
        "gbx_rst_scaley",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.scaley(ds),
        col_fn=lambda t, a: rx.rst_scaley(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_skewx": FnSpec(
        "rst_skewx",
        "gbx_rst_skewx",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.skewx(ds),
        col_fn=lambda t, a: rx.rst_skewx(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_skewy": FnSpec(
        "rst_skewy",
        "gbx_rst_skewy",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.skewy(ds),
        col_fn=lambda t, a: rx.rst_skewy(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_rotation": FnSpec(
        "rst_rotation",
        "gbx_rst_rotation",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.rotation(ds),
        col_fn=lambda t, a: rx.rst_rotation(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_isempty": FnSpec(
        "rst_isempty",
        "gbx_rst_isempty",
        "accessor",
        _BOTH,
        {},
        # Coerce the bool to 1.0/0.0 so the scalar fingerprint is numeric.
        core_fn=lambda ds, a: 1.0 if accessors.isempty(ds) else 0.0,
        col_fn=lambda t, a: rx.rst_isempty(t),
        sources=_ACCESSORS_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_getnodata": FnSpec(
        "rst_getnodata",
        "gbx_rst_getnodata",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.getnodata(ds),
        col_fn=lambda t, a: rx.rst_getnodata(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=False,
    ),
    "rst_format": FnSpec(
        "rst_format",
        "gbx_rst_format",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.format(ds),
        col_fn=lambda t, a: rx.rst_format(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_type": FnSpec(
        "rst_type",
        "gbx_rst_type",
        "accessor",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: accessors.type(ds),
        col_fn=lambda t, a: rx.rst_type(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=False,
        fingerprint=False,
    ),
    "rst_memsize": FnSpec(
        "rst_memsize",
        "gbx_rst_memsize",
        "accessor",
        ("pure-core",),
        {},
        # No accessors.memsize: use the in-memory raster buffer length from the
        # open dataset (deterministic; timing-only, fingerprint suppressed).
        core_fn=lambda ds, a: int(ds.read().nbytes),
        col_fn=lambda t, a: rx.rst_memsize(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    # --- coordinate / index accessors ----------------------------------
    # raster->world is the forward geotransform (pure affine): rasterio.xy and
    # GDAL.toWorldCoord agree for any pixel index in any CRS, so these compare in
    # both modes. The pixel index {x:64, y:64} is inside every corpus tile (256px
    # and 512px). The non-suffixed `...coord` returns the pair [x, y] (a list, not
    # a dict) so the fingerprint is a scalar_list matching the heavy ofArray(x, y).
    "rst_rastertoworldcoordx": FnSpec(
        "rst_rastertoworldcoordx",
        "gbx_rst_rastertoworldcoordx",
        "accessor",
        _BOTH,
        {"x": 64, "y": 64},
        core_fn=lambda ds, a: coords.raster_to_world_x(ds, a["x"], a["y"]),
        col_fn=lambda t, a: rx.rst_rastertoworldcoordx(t, a["x"], a["y"]),
        sources=_COORDS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_rastertoworldcoordy": FnSpec(
        "rst_rastertoworldcoordy",
        "gbx_rst_rastertoworldcoordy",
        "accessor",
        _BOTH,
        {"x": 64, "y": 64},
        core_fn=lambda ds, a: coords.raster_to_world_y(ds, a["x"], a["y"]),
        col_fn=lambda t, a: rx.rst_rastertoworldcoordy(t, a["x"], a["y"]),
        sources=_COORDS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_rastertoworldcoord": FnSpec(
        "rst_rastertoworldcoord",
        "gbx_rst_rastertoworldcoord",
        "accessor",
        _BOTH,
        {"x": 64, "y": 64},
        # Return the pair as a LIST [x, y] (not the {x, y} dict the binding emits)
        # so fingerprint_output yields a scalar_list, matching the heavy side's
        # ofArray(Array(pair._1, pair._2)). Order: x (easting) then y (northing).
        core_fn=lambda ds, a: [
            coords.raster_to_world_x(ds, a["x"], a["y"]),
            coords.raster_to_world_y(ds, a["x"], a["y"]),
        ],
        col_fn=lambda t, a: rx.rst_rastertoworldcoord(t, a["x"], a["y"]),
        sources=_COORDS_LIGHT,
        heavy=False,
        core=False,
    ),
    # world->raster is the INVERSE geotransform. It is exact per-CRS, but a single
    # fixed world literal is in-extent for only one of the corpus CRSs; for the
    # others the index is huge/negative (the EPSG:4326 0.0001-deg grid overflows
    # int32, where rasterio.index floor-casts and GDAL .toInt truncate differently).
    # So these run pure-core-only and their fingerprints are suppressed in the
    # scorecard, exactly like rst_memsize / rst_type. The world point (-73.985,
    # 40.745) is in-extent for the EPSG:4326 (NYC) corpus tiles.
    "rst_worldtorastercoordx": FnSpec(
        "rst_worldtorastercoordx",
        "gbx_rst_worldtorastercoordx",
        "accessor",
        ("pure-core",),
        {"x": -73.985, "y": 40.745},
        core_fn=lambda ds, a: coords.world_to_raster_x(ds, a["x"], a["y"]),
        col_fn=lambda t, a: rx.rst_worldtorastercoordx(t, a["x"], a["y"]),
        sources=_COORDS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    "rst_worldtorastercoordy": FnSpec(
        "rst_worldtorastercoordy",
        "gbx_rst_worldtorastercoordy",
        "accessor",
        ("pure-core",),
        {"x": -73.985, "y": 40.745},
        core_fn=lambda ds, a: coords.world_to_raster_y(ds, a["x"], a["y"]),
        col_fn=lambda t, a: rx.rst_worldtorastercoordy(t, a["x"], a["y"]),
        sources=_COORDS_LIGHT + (_HEAVY + "RST_WorldToRasterCoordY.scala",),
        core=False,
        fingerprint=False,
    ),
    "rst_worldtorastercoord": FnSpec(
        "rst_worldtorastercoord",
        "gbx_rst_worldtorastercoord",
        "accessor",
        ("pure-core",),
        {"x": -73.985, "y": 40.745},
        # Pair as a LIST [col, row] to mirror the heavy ofArray(pair._1, pair._2).
        core_fn=lambda ds, a: [
            coords.world_to_raster_x(ds, a["x"], a["y"]),
            coords.world_to_raster_y(ds, a["x"], a["y"]),
        ],
        col_fn=lambda t, a: rx.rst_worldtorastercoord(t, a["x"], a["y"]),
        sources=_COORDS_LIGHT,
        heavy=False,
        core=False,
        fingerprint=False,
    ),
    # rst_tilexyz renders a warped+encoded slippy-map tile. The output bytes depend
    # on the warp/encode stack (GDAL vs rasterio/PIL) and the source CRS, so it is
    # pure-core-only with its fingerprint suppressed in the scorecard. (z, x, y)
    # cover NYC at zoom 12 so the EPSG:4326 corpus tiles intersect the tile bbox.
    "rst_tilexyz": FnSpec(
        "rst_tilexyz",
        "gbx_rst_tilexyz",
        "accessor",
        ("pure-core",),
        {"z": 12, "x": 1205, "y": 1539},
        core_fn=lambda ds, a: xyz.render_tile(
            ds, a["z"], a["x"], a["y"], "PNG", 256, "bilinear"
        ),
        col_fn=lambda t, a: rx.rst_tilexyz(t, a["z"], a["x"], a["y"]),
        sources=_XYZ_LIGHT + (_HEAVY + "web/RST_TileXYZ.scala",),
        core=False,
        fingerprint=False,
    ),
    # --- map / struct accessors: timing-only ---------------------------
    # These return maps (metadata, bandmetadata, histogram), structs/dicts
    # (georeference), CRS/encoding-dependent bytes (boundingbox WKB) or
    # gdalinfo-style JSON (summary). None can be made byte- or value-identical
    # cross-engine, so they are TIMED but not compared: fingerprint=False emits an
    # empty fingerprint on both engines and the comparator marks the cell `na`.
    # WHY pure-core-only (no spark-path): a spark-path cell is a noop-write timing
    # pass that emits no fingerprint, so for a fingerprint-suppressed function it
    # would be an uncomparable `na` cell with no parity value. Scoping these to
    # pure-core captures the per-op timing without spending the spark-path/cluster
    # budget on a cell that can never be compared. (Each has a working tile-input
    # col_fn and a heavy column() form, so the restriction is a deliberate
    # coverage choice, not a missing adapter.)
    "rst_metadata": FnSpec(
        "rst_metadata",
        "gbx_rst_metadata",
        "accessor",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: accessors.metadata(ds),
        col_fn=lambda t, a: rx.rst_metadata(t),
        sources=_ACCESSORS_LIGHT,
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    "rst_bandmetadata": FnSpec(
        "rst_bandmetadata",
        "gbx_rst_bandmetadata",
        "accessor",
        ("pure-core",),
        {},
        # bandmetadata needs a 1-based band index; band 1 exists in every tile.
        core_fn=lambda ds, a: accessors.bandmetadata(ds, 1),
        col_fn=lambda t, a: rx.rst_bandmetadata(t, 1),
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=False,
        fingerprint=False,
    ),
    "rst_georeference": FnSpec(
        "rst_georeference",
        "gbx_rst_georeference",
        "accessor",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: accessors.georeference(ds),
        col_fn=lambda t, a: rx.rst_georeference(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=False,
        fingerprint=False,
    ),
    "rst_boundingbox": FnSpec(
        "rst_boundingbox",
        "gbx_rst_boundingbox",
        "accessor",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: accessors.boundingbox(ds),
        col_fn=lambda t, a: rx.rst_boundingbox(t),
        sources=_ACCESSORS_LIGHT + (_HEAVY + "accessors/RST_BoundingBox.scala",),
        core=False,
        fingerprint=False,
    ),
    "rst_summary": FnSpec(
        "rst_summary",
        "gbx_rst_summary",
        "accessor",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: _engine_json("gbx_rst_summary", {})(ds),
        col_fn=lambda t, a: rx.rst_summary(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    "rst_histogram": FnSpec(
        "rst_histogram",
        "gbx_rst_histogram",
        "accessor",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: accessors.histogram(ds),
        col_fn=lambda t, a: rx.rst_histogram(t),
        sources=_ACCESSORS_LIGHT,
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    # --- Tile-out transforms with scalar / fixed args (13) -----------
    # Each returns a raster tile, so the runner fingerprints the output as a
    # raster (same path as terrain). All run both modes and are compared, EXCEPT
    # rst_resample_to_res (see below). Fixed scalar args are identical across the
    # core_fn, col_fn, and the Scala BenchDispatch case.
    # --- edit (edit.py) ---
    "rst_band": FnSpec(
        "rst_band",
        "gbx_rst_band",
        "edit",
        _BOTH,
        {"band_index": 2},
        min_bands=2,
        core_fn=lambda ds, a: edit.band(ds, a["band_index"]),
        col_fn=lambda t, a: rx.rst_band(t, a["band_index"]),
        sources=_EDIT_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # rst_threshold (timing-only): the function has no heavyweight level; the engine runs it on GDAL raster calc.
    "rst_threshold": FnSpec(
        "rst_threshold",
        "gbx_rst_threshold",
        "edit",
        _BOTH,
        {"op": ">", "value": 0.5},
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_threshold", {"op": a["op"], "value": a["value"]}
        )(ds),
        col_fn=lambda t, a: rx.rst_threshold(t, a["op"], a["value"]),
        sources=_EDIT_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    "rst_initnodata": FnSpec(
        "rst_initnodata",
        "gbx_rst_initnodata",
        "edit",
        _BOTH,
        {},
        core_fn=lambda ds, a: edit.init_nodata(ds),
        col_fn=lambda t, a: rx.rst_initnodata(t),
        sources=_EDIT_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_setsrid": FnSpec(
        "rst_setsrid",
        "gbx_rst_setsrid",
        "edit",
        _BOTH,
        {"srid": 4326},
        core_fn=lambda ds, a: edit.set_srid(ds, a["srid"]),
        col_fn=lambda t, a: rx.rst_setsrid(t, a["srid"]),
        sources=_EDIT_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # --- CRS-string ops (Sub-spec R): string companions to the srid ops ---
    "rst_crs": FnSpec(
        "rst_crs",
        "gbx_rst_crs",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda ds, a: accessors.crs(ds),
        col_fn=lambda t, a: rx.rst_crs(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_setcrs": FnSpec(
        "rst_setcrs",
        "gbx_rst_setcrs",
        "edit",
        _BOTH,
        {"crs": "EPSG:4326"},
        core_fn=lambda ds, a: edit.set_crs(ds, a["crs"]),
        # F.lit the STRING crs arg (bare str would resolve as a column name).
        col_fn=lambda t, a: rx.rst_setcrs(t, F.lit(a["crs"])),
        sources=_EDIT_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_transformcrs": FnSpec(
        "rst_transformcrs",
        "gbx_rst_transformcrs",
        "warp",
        _BOTH,
        {"target_crs": "EPSG:3857"},
        # core=False: rst_transform is already the representative "warp" core fn;
        # rst_transformcrs is the string companion, covered by the family.
        core=False,
        core_fn=lambda ds, a: warp.reproject_to_crs(ds, a["target_crs"]),
        # F.lit the STRING crs arg (bare str would resolve as a column name).
        col_fn=lambda t, a: prx._light_rst_transformcrs(t, F.lit(a["target_crs"])),
        sources=_WARP_LIGHT,
        heavy=False,
    ),
    "rst_updatetype": FnSpec(
        "rst_updatetype",
        "gbx_rst_updatetype",
        "edit",
        _BOTH,
        {"new_type": "Float64"},
        core_fn=lambda ds, a: edit.update_type(ds, a["new_type"]),
        # F.lit the STRING arg: prx _col passes bare str through as a column NAME
        # (auto-lit covers only numeric scalars), so an unwrapped "Float64" resolves
        # as a column in spark-path. Numeric args may stay raw.
        col_fn=lambda t, a: rx.rst_updatetype(t, F.lit(a["new_type"])),
        sources=_EDIT_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # --- stretch (stretch.py) ---
    "rst_percentile_stretch": FnSpec(
        "rst_percentile_stretch",
        "gbx_rst_percentile_stretch",
        "edit",
        _BOTH,
        {"lo_pct": 2.0, "hi_pct": 98.0},
        core_fn=lambda ds, a: stretch.percentile_stretch(ds, a["lo_pct"], a["hi_pct"]),
        col_fn=lambda t, a: rx.rst_percentile_stretch(t, a["lo_pct"], a["hi_pct"]),
        sources=_STRETCH_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: its percentile rule and rescale differed from light's
    ),
    # --- features (features.py) ---
    "rst_fillnodata": FnSpec(
        "rst_fillnodata",
        "gbx_rst_fillnodata",
        "features",
        _BOTH,
        {"max_search_dist": 10.0, "smoothing_iter": 0},
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_fillnodata",
            {
                "max_search_dist": a["max_search_dist"],
                "smoothing_iter": a["smoothing_iter"],
            },
        )(ds),
        col_fn=lambda t, a: rx.rst_fillnodata(
            t, a["max_search_dist"], a["smoothing_iter"]
        ),
        sources=_FEATURES_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    # --- focal (focal.py) ---
    # The light focal.filt accepts {min, max, median, mean}. There is no heavyweight level (its JVM form left a different
    # NoData mask than light, and was never measured).
    "rst_filter": FnSpec(
        "rst_filter",
        "gbx_rst_filter",
        "focal",
        _BOTH,
        {"kernel_size": 3, "operation": "median"},
        core_fn=lambda ds, a: focal.filt(ds, a["kernel_size"], a["operation"]),
        # F.lit the STRING operation arg (kernel_size is numeric -> auto-lit).
        col_fn=lambda t, a: rx.rst_filter(t, a["kernel_size"], F.lit(a["operation"])),
        sources=_FOCAL_LIGHT,
        core=False,
        heavy=False,
    ),
    "rst_convolve": FnSpec(
        "rst_convolve",
        "gbx_rst_convolve",
        "focal",
        _BOTH,
        # kernel_size documents the fixed 3x3 mean kernel (_CONVOLVE_KERNEL); the
        # actual coefficients are hardcoded identically on both engines.
        {"kernel_size": 3},
        core_fn=lambda ds, a: focal.convolve(ds, _CONVOLVE_KERNEL),
        col_fn=lambda t, a: rx.rst_convolve(
            t, F.array(*[F.array(*[F.lit(c) for c in row]) for row in _CONVOLVE_KERNEL])
        ),
        sources=_FOCAL_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # --- format (ops.py / analysis.py) ---
    "rst_asformat": FnSpec(
        "rst_asformat",
        "gbx_rst_asformat",
        "format",
        _BOTH,
        {"new_format": "GTiff"},
        core_fn=lambda ds, a: ops.as_format(ds, a["new_format"]),
        col_fn=lambda t, a: rx.rst_asformat(t, a["new_format"]),
        sources=_OPS_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_cog_convert": FnSpec(
        "rst_cog_convert",
        "gbx_rst_cog_convert",
        "format",
        _BOTH,
        {
            "compression": "DEFLATE",
            "blocksize": 512,
            "overview_resampling": "AVERAGE",
        },
        core_fn=lambda ds, a: analysis_core.cog_convert(
            ds, a["compression"], a["blocksize"], a["overview_resampling"]
        ),
        col_fn=lambda t, a: rx.rst_cog_convert(
            t, a["compression"], a["blocksize"], a["overview_resampling"]
        ),
        sources=_ANALYSIS_LIGHT,
        core=False,
        heavy=False,
    ),
    # --- resample (the GDAL spec engine) ---
    "rst_resample": FnSpec(
        "rst_resample",
        "gbx_rst_resample",
        "resample",
        _BOTH,
        {"factor": 2.0, "algorithm": "bilinear"},
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_resample", {"factor": a["factor"], "algorithm": a["algorithm"]}
        )(ds),
        col_fn=lambda t, a: rx.rst_resample(t, a["factor"], a["algorithm"]),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_resample_to_size": FnSpec(
        "rst_resample_to_size",
        "gbx_rst_resample_to_size",
        "resample",
        _BOTH,
        {"width_px": 128, "height_px": 128, "algorithm": "bilinear"},
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_resample_to_size",
            {
                "width_px": a["width_px"],
                "height_px": a["height_px"],
                "algorithm": a["algorithm"],
            },
        )(ds),
        col_fn=lambda t, a: rx.rst_resample_to_size(
            t, a["width_px"], a["height_px"], a["algorithm"]
        ),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    # rst_resample_to_res takes an absolute ground resolution in CRS units. A
    # single fixed res cannot be sane across the multi-CRS corpus (a 0.0001-deg
    # grid and a 10-m grid share no common absolute resolution; one CRS would
    # produce a degenerate 1x1 raster while another blows up), exactly like the
    # world->raster coord functions. So it runs pure-core-only and its
    # fingerprint is suppressed in the scorecard.
    "rst_resample_to_res": FnSpec(
        "rst_resample_to_res",
        "gbx_rst_resample_to_res",
        "resample",
        ("pure-core",),
        {"x_res": 5.0, "y_res": 5.0, "algorithm": "bilinear"},
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_resample_to_res",
            {"x_res": a["x_res"], "y_res": a["y_res"], "algorithm": a["algorithm"]},
        )(ds),
        col_fn=lambda t, a: rx.rst_resample_to_res(
            t, a["x_res"], a["y_res"], a["algorithm"]
        ),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    # --- Tile-out transforms with geometry / expression / band-map /
    # function args (10) --------------------------------------------------------
    # SIX are full raster comparisons (both modes): the arguments are CRS- and
    # band-count-independent and the two engines run the *same* algorithm.
    #   evi, savi      -- band indices + coefficients (same formula)
    #   index          -- formula name + band-map (hardcoded identically; "ndvi")
    #   mapalgebra     -- single-input expression "A*2" (the GDAL engine's muparser)
    #   derivedband    -- same Python VRT pixel-function body, exec'd in-process
    #   proximity      -- value-set + distunits (no geometry; CRS-independent)
    # FOUR are timing-only (pure-core-only, fingerprint suppressed). Reason per
    # function in the constant's comment above:
    #   clip, sample, viewshed -- need an in-extent geometry; no single literal
    #                             is in-extent across the multi-CRS corpus
    #   color_relief           -- the engine's GDAL color-map rounds each channel to a Byte; no JVM form to compare
    # --- band-index (the GDAL spec engine): full comparison ---
    "rst_evi": FnSpec(
        "rst_evi",
        "gbx_rst_evi",
        "band-math",
        _BOTH,
        # 2-band corpus: reuse band 1 as the blue band. Coefficients are the GDAL
        # / binding defaults, hardcoded identically on both engines.
        {
            "red_idx": 1,
            "nir_idx": 2,
            "blue_idx": 1,
            "l": 1.0,
            "c1": 6.0,
            "c2": 7.5,
            "g": 2.5,
        },
        min_bands=2,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_evi",
            {
                "red_idx": a["red_idx"],
                "nir_idx": a["nir_idx"],
                "blue_idx": a["blue_idx"],
                "l": a["l"],
                "c1": a["c1"],
                "c2": a["c2"],
                "g": a["g"],
            },
        )(ds),
        col_fn=lambda t, a: rx.rst_evi(
            t,
            a["red_idx"],
            a["nir_idx"],
            a["blue_idx"],
            a["l"],
            a["c1"],
            a["c2"],
            a["g"],
        ),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_savi": FnSpec(
        "rst_savi",
        "gbx_rst_savi",
        "band-math",
        _BOTH,
        {"red_idx": 1, "nir_idx": 2, "l": 0.5},
        min_bands=2,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_savi",
            {"red_idx": a["red_idx"], "nir_idx": a["nir_idx"], "l": a["l"]},
        )(ds),
        col_fn=lambda t, a: rx.rst_savi(t, a["red_idx"], a["nir_idx"], a["l"]),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    # --- generic named-index dispatcher (the GDAL spec engine): full comparison ---
    # The band-map cannot ride the stringly args map, so index_name + band_map are
    # hardcoded identically here and in the Scala BenchDispatch case (the args
    # dict carries them only for documentation / the language-neutral dump).
    "rst_index": FnSpec(
        "rst_index",
        "gbx_rst_index",
        "band-math",
        _BOTH,
        {"index_name": _INDEX_NAME, "band_map": _INDEX_BAND_MAP},
        min_bands=2,
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_index",
            {"formula_name": _INDEX_NAME, "band_map": _INDEX_BAND_MAP},
        )(ds),
        col_fn=lambda t, a: rx.rst_index(
            t,
            _INDEX_NAME,
            F.create_map(
                *[x for k, v in _INDEX_BAND_MAP.items() for x in (F.lit(k), F.lit(v))]
            ),
        ),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    # --- map algebra (the GDAL spec engine, muparser): full comparison ---
    # Single-input "A*2": CRS- and band-count-independent; the column form wraps the single tile in an array.
    "rst_mapalgebra": FnSpec(
        "rst_mapalgebra",
        "gbx_rst_mapalgebra",
        "format",
        _BOTH,
        {"expr": _MAPALGEBRA_EXPR},
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_mapalgebra", {"expression": a["expr"]}
        )(ds),
        col_fn=lambda t, a: rx.rst_mapalgebra(F.array(t), a["expr"]),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    # --- derived band (derivedband.py) ---
    "rst_derivedband": FnSpec(
        "rst_derivedband",
        "gbx_rst_derivedband",
        "format",
        _BOTH,
        {"func_name": _DERIVEDBAND_FUNC_NAME},
        core_fn=lambda ds, a: derivedband.derivedband(
            ds, _DERIVEDBAND_PYFUNC, _DERIVEDBAND_FUNC_NAME
        ),
        col_fn=lambda t, a: rx.rst_derivedband(
            t, _DERIVEDBAND_PYFUNC, _DERIVEDBAND_FUNC_NAME
        ),
        sources=_DERIVEDBAND_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # --- proximity (analysis.py): full comparison ---
    # No geometry; value-set + distunits are CRS-independent. GDAL ComputeProximity
    # vs scipy distance_transform_edt may diverge numerically — that divergence is
    # exactly what the scorecard is meant to surface (same policy as terrain
    # NoData-edge divergences), so it stays a full comparison.
    "rst_proximity": FnSpec(
        "rst_proximity",
        "gbx_rst_proximity",
        "analysis",
        _BOTH,
        {"target_values": "1", "distunits": "GEO"},
        core_fn=lambda ds, a: analysis_core.proximity(
            ds, a["target_values"], a["distunits"], None
        ),
        col_fn=lambda t, a: rx.rst_proximity(t, a["target_values"], a["distunits"]),
        sources=_ANALYSIS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    # --- clip (edit.py): timing-only ---
    # No single literal geometry is in-extent across the multi-CRS corpus; the
    # global-cover polygon (_CLIP_GEOM_WKB) lets the timing call run on every tile
    # without erroring, but the clipped output is not compared.
    "rst_clip": FnSpec(
        "rst_clip",
        "gbx_rst_clip",
        "edit",
        ("pure-core",),
        {"cutline_all_touched": False},
        # Derive the cutline per-tile from ds.bounds (shrunk 50%) so it is
        # in-extent on every CRS; the static _CLIP_GEOM_WKB arg is ignored here.
        core_fn=lambda ds, a: edit.clip_to_geom(
            ds, _shrunk_bounds_box_wkb(ds), a["cutline_all_touched"]
        ),
        col_fn=lambda t, a: rx.rst_clip(
            t, F.lit(_CLIP_GEOM_WKB), F.lit(a["cutline_all_touched"])
        ),
        sources=_EDIT_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    # --- color relief (the GDAL spec engine): timing-only ---
    # Takes the color table as text; the ramp is a timing placeholder, so it is not compared.
    "rst_color_relief": FnSpec(
        "rst_color_relief",
        "gbx_rst_color_relief",
        "terrain",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_color_relief", {"color_table": _COLOR_RAMP_TEXT}
        )(ds),
        col_fn=lambda t, a: rx.rst_color_relief(t, _COLOR_RAMP_TEXT),
        sources=_ENGINE_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    # --- viewshed (analysis.py): timing-only ---
    # Needs an in-extent observer point (none works across the multi-CRS corpus),
    # so it is timing-only.
    "rst_viewshed": FnSpec(
        "rst_viewshed",
        "gbx_rst_viewshed",
        "analysis",
        ("pure-core",),
        {"observer_height": 2.0, "target_height": 1.6},
        # Observer = tile center (in the tile's own CRS) so it is in-extent on
        # every CRS; a fixed (0,0) falls outside the UTM/3857 tile ranges.
        core_fn=lambda ds, a: _engine_core(
            "gbx_rst_viewshed",
            lambda d: {
                "observer_geom": shapely.geometry.Point(*_tile_center_xy(d)).wkt,
                "observer_height": a["observer_height"],
                "target_height": a["target_height"],
            },
        )(ds),
        col_fn=lambda t, a: rx.rst_viewshed(
            t, F.lit(_VIEWSHED_OBSERVER_WKB), a["observer_height"], a["target_height"]
        ),
        sources=_ANALYSIS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        fingerprint=False,
    ),
    # --- sample (ops.py): timing-only ---
    # Needs an in-extent POINT; no single world point is in-extent across the
    # multi-CRS corpus. Out-of-extent points return null, fine for timing.
    "rst_sample": FnSpec(
        "rst_sample",
        "gbx_rst_sample",
        "format",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: ops.sample(ds, _SAMPLE_POINT_WKB),
        col_fn=lambda t, a: rx.rst_sample(t, F.lit(_SAMPLE_POINT_WKB)),
        sources=_OPS_LIGHT,
        heavy=False,
        core=False,
        fingerprint=False,
    ),
    # --- samplepoints (ops.py): timing-only, as rst_sample: 64 copies of the sample point in one call ---
    "rst_samplepoints": FnSpec(
        "rst_samplepoints",
        "gbx_rst_samplepoints",
        "format",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: ops.sample_points(
            ds, [shapely.wkb.loads(_SAMPLE_POINT_WKB)] * 64
        ),
        col_fn=lambda t, a: rx.rst_samplepoints(
            t, F.array(*[F.lit(_SAMPLE_POINT_WKB)] * 64)
        ),
        sources=_OPS_LIGHT,
        heavy=False,
        core=False,
        fingerprint=False,
    ),
    # --- bucket C, group C1: readers + buildoverviews -------------------------
    # The reader/constructor fns take CONTENT or a PATH, not an open dataset, so
    # they use the `input_kind` adapter: the runner hands core_fn the raw bytes
    # ("bytes") or the corpus file path ("path") instead of an opened ds.
    #
    # rst_tryopen (bytes): "do the bytes open?" -> bool, coerced to 1.0/0.0 to
    # match the heavy scalar fingerprint (same convention as rst_isempty). Both
    # engines just open + release, so the scalar (1.0 on a valid corpus tile)
    # compares exactly.
    "rst_tryopen": FnSpec(
        "rst_tryopen",
        "gbx_rst_tryopen",
        "accessor",
        _BOTH,
        {},
        core_fn=lambda b, a: 1.0 if ops.try_open(b) else 0.0,
        col_fn=lambda t, a: rx.rst_tryopen(t),
        sources=_OPS_LIGHT,
        core=False,
        input_kind="bytes",
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # rst_fromcontent (bytes): build a tile from raster bytes + driver. The
    # comparable output is the decoded raster grid, so core_fn returns the bytes
    # themselves (already GTiff in the corpus) -> raster fingerprint. The heavy
    # side opens the same bytes (vsimem) and fingerprints the dataset, so the two
    # grids match. The spark-path column reads the tile's raster (binary content)
    # column, mirroring gbx_rst_fromcontent(content, "GTiff").
    "rst_fromcontent": FnSpec(
        "rst_fromcontent",
        "gbx_rst_fromcontent",
        "format",
        _BOTH,
        {"driver": "GTiff"},
        core_fn=lambda b, a: bytes(b),
        # F.lit the STRING driver arg (else prx _col reads "GTiff" as a column name).
        col_fn=lambda t, a: rx.rst_fromcontent(t["raster"], F.lit(a["driver"])),
        sources=(_PYRX_SERDE, _HEAVY + "constructor/RST_FromContent.scala"),
        core=False,
        input_kind="bytes",
    ),
    # rst_fromfile (path): read the raster at a filesystem path into bytes. core
    # opens the path and returns its bytes -> raster fingerprint; the heavy side
    # opens the same path. pure-core only: the spark-path tile DataFrame carries
    # no file-path column (tiles are materialized from bytes), so there is no
    # path column to feed gbx_rst_fromfile in the column form.
    "rst_fromfile": FnSpec(
        "rst_fromfile",
        "gbx_rst_fromfile",
        "format",
        ("pure-core",),
        {"driver": "GTiff"},
        core_fn=lambda p, a: Path(p).read_bytes(),
        # pure-core only: the spark-path runner filters this out by modes, so the
        # column form is unused at runtime and kept only for a callable col_fn.
        col_fn=lambda t, a: rx.rst_fromfile(F.lit("__unused__"), a["driver"]),
        # rst_fromfile is LIGHTWEIGHT-ONLY (issue #34): the heavy JVM tier cannot
        # read a FUSE/UC path from an executor, so there is NO heavy RST_FromFile
        # expression (the old constructor/RST_FromFile.scala was removed in
        # e9fc03e9). Its behavior is the light path serde round-trip; functions.scala
        # documents the light-only registration decision.
        sources=(
            _PYRX_SERDE,
            "src/main/scala/com/databricks/labs/gbx/rasterx/functions.scala",
        ),
        core=False,
        input_kind="path",
    ),
    # rst_buildoverviews (tile): internal pyramid overviews leave the base band
    # unchanged, so the raster fingerprint (computed over the full-resolution
    # band) is identical pre/post -> a full comparison. Args are CRS-independent.
    "rst_buildoverviews": FnSpec(
        "rst_buildoverviews",
        "gbx_rst_buildoverviews",
        "format",
        _BOTH,
        {"levels": [2, 4], "resampling": "average"},
        core_fn=lambda ds, a: ops.build_overviews(ds, a["levels"], a["resampling"]),
        col_fn=lambda t, a: rx.rst_buildoverviews(
            t, F.array(*[F.lit(int(x)) for x in a["levels"]]), a["resampling"]
        ),
        sources=_OPS_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: it measured slower than light
        input_kind="tile",
    ),
    # --- bucket C, group C2: subdataset fns (timing-only) ---------------------
    # A plain GTiff corpus tile has no subdatasets, so neither fn produces a
    # comparable output: rst_subdatasets returns an empty map; rst_getsubdataset
    # finds no match. Both are TIMED (real work: metadata scan / open attempt)
    # but fingerprint-suppressed (fingerprint=False -> empty on both engines).
    # WHY pure-core-only (no spark-path): same as the map/struct accessors above —
    # a fingerprint-suppressed function's spark-path cell would be an uncomparable
    # timing-only `na`, so it is scoped to pure-core to capture timing without
    # spending the spark-path budget on a cell that can never be compared.
    "rst_subdatasets": FnSpec(
        "rst_subdatasets",
        "gbx_rst_subdatasets",
        "accessor",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: accessors.subdatasets(ds),
        col_fn=lambda t, a: rx.rst_subdatasets(t),
        sources=_ACCESSORS_LIGHT,
        heavy=False,
        core=False,
        fingerprint=False,
    ),
    # rst_getsubdataset: on a plain GTiff there is no subdataset, so the pyrx
    # core RAISES ValueError ("no subdataset named '0'"). That would surface as a
    # status=error row from the runner's per-fn try/catch. To time it WITHOUT a
    # noisy error, the bench core_fn swallows the expected "no subdataset" raise
    # and returns the empty map (timing-only, fingerprint suppressed).
    "rst_getsubdataset": FnSpec(
        "rst_getsubdataset",
        "gbx_rst_getsubdataset",
        "accessor",
        ("pure-core",),
        {"name": "0"},
        core_fn=lambda ds, a: _getsubdataset_timing(ds, a["name"]),
        col_fn=lambda t, a: rx.rst_getsubdataset(t, a["name"]),
        sources=_ACCESSORS_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        fingerprint=False,
    ),
    # --- bucket C, group C3: multi-tile-input functions (3) -------------------
    # rst_frombands / rst_combineavg / rst_merge each consume an ARRAY of tiles.
    # The corpus row gives ONE tile, so the runner SYNTHESIZES the multi-tile
    # input from it (bench.synth) and writes it to disk ONCE -> both engines read
    # byte-identical files (input_kind == "tile_array"). The pyrx runner opens the
    # synthesized files into a ds list and hands it to core_fn; the col_fn receives
    # the ARRAY<tile> column the runner built from the same synthesized tiles.
    #
    # All produce a raster tile -> raster fingerprint, full comparison, both modes:
    #   frombands  -> stack N single-band tiles into one N-band tile (band order =
    #                 array order); deterministic stack, byte-comparable grid.
    #   combineavg -> NoData-aware per-pixel mean of 2 ALIGNED copies; on aligned
    #                 inputs the mean is deterministic and the grid is comparable.
    #   merge      -> mosaic 2 OFFSET-origin copies into their union extent; the
    #                 union grid + placement is deterministic across engines.
    "rst_frombands": FnSpec(
        "rst_frombands",
        "gbx_rst_frombands",
        "format",
        _BOTH,
        {},
        # core_fn is fed a LIST of open datasets (the synthesized single-band
        # tiles, in band order). Pair each with its 0-based position as the band
        # index so the reducer's ascending sort preserves the array/band order.
        core_fn=lambda dss, a: agg_core.frombands_tiles(
            [(i, _ds_to_gtiff_bytes(ds)) for i, ds in enumerate(dss)]
        ),
        col_fn=lambda arr, a: rx.rst_frombands(arr),
        sources=_AGG_LIGHT,
        core=False,
        input_kind="tile_array",
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_combineavg": FnSpec(
        "rst_combineavg",
        "gbx_rst_combineavg",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.combineavg_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_combineavg(arr),
        sources=_AGG_LIGHT,
        core=False,
        heavy=False,
        input_kind="tile_array",
    ),
    # combine family: 6 stats (min/max/median/sum/stddev/count) — same structure as
    # rst_combineavg; input_kind="tile_array". None has a heavyweight level (it measured slower than light).
    "rst_combinemin": FnSpec(
        "rst_combinemin",
        "gbx_rst_combinemin",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.combine_min_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_combinemin(arr),
        sources=_AGG_LIGHT,
        core=False,
        heavy=False,
        input_kind="tile_array",
    ),
    "rst_combinemax": FnSpec(
        "rst_combinemax",
        "gbx_rst_combinemax",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.combine_max_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_combinemax(arr),
        sources=_AGG_LIGHT,
        core=False,
        heavy=False,
        input_kind="tile_array",
    ),
    "rst_combinemedian": FnSpec(
        "rst_combinemedian",
        "gbx_rst_combinemedian",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.combine_median_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_combinemedian(arr),
        sources=_AGG_LIGHT,
        core=False,
        heavy=False,
        input_kind="tile_array",
    ),
    "rst_combinesum": FnSpec(
        "rst_combinesum",
        "gbx_rst_combinesum",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.combine_sum_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_combinesum(arr),
        sources=_AGG_LIGHT,
        core=False,
        heavy=False,
        input_kind="tile_array",
    ),
    "rst_combinestddev": FnSpec(
        "rst_combinestddev",
        "gbx_rst_combinestddev",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.combine_stddev_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_combinestddev(arr),
        sources=_AGG_LIGHT,
        core=False,
        heavy=False,
        input_kind="tile_array",
    ),
    "rst_combinecount": FnSpec(
        "rst_combinecount",
        "gbx_rst_combinecount",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.combine_count_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_combinecount(arr),
        sources=_AGG_LIGHT,
        core=False,
        heavy=False,
        input_kind="tile_array",
    ),
    # rst_align_to: takes two tiles (source + reference) — no standard input_kind
    # for a two-tile function; fingerprint=False until the runner gains a
    # two-tile input_kind.  Sources are declared here.
    "rst_align_to": FnSpec(
        "rst_align_to",
        "gbx_rst_align_to",
        "format",
        ("pure-core",),
        {},
        core_fn=lambda ds, a: agg_core.align_to_tiles(
            _ds_to_gtiff_bytes(ds), _ds_to_gtiff_bytes(ds)
        ),
        col_fn=lambda t, a: rx.rst_align_to(t, t),
        sources=_AGG_LIGHT,
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    "rst_merge": FnSpec(
        "rst_merge",
        "gbx_rst_merge",
        "format",
        _BOTH,
        {},
        core_fn=lambda dss, a: agg_core.merge_tiles(
            [_ds_to_gtiff_bytes(ds) for ds in dss]
        ),
        col_fn=lambda arr, a: rx.rst_merge(arr),
        sources=_AGG_LIGHT,
        core=False,
        input_kind="tile_array",
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # --- bucket C, group C4: tiling fns -> a COLLECTION of tiles (5) ----------
    # rst_maketiles / rst_retile / rst_tooverlappingtiles / rst_separatebands /
    # rst_xyzpyramid each take ONE tile and emit MANY. They ride the default
    # input_kind == "tile" (a single open dataset), and the core_fn returns a
    # LIST of tile bytes, which the runner fingerprints with the new
    # `raster_collection` kind: tile COUNT (compared exactly) plus the pooled,
    # ORDER-INDEPENDENT agg stats over all output tiles' pixels.
    # rst_maketiles / rst_retile / rst_tooverlappingtiles / rst_separatebands have
    # udtf=True: their light implementation is a Python UDTF (col_fn raises
    # NotImplementedError with a LATERAL hint); udtf=True routes the spark-path
    # through SQL LATERAL instead of the scalar col_fn path (see FnSpec.udtf).
    # rst_xyzpyramid is modes=("pure-core",) only — it has NO spark-path leg and
    # therefore does NOT use udtf=True or LATERAL routing. Args are sized for the
    # 256/512-px corpus (e.g. retile 128x128 -> 4 tiles on 256).
    "rst_maketiles": FnSpec(
        "rst_maketiles",
        "gbx_rst_maketiles",
        "format",
        _BOTH,
        {"size_in_mb": 1},
        core_fn=lambda ds, a: tiling.make_tiles(ds, float(a["size_in_mb"])),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_TILING_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_retile": FnSpec(
        "rst_retile",
        "gbx_rst_retile",
        "format",
        _BOTH,
        {"tile_width": 128, "tile_height": 128},
        core_fn=lambda ds, a: tiling.retile(ds, a["tile_width"], a["tile_height"]),
        col_fn=lambda t, a: prx._light_rst_retile(t, a["tile_width"], a["tile_height"]),
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_TILING_LIGHT,
        core=False,
        heavy=False,
    ),
    "rst_tooverlappingtiles": FnSpec(
        "rst_tooverlappingtiles",
        "gbx_rst_tooverlappingtiles",
        "format",
        _BOTH,
        # overlap is a percentage (matches heavy); 25% -> step 96 on 128px tiles
        {"tile_width": 128, "tile_height": 128, "overlap": 25},
        core_fn=lambda ds, a: tiling.to_overlapping_tiles(
            ds, a["tile_width"], a["tile_height"], a["overlap"]
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_TILING_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_separatebands": FnSpec(
        "rst_separatebands",
        "gbx_rst_separatebands",
        "format",
        _BOTH,
        {},
        core_fn=lambda ds, a: tiling.separate_bands(ds),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_TILING_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # rst_xyzpyramid is a tile-in / collection-out generator: every emitted tile is
    # one rst_tilexyz render over the intersecting (z,x,y) set. Like rst_tilexyz,
    # the rendered bytes are render-engine-specific, so it runs pure-core-only with
    # its fingerprint suppressed: the render bytes are timed but never compared.
    "rst_xyzpyramid": FnSpec(
        "rst_xyzpyramid",
        "gbx_rst_xyzpyramid",
        "format",
        ("pure-core",),
        # zoom 10-11 (not 0-1): the corpus tiles are a small NYC extent, so at low
        # zoom the single whole-world (0,0,0) tile forces an enormous warp that
        # stalls in native GDAL. At z10-11 the extent maps to a handful of small,
        # cheap tiles (matches rst_tilexyz's high-zoom bench args).
        {"min_z": 10, "max_z": 11},
        # pyramid returns [{"z","x","y","bytes"}, ...]; project to the tile bytes
        # (raster_collection shape). Timing-only: fingerprint suppressed, so the
        # runner emits an empty fingerprint on both engines and the cell is `na`.
        core_fn=lambda ds, a: [
            d["bytes"] for d in xyz.pyramid(ds, a["min_z"], a["max_z"])
        ],
        col_fn=_lateral_only,  # a table function with no spark-path leg: kept callable, and naming the cause if called
        sources=_XYZ_LIGHT,
        core=False,
        fingerprint=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # rst_tileparent and rst_tileparent_agg build one parent web tile from its four child tiles; the array form and
    # the aggregate share one kernel (tileparent.build_parent). Like rst_tilexyz the child bytes depend on the render
    # stack, so both run pure-core-only, timed and never compared. The children are rendered once, outside the timing.
    "rst_tileparent": FnSpec(
        "rst_tileparent",
        "gbx_rst_tileparent",
        "format",
        ("pure-core",),
        {"z": 12, "x": 1205, "y": 1539},
        core_fn=lambda ds, a: tileparent.build_parent(_tileparent_children(ds, a)),
        col_fn=_lateral_only,  # takes an array of child tiles, not the corpus tile column: no spark-path leg
        sources=_XYZ_LIGHT + (_PYRX + "tileparent.py",),
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    "rst_tileparent_agg": FnSpec(
        "rst_tileparent_agg",
        "gbx_rst_tileparent_agg",
        "format",
        ("pure-core",),
        {"z": 12, "x": 1205, "y": 1539},
        core_fn=lambda ds, a: tileparent.build_parent(
            _tileparent_children(ds, a), fn="gbx_rst_tileparent_agg"
        ),
        col_fn=_lateral_only,  # an aggregate over child rows, not the corpus tile column: no spark-path leg
        sources=_XYZ_LIGHT + (_PYRX + "tileparent.py",),
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    # The terrain functions: a DEM tile in, heights packed in an image out. Timing-only like their imagery
    # twins: the bytes depend on the warp and encode stack, so they are timed, never compared. No JVM level.
    "rst_terrainxyz": FnSpec(
        "rst_terrainxyz",
        "gbx_rst_terrainxyz",
        "accessor",
        ("pure-core",),
        {"z": 12, "x": 1205, "y": 1539},
        core_fn=lambda ds, a: terrain.render_terrain_tile(
            ds, a["z"], a["x"], a["y"], "terrain-rgb", "PNG", 256, "bilinear", 0.0, 1.0
        )[0],
        col_fn=lambda t, a: rx.rst_terrainxyz(t, a["z"], a["x"], a["y"]),
        sources=_TERRAIN_LIGHT,
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    "rst_terrainpyramid": FnSpec(
        "rst_terrainpyramid",
        "gbx_rst_terrainpyramid",
        "format",
        ("pure-core",),
        {
            "min_z": 10,
            "max_z": 11,
        },  # as rst_xyzpyramid: a handful of small tiles over the corpus extent
        core_fn=lambda ds, a: [
            b
            for _z, _x, _y, b in terrain.iter_terrain_pyramid(
                ds,
                a["min_z"],
                a["max_z"],
                "terrain-rgb",
                "PNG",
                256,
                "bilinear",
                0.0,
                1.0,
            )
        ],
        col_fn=_lateral_only,  # a table function with no spark-path leg: kept callable, and naming the cause if called
        sources=_TERRAIN_LIGHT,
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    # rst_terraindecode reads a terrain image, not the corpus tile: it decodes one fixed 256 x 256 image (a ramp).
    "rst_terraindecode": FnSpec(
        "rst_terraindecode",
        "gbx_rst_terraindecode",
        "format",
        ("pure-core",),
        {"z": 12, "x": 1205, "y": 1539},
        core_fn=lambda ds, a: terrain.decode_to_gtiff(
            _terrain_bench_png(), a["z"], a["x"], a["y"], "terrain-rgb"
        ),
        col_fn=lambda t, a: rx.rst_terraindecode(
            F.lit(_terrain_bench_png()), a["z"], a["x"], a["y"]
        ),
        sources=_TERRAIN_LIGHT,
        core=False,
        fingerprint=False,
        heavy=False,
    ),
    # --- bucket B, group B-grid: DGGS functions (11) --------------------------
    # rst_h3_tessellate + the 10 rst_{h3,quadbin}_rastertogrid{avg,count,max,
    # median,min} functions map a raster into discrete-global-grid cells. They
    # ride the default input_kind == "tile" (a single open dataset) but their
    # core_fn returns a per-band list of cell records (not bytes, not scalars),
    # so each declares fingerprint_kind == "dggs_grid" to route the output through
    # fingerprint_dggs_grid (cell count + sorted signed-int64 cell-id hash +
    # order-independent agg over the per-cell measures). H3/quadbin cell ids are
    # PARITY-comparable across tiers (confirmed by the test_fingerprint parity
    # gate), so an identical cell-set hashes identically on both engines.
    #
    # Resolutions are sized for the small-extent corpus tiles (EPSG:4326 NYC,
    # 256/512 px at 0.0001 deg ~= 0.0256-deg extent on a 256px tile): H3 res 7
    # (~1.2 km hex edge) -> ~5 cells/band; quadbin res 15 (~0.011-deg cell) ->
    # ~12 cells/band. Both land a sane handful so the cell-set + agg compare
    # meaningfully. The raster is interpreted as EPSG:4326 lon/lat with NO
    # reprojection on BOTH tiers, so non-4326 corpus tiles feed their projected
    # origins as raw lon/lat identically across engines (consistent, by design).
    # --- H3 tessellation (tessellate.py): one tile per overlapping H3 cell ---
    # tessellate_h3 returns a FLAT list of (cellid, bytes); wrap it as a single
    # "band" ([result]) so _grid_records' per-band iteration sees the tuples.
    # The bytes carry no measure, so the dggs_grid fingerprint is count + hash
    # only (empty agg) -- still a full cell-set comparison.
    "rst_h3_tessellate": FnSpec(
        "rst_h3_tessellate",
        "gbx_rst_h3_tessellate",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: [tessellate.tessellate_h3(ds, a["resolution"])],
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_TESSELLATE_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # The default assignment (centroid + complete coverage) as its own case: the
    # entry above times covering in pure-core. Same drain + id-only fingerprint;
    # the args ride positionally into the LATERAL call in spark-path, and the heavy
    # dispatch (BenchDispatch "rst_h3_tessellate_centroid") uses the same values.
    "rst_h3_tessellate_centroid": FnSpec(
        "rst_h3_tessellate_centroid",
        "gbx_rst_h3_tessellate",
        "dggs",
        _BOTH,
        {"resolution": 7, "assignment": "centroid", "coverage": "complete"},
        core_fn=lambda ds, a: [
            list(
                tessellate.iter_tessellate(
                    ds,
                    a["resolution"],
                    "h3",
                    mode=a["assignment"],
                    coverage=a["coverage"],
                )
            )
        ],
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        sources=_TESSELLATE_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        variant_of="rst_h3_tessellate",
    ),
    # header-only scalar: the H3 resolution fitted to the centre pixel (no pixel I/O, no heavyweight level)
    "rst_h3_fitresolution": FnSpec(
        "rst_h3_fitresolution",
        "gbx_rst_h3_fitresolution",
        "accessor",
        _BOTH,
        {"rule": "not_larger"},
        core_fn=lambda ds, a: h3fit.fit_resolution_of(ds, a["rule"]),
        col_fn=lambda t, a: rx.rst_h3_fitresolution(t, F.lit(a["rule"])),
        sources=(_PYRX + "h3fit.py", _PYRX + "crs.py", _NODATA),
        core=False,
        heavy=False,  # no heavyweight level
    ),
    # --- H3 raster->grid aggregates (gridagg.py): {avg,count,max,median,min} ---
    "rst_h3_rastertogridavg": FnSpec(
        "rst_h3_rastertogridavg",
        "gbx_rst_h3_rastertogridavg",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "h3", "avg", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    "rst_h3_rastertogridcount": FnSpec(
        "rst_h3_rastertogridcount",
        "gbx_rst_h3_rastertogridcount",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "h3", "count", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    "rst_h3_rastertogridmax": FnSpec(
        "rst_h3_rastertogridmax",
        "gbx_rst_h3_rastertogridmax",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "h3", "max", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    "rst_h3_rastertogridmedian": FnSpec(
        "rst_h3_rastertogridmedian",
        "gbx_rst_h3_rastertogridmedian",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "h3",
            "median",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    "rst_h3_rastertogridmin": FnSpec(
        "rst_h3_rastertogridmin",
        "gbx_rst_h3_rastertogridmin",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "h3", "min", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    "rst_h3_rastertogridsum": FnSpec(
        "rst_h3_rastertogridsum",
        "gbx_rst_h3_rastertogridsum",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "h3", "sum", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    "rst_h3_rastertogridvariance": FnSpec(
        "rst_h3_rastertogridvariance",
        "gbx_rst_h3_rastertogridvariance",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "h3",
            "variance",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    "rst_h3_rastertogridstddev": FnSpec(
        "rst_h3_rastertogridstddev",
        "gbx_rst_h3_rastertogridstddev",
        "dggs",
        _BOTH,
        {"resolution": 7},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "h3",
            "stddev",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "H3.scala",),
        core=False,
        heavy=False,
    ),
    # --- quadbin raster->grid aggregates (gridagg.py) -------------------------
    "rst_quadbin_rastertogridavg": FnSpec(
        "rst_quadbin_rastertogridavg",
        "gbx_rst_quadbin_rastertogridavg",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "avg",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    "rst_quadbin_rastertogridcount": FnSpec(
        "rst_quadbin_rastertogridcount",
        "gbx_rst_quadbin_rastertogridcount",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "count",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    "rst_quadbin_rastertogridmax": FnSpec(
        "rst_quadbin_rastertogridmax",
        "gbx_rst_quadbin_rastertogridmax",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "max",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    "rst_quadbin_rastertogridmedian": FnSpec(
        "rst_quadbin_rastertogridmedian",
        "gbx_rst_quadbin_rastertogridmedian",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "median",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    "rst_quadbin_rastertogridmin": FnSpec(
        "rst_quadbin_rastertogridmin",
        "gbx_rst_quadbin_rastertogridmin",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "min",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    "rst_quadbin_rastertogridsum": FnSpec(
        "rst_quadbin_rastertogridsum",
        "gbx_rst_quadbin_rastertogridsum",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "sum",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    "rst_quadbin_rastertogridvariance": FnSpec(
        "rst_quadbin_rastertogridvariance",
        "gbx_rst_quadbin_rastertogridvariance",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "variance",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    "rst_quadbin_rastertogridstddev": FnSpec(
        "rst_quadbin_rastertogridstddev",
        "gbx_rst_quadbin_rastertogridstddev",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "quadbin",
            "stddev",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT + (_GRIDX + "Quadbin.scala",),
        core=False,
        heavy=False,
    ),
    # --- BNG raster->grid aggregates (gridagg.py): {avg,count,max,median,min} --
    # BNG cell ids are OS grid reference STRINGS (e.g. "TQ3080"), NOT Longs, so
    # these declare fingerprint_kind == "dggs_grid_str" -- the runner routes the
    # per-band grid output through fingerprint_dggs_grid_str (count + sorted STRING
    # id hash + agg), the string analogue of the H3/quadbin dggs_grid path. BNG is
    # 27700-native: raster_to_grid reprojects the tile to EPSG:27700 internally
    # before binning (unlike the 4326-native h3/quadbin), so the timing includes
    # that warp -- exactly as the heavy RST_BNG_RasterToGrid does.
    # Resolution 3 == "1km" (BNG.resolutionMap index 3); NEVER metres-as-Int. On
    # the small-extent corpus tiles a 1km cell lands a sane handful. col_fn mirrors
    # the h3/quadbin siblings (the light rst_bng_rastertogrid* wrappers are UDTFs
    # invoked via SQL LATERAL, so the col_fn is spark-path-filtered like its peers).
    "rst_bng_rastertogridavg": FnSpec(
        "rst_bng_rastertogridavg",
        "gbx_rst_bng_rastertogridavg",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "bng", "avg", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    "rst_bng_rastertogridcount": FnSpec(
        "rst_bng_rastertogridcount",
        "gbx_rst_bng_rastertogridcount",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "bng",
            "count",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    "rst_bng_rastertogridmax": FnSpec(
        "rst_bng_rastertogridmax",
        "gbx_rst_bng_rastertogridmax",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "bng", "max", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    "rst_bng_rastertogridmedian": FnSpec(
        "rst_bng_rastertogridmedian",
        "gbx_rst_bng_rastertogridmedian",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "bng",
            "median",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    "rst_bng_rastertogridmin": FnSpec(
        "rst_bng_rastertogridmin",
        "gbx_rst_bng_rastertogridmin",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "bng", "min", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    "rst_bng_rastertogridsum": FnSpec(
        "rst_bng_rastertogridsum",
        "gbx_rst_bng_rastertogridsum",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds, a["resolution"], "bng", "sum", coverage="sparse", assignment="centroid"
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    "rst_bng_rastertogridvariance": FnSpec(
        "rst_bng_rastertogridvariance",
        "gbx_rst_bng_rastertogridvariance",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "bng",
            "variance",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    "rst_bng_rastertogridstddev": FnSpec(
        "rst_bng_rastertogridstddev",
        "gbx_rst_bng_rastertogridstddev",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: gridagg.raster_to_grid(
            ds,
            a["resolution"],
            "bng",
            "stddev",
            coverage="sparse",
            assignment="centroid",
        ),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_GRIDAGG_LIGHT
        + (
            _BNG_LIB,
            _GRIDX + "BNG.scala",
        ),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    # --- quadbin + BNG tessellation (tessellate.py): one tile per overlapping cell
    # Mirror rst_h3_tessellate: the core_fn wraps the FLAT list of (cellid, bytes)
    # tuples as a single "band" ([...]) so _grid_records' per-band iteration sees
    # the tuples; the bytes carry no measure, so the fingerprint is count + hash
    # only (empty agg). quadbin ids are Longs (dggs_grid); BNG ids are STRINGS
    # (dggs_grid_str). BNG tessellate reprojects the tile to EPSG:27700 internally
    # (timing includes that warp). The BNG tessellate has no heavyweight level (it measured no faster than light).
    "rst_quadbin_tessellate": FnSpec(
        "rst_quadbin_tessellate",
        "gbx_rst_quadbin_tessellate",
        "dggs",
        _BOTH,
        {"resolution": 15},
        core_fn=lambda ds, a: [
            list(tessellate.iter_tessellate_quadbin(ds, a["resolution"]))
        ],
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_TESSELLATE_LIGHT
        + (
            _QUADBIN_LIB,
            _GRIDX + "Quadbin.scala",
        ),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_bng_tessellate": FnSpec(
        "rst_bng_tessellate",
        "gbx_rst_bng_tessellate",
        "dggs",
        _BOTH,
        {"resolution": 3},
        core_fn=lambda ds, a: [
            list(tessellate.iter_tessellate_bng(ds, a["resolution"]))
        ],
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid_str",
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        sources=_TESSELLATE_LIGHT + (_BNG_LIB,),
        gb_tile=True,
        core=False,
        heavy=False,
    ),
    # --- bucket B, group B-vec: vector-out functions (2) ----------------------
    # rst_contour (contour LINES) + rst_polygonize (POLYGONS) emit a set of
    # vector features (geometry + per-feature value). Their core_fn returns a
    # list of {"geom_wkb", "value"} (contour) / (geom_wkb, value) tuples
    # (polygonize) -- neither bytes nor scalars -- so each declares
    # fingerprint_kind == "vector" to route the output through fingerprint_vector
    # (feature COUNT + total measure [line length for lines, polygon area for
    # polygons, by geometry type] + order-independent agg over the attributes).
    #
    # Heavy arg defaults matched exactly: contour rides FIXED_LEVELS (the heavy
    # ContourGenerateEx FIXED_LEVELS path), so the bench uses explicit fixed
    # levels [0.2, 0.4, 0.6, 0.8] -- the float32 corpus band is ~[0, 1], so
    # these span its value range and trace a handful of contour LineStrings.
    # polygonize rides band 1 + connectedness 4 (its defaults). The contour
    # `interval`/`base`/`attr_field` ride the binding defaults (0.0/0.0/"elev");
    # with non-empty levels `interval`/`base` are ignored on both engines.
    "rst_contour": FnSpec(
        "rst_contour",
        "gbx_rst_contour",
        "vector",
        _BOTH,
        {"levels": [0.2, 0.4, 0.6, 0.8]},
        core_fn=lambda ds, a: _engine_features(
            "gbx_rst_contour",
            {
                "levels": a["levels"],
                "interval": 0.0,
                "base": 0.0,
                "attr_field": "elev",
            },
        )(ds),
        col_fn=lambda t, a: rx.rst_contour(
            t, F.array(*[F.lit(float(v)) for v in a["levels"]])
        ),
        fingerprint_kind="vector",
        # Reads every pixel to trace iso-lines and emits geometry rows, not an output
        # tile: the disposition sampler finds no tile struct, so pin it explicitly
        # (same rationale as rst_polygonize -> materialized). Without this it would
        # sample-classify as "deferred" (no raster field) despite reading all pixels.
        virtual_disposition="materialized",
        # GDAL's contour generator and the lightweight marching-squares segmenter
        # produce the same iso-lines but split them into segments differently, so
        # per-segment measures/attrs spread ~1.5%. That is an inherent algorithm
        # difference, not a parity bug -- a 2% per-fn tol absorbs it without
        # loosening the strict global tol for any other function.
        rel_tol=0.02,
        sources=_ANALYSIS_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    "rst_polygonize": FnSpec(
        "rst_polygonize",
        "gbx_rst_polygonize",
        "vector",
        _BOTH,
        {"band": 1, "connectedness": 4},
        core_fn=lambda ds, a: _engine_features(
            "gbx_rst_polygonize",
            {"band": a["band"], "connectedness": a["connectedness"]},
        )(ds),
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        udtf=True,  # light impl is a UDTF -> spark-path via SQL LATERAL (see FnSpec.udtf)
        # Reads every pixel to vectorize and emits geometry rows, not an output tile:
        # the disposition sampler finds no tile-struct column, so we pin it explicitly.
        virtual_disposition="materialized",
        fingerprint_kind="vector",
        sources=_FEATURES_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
    ),
    # --- bucket D: geometry-in constructors (3) -------------------------------
    # rst_rasterize / rst_gridfrompoints / rst_dtmfromgeoms take GEOMETRY input and
    # PRODUCE a raster. No single literal geometry is in-extent across the multi-CRS
    # corpus, so they ride input_kind == "geometry": the runner hands core_fn(ds,
    # args, geom) the tile's GeometrySet (boxes / points / zpoints as WKB + burn
    # values, in the tile CRS, deterministic + identical across both engines via
    # geometry.json). The extent / size / srid come from the SAME tile ds the
    # geometry was derived from, so the burn grid aligns with the source tile on
    # every CRS and the heavy tier (reading identical geometry + the same extent
    # from the same tile) produces a pixel-comparable raster. Pure-core-only: the
    # spark-path tile DataFrame carries no geometry column.
    #
    # rst_rasterize is SINGLE-geometry (the binding + heavy execute both take ONE
    # geom_wkb + value), so the bench burns the FIRST corpus box. gridfrompoints /
    # dtmfromgeoms take an ARRAY of points, so the bench feeds the whole point set.
    "rst_rasterize": FnSpec(
        "rst_rasterize",
        "gbx_rst_rasterize",
        "vector",
        ("pure-core",),
        {},
        core_fn=lambda ds, a, g: features.rasterize_geom(
            g.boxes[0][0], g.boxes[0][1], *_tile_extent_size_srid(ds)
        ),
        # spark-path is mode-filtered out (geometry-in, pure-core only); the col_fn
        # is here only for the FnSpec contract (callable). The static box / value
        # are unused at runtime.
        col_fn=lambda t, a: rx.rst_rasterize(
            F.lit(b""),
            F.lit(0.0),
            F.lit(0.0),
            F.lit(0.0),
            F.lit(1.0),
            F.lit(1.0),
            F.lit(1),
            F.lit(1),
            F.lit(4326),
        ),
        input_kind="geometry",
        sources=_FEATURES_LIGHT,
        core=False,
        heavy=False,
    ),
    # max_pts is a LARGE sentinel (>= any corpus point count) so the lightweight
    # IDW uses ALL points -- NOT a nearest-k subset. This is required for parity:
    # the heavy tier runs ``gdal_grid invdist:power=p:max_points=m`` with NO search
    # radius, and gdal_grid's plain ``invdist`` ignores ``max_points`` unless a
    # search radius is set (radius1=radius2=0 => interpolate from every point). The
    # lightweight ``idw_grid`` instead does a true nearest-``max_pts`` cKDTree
    # selection. Feeding max_pts=12 to both therefore fed DIFFERENT effective point
    # sets (heavy: all 64; light: nearest 12) -> a ~13-27% grid divergence that is
    # an artifact of mismatched neighbor selection, not an algorithm bug. Clamping
    # max_pts to the full point set makes both tiers IDW over the same points with
    # the identical Sum(v_i/d_i^p)/Sum(1/d_i^p) formula, so the grids agree.
    "rst_gridfrompoints": FnSpec(
        "rst_gridfrompoints",
        "gbx_rst_gridfrompoints",
        "vector",
        ("pure-core",),
        {"power": 2.0, "max_pts": 1000000},
        core_fn=lambda ds, a, g: tin.idw_grid(
            tin.points_xy_from_wkb([wkb for wkb, _ in g.points]),
            [v for _, v in g.points],
            *_tile_extent_size_srid(ds),
            power=a["power"],
            max_pts=a["max_pts"],
        ),
        col_fn=lambda t, a: rx.rst_gridfrompoints(
            F.array(),
            F.array(),
            F.lit(0.0),
            F.lit(0.0),
            F.lit(1.0),
            F.lit(1.0),
            F.lit(1),
            F.lit(1),
            F.lit(4326),
            a["power"],
            a["max_pts"],
        ),
        input_kind="geometry",
        sources=_TIN_LIGHT,
        core=False,
        heavy=False,
    ),
    "rst_dtmfromgeoms": FnSpec(
        "rst_dtmfromgeoms",
        "gbx_rst_dtmfromgeoms",
        "vector",
        ("pure-core",),
        # breaklines=None + tolerances=0.0 (scipy Delaunay is unconstrained, so
        # tolerances have no analogue; mirrored on the heavy side as 0.0).
        {"no_data": -9999.0},
        core_fn=lambda ds, a, g: tin.delaunay_dtm(
            tin.points_xyz_from_wkb(g.zpoints),
            None,
            *_tile_extent_size_srid(ds),
            no_data=a["no_data"],
        ),
        col_fn=lambda t, a: rx.rst_dtmfromgeoms(
            F.array(),
            F.array(),
            F.lit(0.0),
            F.lit(0.0),
            F.lit(0.0),
            F.lit(0.0),
            F.lit(1.0),
            F.lit(1.0),
            F.lit(1),
            F.lit(1),
            F.lit(4326),
            a["no_data"],
        ),
        input_kind="geometry",
        sources=_TIN_LIGHT,
        core=False,
        heavy=False,
    ),
    # --- bucket A: the 7 *_agg aggregators (Spark groupBy aggregate harness) ----
    # Each reduces a GROUP of rows to ONE output tile via a real Spark
    # df.groupBy(key).agg(col_fn(...)). There is no single-row pure-core analogue of
    # a UDAF, so these are spark-path ONLY. The runner's aggregate branch builds the
    # input DataFrame + a `key`, runs the grouped aggregate, and yields TWO signals:
    #   CONSISTENCY: a FIXED deterministic group (single key, small N) aggregates to
    #     ONE out tile -> raster fingerprint (heavy vs light compared in P4.4). The
    #     group is byte-identical across tiers (the tile aggregators reuse the SAME
    #     synthesized tiles the C3 fns read; the geometry aggregators reuse the SAME
    #     per-tile GeometrySet -- write-once-read-both via _synth / geometry.json).
    #   PERF: the scaled groupBy timed via the existing noop-write timing.
    #
    # The four TILE aggregators ride input_kind == "tile_aggregate": the harness
    # builds a (tile[, band_index]) DataFrame from the synth recipe's tiles, keys
    # them into one group, and aggregates. combineavg over ALIGNED copies (synth
    # combineavg), merge over OFFSET copies (synth merge), frombands/derivedband
    # over the per-band split (synth frombands; each band tile is one group row).
    # frombands_agg REQUIRES a per-row band_index INT (0,1,...) so both tiers' agg
    # sorts ascending; derivedband_agg rides the same fixed mean-bands pyfunc as the
    # non-agg rst_derivedband (_DERIVEDBAND_PYFUNC / _DERIVEDBAND_FUNC_NAME).
    #
    # The three GEOMETRY aggregators ride input_kind == "geometry_aggregate": the
    # harness builds rows of (geom_wkb, value[, ...]) from the tile's GeometrySet
    # (boxes for rasterize_agg, points for gridfrompoints_agg, zpoints + NULL
    # breaklines for dtmfromgeoms_agg), keys them into one group, and supplies the
    # extent/size/srid as per-group constants read from the source tile. gridfrom-
    # points_agg power=2.0/max_pts=12; dtmfromgeoms_agg tolerances=0.0 (unconstrained
    # Delaunay; breaklines NULL on both tiers).
    "rst_combineavg_agg": FnSpec(
        "rst_combineavg_agg",
        "gbx_rst_combineavg_agg",
        "format",
        ("spark-path",),
        {},
        # col_fn receives the tile struct column; the harness wires the groupBy.
        col_fn=lambda t, a: prx._light_rst_combineavg_agg(t),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        input_kind="tile_aggregate",
        sources=_AGG_LIGHT + (_PYRX_SERDE,),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_merge_agg": FnSpec(
        "rst_merge_agg",
        "gbx_rst_merge_agg",
        "format",
        ("spark-path",),
        {},
        col_fn=lambda t, a: prx._light_rst_merge_agg(t),
        core_fn=lambda t, a: t,
        input_kind="tile_aggregate",
        sources=_AGG_LIGHT + (_PYRX_SERDE,),
        core=False,
        heavy=False,
    ),
    "rst_frombands_agg": FnSpec(
        "rst_frombands_agg",
        "gbx_rst_frombands_agg",
        "format",
        ("spark-path",),
        {},
        # col_fn takes (tile, band_index); the harness adds the band_index column.
        col_fn=lambda t, a, bi: prx._light_rst_frombands_agg(t, bi),
        core_fn=lambda t, a: t,
        input_kind="tile_aggregate",
        sources=_AGG_LIGHT + (_PYRX_SERDE,),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_derivedband_agg": FnSpec(
        "rst_derivedband_agg",
        "gbx_rst_derivedband_agg",
        "format",
        ("spark-path",),
        # the fixed mean-bands pyfunc (same body the non-agg rst_derivedband rides),
        # hardcoded identically here and in the Scala dispatch.
        {"python_func": _DERIVEDBAND_PYFUNC, "func_name": _DERIVEDBAND_FUNC_NAME},
        col_fn=lambda t, a: prx._light_rst_derivedband_agg(
            t, a["python_func"], a["func_name"]
        ),
        core_fn=lambda t, a: t,
        input_kind="tile_aggregate",
        sources=_DERIVEDBAND_LIGHT + _AGG_LIGHT + (_PYRX_SERDE,),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_rasterize_agg": FnSpec(
        "rst_rasterize_agg",
        "gbx_rst_rasterize_agg",
        "vector",
        ("spark-path",),
        {},
        # col_fn takes (geom_wkb, value, xmin, ymin, xmax, ymax, w, h, srid); the
        # harness supplies the geometry columns + the per-group extent constants.
        col_fn=lambda g, v, ext, a: prx._light_rst_rasterize_agg(
            g, v, ext[0], ext[1], ext[2], ext[3], ext[4], ext[5], ext[6]
        ),
        core_fn=lambda t, a: t,
        input_kind="geometry_aggregate",
        sources=_AGG_LIGHT + (_PYRX_SERDE,),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # max_pts is the same large sentinel as the non-agg rst_gridfrompoints (see the
    # comment there): heavy gdal_grid ``invdist`` with no radius uses ALL points, so
    # the lightweight side must too, or the grids diverge by the neighbor-selection
    # artifact rather than agreeing under identical IDW math.
    "rst_gridfrompoints_agg": FnSpec(
        "rst_gridfrompoints_agg",
        "gbx_rst_gridfrompoints_agg",
        "vector",
        ("spark-path",),
        {"power": 2.0, "max_pts": 1000000},
        col_fn=lambda g, v, ext, a: prx._light_rst_gridfrompoints_agg(
            g,
            v,
            ext[0],
            ext[1],
            ext[2],
            ext[3],
            ext[4],
            ext[5],
            ext[6],
            a["power"],
            a["max_pts"],
        ),
        core_fn=lambda t, a: t,
        input_kind="geometry_aggregate",
        sources=_TIN_LIGHT + (_PYRX_SERDE,),
        core=False,
        heavy=False,
    ),
    "rst_dtmfromgeoms_agg": FnSpec(
        "rst_dtmfromgeoms_agg",
        "gbx_rst_dtmfromgeoms_agg",
        "vector",
        ("spark-path",),
        # breaklines NULL on both tiers; tolerances 0.0 (scipy Delaunay is
        # unconstrained, so tolerances have no analogue -- mirrored heavy as 0.0).
        {"merge_tolerance": 0.0, "snap_tolerance": 0.0, "no_data": -9999.0},
        col_fn=lambda g, v, ext, a: prx._light_rst_dtmfromgeoms_agg(
            g,
            F.lit(None).cast("array<binary>"),
            a["merge_tolerance"],
            a["snap_tolerance"],
            ext[0],
            ext[1],
            ext[2],
            ext[3],
            ext[4],
            ext[5],
            ext[6],
            a["no_data"],
        ),
        core_fn=lambda t, a: t,
        input_kind="geometry_aggregate",
        sources=_TIN_LIGHT + (_PYRX_SERDE,),
        core=False,
        heavy=False,
    ),
    # rst_h3_rasterize_agg: a GRID aggregator -- rows of (cellid LONG, value
    # DOUBLE) grouped -> one GTiff tile per group, burning each H3 cell's centroid
    # pixel onto an EXPLICIT, hardcoded grid. Rides input_kind == "h3_aggregate":
    # the harness builds rows of (cellid, value) from the fixed deterministic cell
    # set (h3_rasterize_cells) and supplies the explicit grid constants
    # (_H3RAGG_GRID) baked into args. The light + heavy tiers burn the SAME cell
    # set onto the SAME canvas, so the consistency fingerprint is cross-tier
    # comparable (the masks match exactly -- see test_h3_rasterize_parity.py). The
    # cell recipe + grid constants are mirrored EXACTLY in BenchDispatch.scala.
    # value OMITTED (value=None below, an untyped NULL) -> presence mask (burns 1.0);
    # mode "centroids"; kring_pad 1 (the grid was snapped with kring_pad=1, so the
    # explicit extent already covers it). The streamed `value` column is NOT passed:
    # a typed all-null DOUBLE column is data to the light tier (it burns NaN), only
    # an omitted value is the mask.
    "rst_h3_rasterize_agg": FnSpec(
        "rst_h3_rasterize_agg",
        "gbx_rst_h3_rasterize_agg",
        "dggs",
        ("spark-path",),
        {
            "grid": _H3RAGG_GRID,  # (xmin, ymin, xmax, ymax, width, height, srid)
            "pixel_size": _H3RAGG_PIXEL_SIZE,
            "mode": _H3RAGG_MODE,
            "kring_pad": _H3RAGG_KRING_PAD,
        },
        # col_fn takes (cellid_col, value_col, args); the harness streams the
        # (cellid, value) rows and the explicit grid rides in args. The value is
        # passed OMITTED (not `v`, a typed all-null column) -> presence mask (1.0).
        # Grid passed explicitly (NOT auto-derived per tier).
        col_fn=lambda cid, v, a: prx._light_rst_h3_rasterize_agg(
            cid,
            value=None,
            out_srid=F.lit(a["grid"][6]),
            pixel_size=F.lit(a["pixel_size"]),
            xmin=F.lit(a["grid"][0]),
            ymin=F.lit(a["grid"][1]),
            xmax=F.lit(a["grid"][2]),
            ymax=F.lit(a["grid"][3]),
            width=F.lit(a["grid"][4]),
            height=F.lit(a["grid"][5]),
            mode=F.lit(a["mode"]),
            kring_pad=F.lit(a["kring_pad"]),
        ),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        input_kind="h3_aggregate",
        # Float burn order can differ across tiers, but the burn is a discrete LUT
        # lookup (a repeated cell burns its largest value, identical both tiers),
        # so the masks/values are exact -- keep the global tol. Loosen only if the
        # cluster run shows a near-miss.
        sources=_CELLRASTER_LIGHT
        + (
            _PYRX_SERDE,
            _HEAVY + "agg/RST_H3_RasterizeAgg.scala",
            _GRIDX + "H3.scala",
        ),
        core=False,
    ),
    # rst_quadbin_rasterize_agg: a GRID aggregator like rst_h3_rasterize_agg, but
    # unlike H3 (which passes an EXPLICIT hardcoded grid) the quadbin aggregator
    # streams (cellid LONG, value DOUBLE) rows from the fixed deterministic cell
    # set (quadbin_rasterize_cells) and uses the 2-arg overload that AUTO-DERIVES
    # the 4326 grid from that cell set -- deterministic given the fixed set, so the
    # burn is reproducible and cross-tier comparable. value OMITTED -> presence mask
    # (1.0), not the streamed all-null column. Rides input_kind == "grid_aggregate"
    # (the harness streams the LONG cell rows). Cell recipe mirrored EXACTLY in
    # BenchDispatch.scala.
    "rst_quadbin_rasterize_agg": FnSpec(
        "rst_quadbin_rasterize_agg",
        "gbx_rst_quadbin_rasterize_agg",
        "dggs",
        ("spark-path",),
        {},
        # col_fn takes (cellid_col, value_col, args); 2-arg overload auto-derives
        # the grid from the streamed cell set (NOT an explicit grid like H3). The
        # value is omitted (the presence mask), not the streamed all-null column.
        col_fn=lambda cid, v, a: prx._light_rst_quadbin_rasterize_agg(cid, value=None),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        input_kind="grid_aggregate",
        sources=_CELLRASTER_LIGHT
        + (
            _QUADBIN_LIB,
            _PYRX_SERDE,
            _HEAVY + "agg/RST_Quadbin_RasterizeAgg.scala",
            _GRIDX + "Quadbin.scala",
        ),
        core=False,
    ),
    # rst_bng_rasterize_agg: a GRID aggregator streaming (cellid STRING, value
    # DOUBLE) rows from the fixed deterministic BNG cell set (bng_rasterize_cells);
    # cellid is an OS grid reference STRING (not a Long). The 2-arg overload
    # auto-derives the 27700-native grid from the cell set (srid forced to 27700).
    # value OMITTED -> presence mask (1.0). Rides input_kind == "grid_aggregate" (the
    # harness streams STRING cell rows for BNG). The consistency fingerprint is a
    # raster (the burned tile), so no dggs_grid_str is needed here -- only the
    # rastertogrid/tessellate fns emit string cell-id fingerprints. Cell recipe
    # mirrored EXACTLY in BenchDispatch.scala (res-3 London, kRing k=3).
    "rst_bng_rasterize_agg": FnSpec(
        "rst_bng_rasterize_agg",
        "gbx_rst_bng_rasterize_agg",
        "dggs",
        ("spark-path",),
        {},
        col_fn=lambda cid, v, a: prx._light_rst_bng_rasterize_agg(cid, value=None),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        input_kind="grid_aggregate",
        sources=_CELLRASTER_LIGHT
        + (
            _BNG_LIB,
            _PYRX_SERDE,
            _HEAVY + "agg/RST_BNG_RasterizeAgg.scala",
            _GRIDX + "BNG.scala",
        ),
        core=False,
    ),
    # --- Custom-grid raster functions ---
    # The 10 custom-grid raster functions: 8 rastertogrid aggs, tessellate, and
    # rasterize_agg.  These require a custom-grid struct argument (from
    # gbx_custom_grid(...)) that the bench runner's udtf-LATERAL SQL renderer
    # cannot yet represent as a scalar literal — the ``_udtf_lateral_sql`` helper
    # renders args from fs.args.values() via ``_sql_literal``, which only handles
    # simple scalars (int/float/str/bool).  The FnSpecs are registered here with
    # their correct ``sources`` tuples (for change-aware benchmarking) and
    # ``fingerprint=False`` (timing-only; no cross-engine comparison) until the
    # bench framework is extended to support struct-literal grid arguments.
    # The ``col_fn`` uses prx.rst_custom_rastertogrid* which raises NotImplementedError
    # (correct: these are UDTF-only); the ``core_fn`` placeholder is never invoked
    # because core=False.
    "rst_custom_rastertogridavg": FnSpec(
        "rst_custom_rastertogridavg",
        "gbx_rst_custom_rastertogridavg",
        "dggs",
        ("spark-path",),
        {"resolution": 1},  # resolution only; grid struct not yet bench-renderable
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,  # grid struct arg not yet supported in _udtf_lateral_sql
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_rastertogridcount": FnSpec(
        "rst_custom_rastertogridcount",
        "gbx_rst_custom_rastertogridcount",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_rastertogridmax": FnSpec(
        "rst_custom_rastertogridmax",
        "gbx_rst_custom_rastertogridmax",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_rastertogridmin": FnSpec(
        "rst_custom_rastertogridmin",
        "gbx_rst_custom_rastertogridmin",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_rastertogridmedian": FnSpec(
        "rst_custom_rastertogridmedian",
        "gbx_rst_custom_rastertogridmedian",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_rastertogridsum": FnSpec(
        "rst_custom_rastertogridsum",
        "gbx_rst_custom_rastertogridsum",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_rastertogridvariance": FnSpec(
        "rst_custom_rastertogridvariance",
        "gbx_rst_custom_rastertogridvariance",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_rastertogridstddev": FnSpec(
        "rst_custom_rastertogridstddev",
        "gbx_rst_custom_rastertogridstddev",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_GRIDAGG_LIGHT + (_PYGX + "_custom.py",),
        core=False,
    ),
    "rst_custom_tessellate": FnSpec(
        "rst_custom_tessellate",
        "gbx_rst_custom_tessellate",
        "dggs",
        ("spark-path",),
        {"resolution": 1},
        core_fn=lambda ds, a: None,
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        fingerprint_kind="dggs_grid",
        udtf=True,
        fingerprint=False,
        sources=_TESSELLATE_LIGHT + (_PYGX + "_custom.py",),
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    # rst_custom_rasterize_agg: like rst_bng_rasterize_agg/rst_quadbin_rasterize_agg,
    # a GRID aggregator that needs a custom-grid struct.  The col_fn passes the
    # fixed grid (custom_grid_column) as a struct literal and the value OMITTED (the
    # presence mask, like h3/quadbin/bng); the harness streams the custom cell set
    # (custom_rasterize_cells).  fingerprint=False (timing-only): the heavyweight
    # BenchDispatch has no custom-grid branch to compare against.
    "rst_custom_rasterize_agg": FnSpec(
        "rst_custom_rasterize_agg",
        "gbx_rst_custom_rasterize_agg",
        "dggs",
        ("spark-path",),
        {},
        col_fn=lambda cid, v, a: prx._light_rst_custom_rasterize_agg(
            cid, custom_grid_column(), value=None
        ),
        core_fn=lambda t, a: t,
        input_kind="grid_aggregate",
        fingerprint=False,
        sources=_CELLRASTER_LIGHT
        + (
            _PYRX_SERDE,
            _HEAVY + "agg/RST_Custom_RasterizeAgg.scala",
            _PYGX + "_custom.py",
        ),
        core=False,
    ),
    # --- cellfill grouped aggregators (gbx_<grid>_cellfill) -------------------
    # Four grouped aggregators that stream (cellid, value) rows and return the
    # NULL-filled cell set. Unlike the rasterize_aggs (which burn onto a tile ->
    # raster fingerprint), cellfill returns a FLAT (cellid, value) collection:
    # the heavy tier as ARRAY<STRUCT<cellid, value>> (CellFill.toArrayData) and
    # the light tier as the BINARY encoding of the same list (pygx/_cellfill.encode).
    # Both decode to the identical [(cellid, value)] result (same fill core, same
    # deterministic input), so they are compared through the dggs cell-set
    # fingerprint (cell count + sorted cell-id hash + order-independent agg over
    # filled values) -- NOT the raster fingerprint. Cross-tier cell-set identity
    # is proven by the cellfill parity tests. They ride input_kind ==
    # "grid_aggregate" (the harness streams the fixed (cellid, value) corpus,
    # which CONTAINS NULLs so the fill does real work -- see cellfill_cells above)
    # and are spark-path-only (grouped UDAF; no single-row pure-core analogue).
    # fingerprint_kind "cellfill" (H3/quadbin -> LONG ids -> dggs_grid) or
    # "cellfill_str" (BNG -> the light BINARY decodes to internal Long ids that
    # the runner re-renders to OS grid strings to match the heavy STRING ids ->
    # dggs_grid_str). k=1/method='mean'/power=2.0 defaults on both tiers.
    "h3_cellfill": FnSpec(
        "h3_cellfill",
        "gbx_h3_cellfill",
        "dggs",
        ("spark-path",),
        {},
        col_fn=lambda cid, v, a: pgx._light_h3_cellfill(cid, v),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        input_kind="grid_aggregate",
        fingerprint_kind="cellfill",
        sources=_CELLFILL_CORE_LIGHT
        + _CELLFILL_CORE_HEAVY
        + (
            _GRIDX_ROOT + "h3/H3_CellFill.scala",
            _GRIDX + "H3.scala",
        ),
        core=False,
    ),
    "quadbin_cellfill": FnSpec(
        "quadbin_cellfill",
        "gbx_quadbin_cellfill",
        "dggs",
        ("spark-path",),
        {},
        col_fn=lambda cid, v, a: pgx._light_quadbin_cellfill(cid, v),
        core_fn=lambda t, a: t,
        input_kind="grid_aggregate",
        fingerprint_kind="cellfill",
        sources=_CELLFILL_CORE_LIGHT
        + _CELLFILL_CORE_HEAVY
        + (
            _QUADBIN_LIB,
            _GRIDX + "Quadbin.scala",
        ),
        core=False,
    ),
    "bng_cellfill": FnSpec(
        "bng_cellfill",
        "gbx_bng_cellfill",
        "dggs",
        ("spark-path",),
        {},
        col_fn=lambda cid, v, a: pgx._light_bng_cellfill(cid, v),
        core_fn=lambda t, a: t,
        input_kind="grid_aggregate",
        fingerprint_kind="cellfill_str",
        sources=_CELLFILL_CORE_LIGHT
        + _CELLFILL_CORE_HEAVY
        + (
            _BNG_LIB,
            _GRIDX_ROOT + "bng/BNG_CellFill.scala",
            _GRIDX + "BNG.scala",
        ),
        core=False,
    ),
    # custom_cellfill is TIMING-ONLY (fingerprint=False): like rst_custom_rasterize_agg,
    # it needs a custom-grid STRUCT column (gbx_custom_grid(...)) alongside (cellid,
    # value), which the grid_aggregate harness cannot stream (it carries only the
    # cellid + value columns -- same limitation as the custom raster aggregators).
    # The grid struct is passed as F.lit(None) so the col_fn is callable for the
    # FnSpec contract and timing leg; it is never fingerprint-compared. Full-parity
    # awaits the bench framework carrying a struct-literal grid column.
    "custom_cellfill": FnSpec(
        "custom_cellfill",
        "gbx_custom_cellfill",
        "dggs",
        ("spark-path",),
        {},
        col_fn=lambda cid, v, a: pgx._light_custom_cellfill(cid, v, F.lit(None)),
        core_fn=lambda t, a: t,
        input_kind="grid_aggregate",
        fingerprint=False,  # grid struct arg not yet streamable by grid_aggregate
        sources=_CELLFILL_CORE_LIGHT
        + _CELLFILL_CORE_HEAVY
        + (
            _CUSTOM_LIB,
            _GRIDX_ROOT + "custom/Custom_CellFill.scala",
            _GRIDX + "CustomGridSystem.scala",
        ),
        core=False,
    ),
    # --- DEFERRED grid-scalar functions (NOT benched this pass) ----------------
    # gbx_quadbin_kloop, gbx_custom_kloop, gbx_custom_distance are deliberately NOT
    # given FnSpecs here. They are trivial pure cell-index math -- a Chebyshev
    # k-ring hollow loop (kloop) and a cell-to-cell Chebyshev distance -- with NO
    # raster decode, GDAL, or I/O cost. A light-vs-heavy perf gap on pure integer
    # index arithmetic is not a deprecation risk (both tiers do the same O(k) /
    # O(1) work), so the perf-parity gate does not need them. Benching them would
    # require a NEW grid-scalar corpus (deterministic cell ids as a scalar input),
    # a new scalar input_kind, and runner/heavy-dispatch support for that shape --
    # a bench-framework item, deferred. (This is the whole quadbin/custom kloop +
    # custom distance family; the cellfill aggregators above ARE benched because
    # they carry real grouped-shuffle + fill cost worth comparing.)
    # --- VectorX (pyvx/vectorx) functions ---
    # Already-benched ST functions (MVT, TIN families).
    # st_asmvt is a grouped-aggregate MVT encoder, so it is benched via the
    # geometry_aggregate path (groupBy().agg(...)) — NOT as a scalar (a scalar
    # col_fn would raise AnalysisException invoking a grouped-agg UDF). Its full
    # light-vs-heavy parity bench is the dedicated --mvt-only leg; this FnSpec
    # keeps it in the registered-function coverage set with the correct shape.
    "st_asmvt": FnSpec(
        "st_asmvt",
        "gbx_st_asmvt",
        "vector",
        ("spark-path",),
        {"layer_name": "features"},
        col_fn=lambda g, v, ext, a: pyvx._light_st_asmvt(
            g, F.lit(None), F.lit(a["layer_name"])
        ),
        core_fn=lambda ds, a: None,  # spark-path only
        core=False,
        fingerprint=False,
        input_kind="geometry_aggregate",
        geometry_set="srid_4326",
        sources=_PYVX_MVT_LIGHT,
        heavy=False,
    ),
    "st_legacyaswkb": FnSpec(
        "st_legacyaswkb",
        "gbx_st_legacyaswkb",
        "vector",
        ("spark-path",),
        {},
        col_fn=lambda col, a: vx.st_legacyaswkb(col),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="srid_4326",
        sources=(
            _PYVX + "_legacy.py",
            "src/main/scala/com/databricks/labs/gbx/vectorx/jts/legacy/expressions/ST_LegacyAsWKB.scala",
        ),
    ),
    "st_triangulate": FnSpec(
        "st_triangulate",
        "gbx_st_triangulate",
        "vector",
        ("spark-path",),
        {},
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only (UDTF)
        core=False,
        fingerprint=True,
        input_kind="tile",
        sources=(_PYVX + "_tin.py",)
        + _TIN_CONFORMING
        + (_VECTORX + "ST_Triangulate.scala",),
    ),
    # st_subdivide is a geometry-input table function (one geometry -> one row per part). Benched
    # through the geometry-input UDTF-LATERAL path, as st_asmvt_pyramid is:
    #   SELECT t.* FROM <geom view> AS d, LATERAL gbx_st_subdivide(d.geom, max_vertices) AS t
    "st_subdivide": FnSpec(
        "st_subdivide",
        "gbx_st_subdivide",
        "vector",
        ("spark-path",),
        {"max_vertices": 256},
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only (UDTF)
        core=False,
        fingerprint=False,
        input_kind="geometry",
        geometry_set="srid_4326",
        udtf=True,
        sources=(_PYVX + "_subdivide.py", _PYVX + "_geom.py"),
    ),
    "st_interpolateelevationgeom": FnSpec(
        "st_interpolateelevationgeom",
        "gbx_st_interpolateelevationgeom",
        "vector",
        ("spark-path",),
        {},
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="tile",
        sources=(_PYVX + "_tin.py",) + _TIN_CONFORMING,
    ),
    "st_interpolateelevationbbox": FnSpec(
        "st_interpolateelevationbbox",
        "gbx_st_interpolateelevationbbox",
        "vector",
        ("spark-path",),
        {},
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="tile",
        sources=(_PYVX + "_tin.py",)
        + _TIN_CONFORMING
        + (_VECTORX + "ST_InterpolateElevationBBox.scala",),
    ),
    # 16 new vector function benchmarks: 1 heavy+light (asmvt_pyramid), 15 light-only
    # st_asmvt_pyramid is a per-feature MVT tiling UDTF (one geometry -> many
    # (z,x,y,mvt) rows). Benched via the geometry-input UDTF-LATERAL path:
    #   SELECT t.* FROM <geom view> AS d, LATERAL
    #     gbx_st_asmvt_pyramid(d.geom, NULL, min_z, max_z, layer) AS t
    # (attrs=NULL -> geometry-only tiles; the full t.* fan-out is realized to noop).
    # args order mirrors the UDTF eval signature (geom, attrs, min_z, max_z, layer);
    # the leading `attrs: None` renders as the SQL NULL literal after d.geom.
    "st_asmvt_pyramid": FnSpec(
        "st_asmvt_pyramid",
        "gbx_st_asmvt_pyramid",
        "vector",
        ("spark-path",),
        {"attrs": None, "min_z": 0, "max_z": 5, "layer_name": "features"},
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        core_fn=lambda ds, a: None,
        core=False,
        fingerprint=False,
        input_kind="geometry",
        geometry_set="srid_4326",
        udtf=True,
        sources=_PYVX_MVT_LIGHT,
    ),
    # st_asgeojson_pyramid is the GeoJSON twin of st_asmvt_pyramid: one geometry -> one
    # (z,x,y,bytes) row per tile, benched through the same geometry-input UDTF-LATERAL path.
    # args order mirrors the UDTF eval signature (geom, attrs, min_z, max_z, buffer); the
    # leading `attrs: None` renders as the SQL NULL literal after d.geom.
    "st_asgeojson_pyramid": FnSpec(
        "st_asgeojson_pyramid",
        "gbx_st_asgeojson_pyramid",
        "vector",
        ("spark-path",),
        {"attrs": None, "min_z": 0, "max_z": 5, "buffer": 4},
        col_fn=_lateral_only,  # a table function: SQL LATERAL, never a scalar Column
        core_fn=lambda ds, a: None,
        core=False,
        fingerprint=False,
        input_kind="geometry",
        geometry_set="srid_4326",
        udtf=True,
        sources=_PYVX_MVT_LIGHT + (_PYVX + "_geojson.py",),
    ),
    # --- CRS Functions (Light-Only) ---
    "st_crs": FnSpec(
        "st_crs",
        "gbx_st_crs",
        "vector",
        ("spark-path",),  # Spark-path only; lightweight accessor
        {},
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        col_fn=lambda col, a: vx.st_crs(col),
        core=False,
        fingerprint=False,  # Timing-only
        input_kind="geometry_scalar",
        geometry_set="srid_4326",
        virtual_disposition="deferred",  # Header-only, no pixel read
        sources=_PYVX_CRS_LIGHT,
    ),
    "st_setcrs": FnSpec(
        "st_setcrs",
        "gbx_st_setcrs",
        "vector",
        ("spark-path",),
        {"srid": 4326},  # Default WGS84
        core_fn=lambda col, a: None,  # Placeholder for spark-path only
        col_fn=lambda col, a: vx.st_setcrs(col, F.lit(a["srid"])),
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="srid_4326",
        virtual_disposition="deferred",  # Header edit only
        sources=_PYVX_CRS_LIGHT,
    ),
    "st_transformcrs": FnSpec(
        "st_transformcrs",
        "gbx_st_transformcrs",
        "vector",
        ("spark-path",),
        {"source_crs": "EPSG:4326", "target_crs": "EPSG:3857"},
        core_fn=lambda col, a: None,  # Placeholder for spark-path only
        col_fn=lambda col, a: vx.st_transformcrs(
            col, F.lit(a["target_crs"]), F.lit(a["source_crs"])
        ),
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="srid_4326",
        virtual_disposition="materialized",  # Full WKB transform
        sources=_PYVX_CRS_LIGHT + (_VECTORX + "ST_TransformCrs.scala",),
    ),
    # --- Antimeridian Functions (Light-Only) ---
    "st_shiftlongitude": FnSpec(
        "st_shiftlongitude",
        "gbx_st_shiftlongitude",
        "vector",
        ("spark-path",),
        {},
        col_fn=lambda col, a: vx.st_shiftlongitude(col),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_antimeridian",
        sources=_PYVX_ANTIMERIDIAN_LIGHT,
    ),
    "st_split": FnSpec(
        "st_split",
        "gbx_st_split",
        "vector",
        ("spark-path",),
        {},  # blade built inline in col_fn (F.lit) so args stays JSON-serializable
        # Blade must be a LINE to split a polygon (shapely.ops.split rejects a
        # polygon blade). Use the antimeridian meridian at x=180; the corpus
        # crossers are represented in 0..360 lon, so this line bisects them.
        col_fn=lambda col, a: vx.st_split(
            col, F.lit(shapely.geometry.LineString([(180, -95), (180, 95)]).wkb)
        ),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_antimeridian",
        sources=_PYVX_ANTIMERIDIAN_LIGHT,
    ),
    "st_wrapx": FnSpec(
        "st_wrapx",
        "gbx_st_wrapx",
        "vector",
        ("spark-path",),
        {"wrap_x_origin": 180, "wrap_direction": -180},
        col_fn=lambda col, a: vx.st_wrapx(
            col, F.lit(a["wrap_x_origin"]), F.lit(a["wrap_direction"])
        ),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_antimeridian",
        sources=_PYVX_ANTIMERIDIAN_LIGHT,
    ),
    # --- Validity Functions (Light-Only) ---
    "st_explainvalidity": FnSpec(
        "st_explainvalidity",
        "gbx_st_explainvalidity",
        "vector",
        ("spark-path",),
        {},
        col_fn=lambda col, a: vx.st_explainvalidity(col),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=False,  # Timing-only; text output
        input_kind="geometry_scalar",
        geometry_set="st_validity",
        sources=_PYVX_VALIDITY_LIGHT,
    ),
    "st_makevalid": FnSpec(
        "st_makevalid",
        "gbx_st_makevalid",
        "vector",
        ("spark-path",),
        {},
        col_fn=lambda col, a: F.call_function("gbx_st_makevalid", col),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_validity",
        sources=_PYVX_VALIDITY_LIGHT,
    ),
    # --- Cleaning Functions (Light-Only) ---
    "st_node": FnSpec(
        "st_node",
        "gbx_st_node",
        "vector",
        ("spark-path",),
        {},
        col_fn=lambda col, a: vx.st_node(col),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_cleaning",
        sources=_PYVX_CLEANING_LIGHT,
    ),
    "st_reduceprecision": FnSpec(
        "st_reduceprecision",
        "gbx_st_reduceprecision",
        "vector",
        ("spark-path",),
        {"grid_size": 0.0001},
        col_fn=lambda col, a: vx.st_reduceprecision(col, F.lit(a["grid_size"])),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_cleaning",
        sources=_PYVX_CLEANING_LIGHT,
    ),
    "st_removerepeatedpoints": FnSpec(
        "st_removerepeatedpoints",
        "gbx_st_removerepeatedpoints",
        "vector",
        ("spark-path",),
        {},
        col_fn=lambda col, a: vx.st_removerepeatedpoints(col),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_cleaning",
        sources=_PYVX_CLEANING_LIGHT,
    ),
    "st_simplifypreservetopology": FnSpec(
        "st_simplifypreservetopology",
        "gbx_st_simplifypreservetopology",
        "vector",
        ("spark-path",),
        {"tolerance": 0.001},
        col_fn=lambda col, a: vx.st_simplifypreservetopology(
            col, F.lit(a["tolerance"])
        ),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_cleaning",
        sources=_PYVX_CLEANING_LIGHT,
    ),
    "st_snap": FnSpec(
        "st_snap",
        "gbx_st_snap",
        "vector",
        ("spark-path",),
        {"tolerance": 0.0001},  # Reference WKB generated per-call
        col_fn=lambda col, a: vx.st_snap(
            col, F.lit(shapely.geometry.box(-1, -1, 1, 1).wkb), F.lit(a["tolerance"])
        ),
        core_fn=lambda ds, a: None,  # Placeholder; spark-path only
        core=False,
        fingerprint=True,
        input_kind="geometry_scalar",
        geometry_set="st_cleaning",
        sources=_PYVX_CLEANING_LIGHT,
    ),
    # --- Coverage Functions (Light-Only, grouped-aggregates) ---
    # Coverage validation aggregates: consume a GROUP of polygons and validate
    # the coverage topology. Input routes via geometry_aggregate (geom_wkb, value)
    # pairs grouped as one batch. Coverage functions use only the geom column.
    "st_coverageisvalid": FnSpec(
        "st_coverageisvalid",
        "gbx_st_coverageisvalid",
        "vector",
        ("spark-path",),
        {},
        # col_fn receives (geom_col, value_col, extent_tuple, args) from the
        # geometry_aggregate harness; coverage uses only the geom column.
        col_fn=lambda g, v, ext, a: pyvx._light_st_coverageisvalid(g),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        core=False,
        fingerprint=False,  # Timing-only; boolean result
        input_kind="geometry_aggregate",
        geometry_set="st_coverage",
        sources=_PYVX_COVERAGE_LIGHT,
    ),
    "st_coverageinvalidedges": FnSpec(
        "st_coverageinvalidedges",
        "gbx_st_coverageinvalidedges",
        "vector",
        ("spark-path",),
        {},
        # col_fn receives (geom_col, value_col, extent_tuple, args) from the
        # geometry_aggregate harness; coverage uses only the geom column.
        col_fn=lambda g, v, ext, a: pyvx._light_st_coverageinvalidedges(g),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        core=False,
        # Timing-only: it returns WKB geometry, not a raster tile, and it is
        # light-only (no heavy tier to parity-check), so skip the fingerprint
        # (the raster fingerprint path can't open WKB bytes).
        fingerprint=False,
        input_kind="geometry_aggregate",
        geometry_set="st_coverage",
        sources=_PYVX_COVERAGE_LIGHT,
    ),
    # --- LiDAR functions (both-tier) ---
    "rst_binpoints": FnSpec(
        "rst_binpoints",
        "gbx_rst_binpoints",
        "lidar",
        _BOTH,
        {"statistic": "max"},
        core_fn=lambda ds, a, g: (
            binning.bin_points(
                *tin.points_xyz_from_wkb(g.zpoints).T,
                *_tile_extent_size_srid(ds),
                a["statistic"],
            )
            if g.zpoints
            else None
        ),
        col_fn=lambda t, a: rx.rst_binpoints(
            F.array(),
            F.array(),
            F.array(),
            F.lit(0.0),
            F.lit(0.0),
            F.lit(1.0),
            F.lit(1.0),
            F.lit(1),
            F.lit(1),
            F.lit(4326),
            a["statistic"],
        ),
        input_kind="geometry",
        sources=_BINNING_LIGHT,
        core=False,
        geometry_set="srid_4326",
        heavy=False,
    ),
    "rst_binpoints_agg": FnSpec(
        "rst_binpoints_agg",
        "gbx_rst_binpoints_agg",
        "lidar",
        ("spark-path",),
        {"statistic": "max"},
        # rst_binpoints_agg is a SCALAR (x, y, z) aggregator (not geometry-input like
        # the other geom aggregators). The harness feeds decoded (x, y, z) DOUBLE
        # columns (from the fixed zpoint set), so col_fn receives (x, y, z, extent,
        # args) and calls the real public rst_binpoints_agg -- the SAME function shape
        # the heavy tier runs (col("x"), col("y"), col("z"), ...), so the timed
        # groupBy times only the binning and the two tiers compare like-for-like.
        col_fn=lambda x, y, z, ext, a: prx._light_rst_binpoints_agg(
            x,
            y,
            z,
            F.lit(ext[0]),
            F.lit(ext[1]),
            F.lit(ext[2]),
            F.lit(ext[3]),
            F.lit(ext[4]),
            F.lit(ext[5]),
            F.lit(int(ext[6])),
            a["statistic"],
        ),
        core_fn=lambda t, a: t,  # spark-path-only; no pure-core analogue
        input_kind="geometry_aggregate",
        sources=_BINNING_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        geometry_set="srid_4326",
    ),
    "rst_isoband": FnSpec(
        "rst_isoband",
        "gbx_rst_isoband",
        "lidar",
        _BOTH,
        {"breaks": [0.2, 0.4, 0.6, 0.8]},
        core_fn=lambda ds, a: features.isoband(ds, a["breaks"]),
        col_fn=lambda t, a: rx.rst_isoband(
            t, F.array(*[F.lit(float(v)) for v in a["breaks"]])
        ),
        fingerprint_kind="vector",
        virtual_disposition="materialized",
        sources=_FEATURES_LIGHT,
        core=False,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
    ),
    "rst_chm": FnSpec(
        "rst_chm",
        "gbx_rst_chm",
        "lidar",
        _BOTH,
        {},
        core_fn=lambda dss, a: (
            chm.chm(
                _ds_to_gtiff_bytes(dss[0]),
                _ds_to_gtiff_bytes(dss[1] if len(dss) > 1 else dss[0]),
            )
            if dss
            else None
        ),
        col_fn=lambda arr, a: rx.rst_chm(
            F.element_at(arr, 1),
            F.coalesce(F.element_at(arr, 2), F.element_at(arr, 1)),
        ),
        sources=_CHM_LIGHT,
        heavy=False,  # no heavyweight level: the JVM expression is deleted
        core=False,
        input_kind="tile_array",
    ),
    # --- classification (light-only) ---
    # rst_land_cover is a light-tier SQL UDF (gbx_rst_land_cover), still no heavy
    # tier. It classifies a >=3-band RGB(+NIR) tile into land-cover labels. The
    # corpus tiles are 1-2 band, so for benchmarking we inject a synthetic 3-band
    # RGB tile. The runner detects input_kind=="synthetic_rgb_tile" and generates
    # it on-the-fly. Benched pure-core only (no spark-path leg).
    "rst_land_cover": FnSpec(
        "rst_land_cover",
        "gbx_rst_land_cover",
        "classification",
        ("pure-core",),
        {"method": "hybrid", "n_clusters": 6, "smooth": 3},
        core_fn=lambda ds, a: (
            _land_cover_classify_bytes(ds, a["method"], a["n_clusters"], a["smooth"])
        ),
        col_fn=lambda t, a: rx.rst_land_cover(
            t, a["method"], a["n_clusters"], a["smooth"]
        ),
        sources=(_PYRX + "land_cover.py", _PYRX + "_nodata.py"),
        core=False,
        input_kind="synthetic_rgb_tile",
    ),
}

# The specs whose heavyweight run is skipped: the JVM bench (``BenchDispatch``, in
# src/test/scala/.../bench) has no case for the name, so the run would only report an unknown
# function. These have the lightweight form alone, or a heavyweight form that is timed through
# a reader section of the cluster run. ``heavy`` is False exactly for the names ``BenchDispatch``
# does not know; ``test_spec.py`` checks both directions against its source, so a new
# ``BenchDispatch`` case or a new spec cannot leave this set stale. The raster-to-grid reducers,
# retile, the merge aggregate and the other specs that carry ``heavy=False`` in their own entry are
# the names ``BenchDispatch`` dropped with their companions.
_NO_BENCH_DISPATCH = frozenset(
    {
        "rst_fromfile",
        "rst_land_cover",
        "rst_custom_tessellate",
        "rst_custom_rasterize_agg",
        "rst_custom_rastertogridavg",
        "rst_custom_rastertogridcount",
        "rst_custom_rastertogridmax",
        "rst_custom_rastertogridmin",
        "rst_custom_rastertogridmedian",
        "rst_custom_rastertogridsum",
        "rst_custom_rastertogridvariance",
        "rst_custom_rastertogridstddev",
        "quadbin_cellfill",
        "custom_cellfill",
        "st_asmvt",
        "st_asmvt_pyramid",
        "st_asgeojson_pyramid",
        "st_legacyaswkb",
        "st_triangulate",
        "st_interpolateelevationgeom",
        "st_interpolateelevationbbox",
        "st_crs",
        "st_setcrs",
        "st_transformcrs",
        "st_shiftlongitude",
        "st_split",
        "st_subdivide",
        "st_wrapx",
        "st_explainvalidity",
        "st_makevalid",
        "st_node",
        "st_reduceprecision",
        "st_removerepeatedpoints",
        "st_simplifypreservetopology",
        "st_snap",
        "st_coverageisvalid",
        "st_coverageinvalidedges",
    }
)
for _name in _NO_BENCH_DISPATCH:
    REGISTRY[_name] = replace(REGISTRY[_name], heavy=False)

# Maps each tile-aggregator FnSpec to the bench.synth recipe whose tiles form its
# fixed CONSISTENCY group (write-once-read-both, identical bytes across tiers).
# combineavg over aligned copies; merge over offset copies; frombands/derivedband
# over the per-band split (each split band tile is one group row / one input band).
_AGG_SYNTH_RECIPE: Dict[str, str] = {
    "rst_combineavg_agg": "combineavg",
    "rst_merge_agg": "merge",
    "rst_frombands_agg": "frombands",
    "rst_derivedband_agg": "frombands",
}


def agg_synth_recipe(fn: str) -> str:
    """The bench.synth recipe for a tile aggregator's fixed group (KeyError if none)."""
    return _AGG_SYNTH_RECIPE[fn]


# Maps each tile_array FnSpec to its bench.synth recipe name. The runner uses this
# to synthesize the multi-tile input deterministically (write-once-read-both).
# The combine family (min/max/median/sum/stddev/count) all need the same input as
# rst_combineavg: two ALIGNED copies of the source tile (identical grid/CRS/shape),
# so the per-pixel stat over the array is well-defined.
_SYNTH_RECIPE: Dict[str, str] = {
    "rst_frombands": "frombands",
    "rst_combineavg": "combineavg",
    "rst_combinemin": "combineavg",
    "rst_combinemax": "combineavg",
    "rst_combinemedian": "combineavg",
    "rst_combinesum": "combineavg",
    "rst_combinestddev": "combineavg",
    "rst_combinecount": "combineavg",
    "rst_merge": "merge",
    "rst_chm": "combineavg",
}


def synth_recipe(fn: str) -> str:
    """The bench.synth recipe name for a `tile_array` function (KeyError if none)."""
    return _SYNTH_RECIPE[fn]


def _getsubdataset_timing(ds, name):
    """Time rst_getsubdataset without a noisy error row on a no-subdataset tile.

    On a plain GTiff corpus tile there is no subdataset, so accessors.getsubdataset
    raises ValueError. This is timing-only (fingerprint suppressed), and we prefer
    a clean ``ok`` row over an ``error`` row, so the expected "no subdataset" raise
    is swallowed and an empty map returned; any other failure still propagates.
    """
    try:
        return accessors.getsubdataset(ds, name)
    except ValueError:
        return {}


def select(
    functions: List[str] = None,
    categories: List[str] = None,
    set: str = "core",
) -> List[FnSpec]:
    """Select FnSpecs from the registry.

    ``set`` chooses the tier: ``"core"`` (the fast default, only ``core=True``
    entries) or ``"full"`` (every registered FnSpec). An explicit ``functions``
    list selects by name and ignores the tier. Note: the ``set`` parameter
    shadows the builtin within this function, so use ``frozenset(...)`` for the
    membership sets below.
    """
    out = list(REGISTRY.values())
    # An explicit ``functions`` list selects by name and IGNORES the tier, so the
    # core filter must be skipped when names are given — otherwise requesting a
    # core=False function (e.g. rst_threshold / rst_derivedband) by name while the
    # default tier is "core" silently yields zero specs. Apply the core filter
    # only when selecting by tier (no explicit functions).
    if set == "core" and not functions:
        out = [f for f in out if f.core]
    # set == "full": no core filter
    if functions:
        names = frozenset(functions)  # frozenset, NOT set(...) -- `set` is a param name
        out = [f for f in out if f.name in names]
    if categories:
        cats = frozenset(categories)
        out = [f for f in out if f.category in cats]
    return out


# --- Zarr (light tier only) -----------------------------------------------------------
# The Zarr API is Python only (no gbx_* SQL binding), so its cases live beside REGISTRY and
# the function-coverage check is unchanged. ``sql_name`` holds the Python name. Each case is
# timed against a baseline on the same compute; the bench notebook's Zarr cell runs them
# (gbx:bench:cluster --zarr-only) through ``bench.zarr_bench``. Corpus: the ERA5 January
# 2023 store (744 h x 721 x 1440, v3 sharded zstd) and its copy as one tiled GeoTIFF per hour.
_ZARR_SRC = "python/geobrix/src/databricks/labs/gbx/zarr/"
_ZARR_READ = (_ZARR_SRC + "_read.py", _ZARR_SRC + "_engine.py", _ZARR_SRC + "_plan.py")
_ZARR_WRITE = (
    _ZARR_SRC + "_write.py",
    _ZARR_SRC + "_write_tasks.py",
    _ZARR_SRC + "_pack.py",
    _ZARR_SRC + "_manifest.py",
)
_ZARR_ONLY = ("spark-path",)

ZARR_CASES = {
    "gbx_zarr_read": FnSpec(
        "gbx_zarr_read",
        "gbx_zarr_read",
        "zarr",
        _ZARR_ONLY,
        {
            "case": "R1",
            "workload": "one time step, full globe, t2m",
            "time_index": 360,
            "baseline": "raster_gbx reading the one GeoTIFF of that hour",
        },
        sources=_ZARR_READ,
    ),
    "gbx_zarr_sample": FnSpec(
        "gbx_zarr_sample",
        "gbx_zarr_sample",
        "zarr",
        _ZARR_ONLY,
        {
            "case": "R2",
            "workload": "1000 points x 744 hours, t2m",
            "points": 1000,
            "seed": 22,
            "baseline": "rst_sample over the hourly GeoTIFFs crossed with the points",
        },
        sources=(_ZARR_SRC + "_sample.py",) + _ZARR_READ,
    ),
    "gbx_zarr_read_box": FnSpec(
        "gbx_zarr_read_box",
        "gbx_zarr_read",
        "zarr",
        _ZARR_ONLY,
        {
            "case": "R3",
            "workload": "a 30-day box over Europe, t2m",
            "hours": 720,
            "latitude": (72.0, 35.0),
            "longitude": (350.0, 40.0),  # crosses the store's 0/360 seam
            "baseline": "raster_gbx window reads of the 720 GeoTIFFs",
        },
        sources=_ZARR_READ,
        variant_of="gbx_zarr_read",
    ),
    "gbx_zarr_write": FnSpec(
        "gbx_zarr_write",
        "gbx_zarr_write",
        "zarr",
        _ZARR_ONLY,
        {
            "case": "W1",
            "workload": "create a 1 GB cube: float32 (240, 721, 1440), 10 tasks",
            "shape": (240, 721, 1440),
            "chunks": {"time": 24, "latitude": 181, "longitude": 360},
            "shards": {"time": 24, "latitude": 724, "longitude": 1440},
            "baseline": "xarray.to_zarr region writes of the same cube to the same path",
            # the prototype's throughput on the same compute and data (design 8.5, MEASURED)
            "gate_mb_s": {
                "dbr19_fuse": 109.0,
                "dbr19_direct": 143.0,
                "serverless": 137.0,
            },
            "gate_tolerance": 0.25,
            # the gate restated: the files phase is held to the floors above;
            # the fixed cost of a create (ownership claim + CREATE TABLE + commit) to this
            "fixed_cost_s": 10.0,
        },
        sources=_ZARR_WRITE,
    ),
    "gbx_zarr_write_append": FnSpec(
        "gbx_zarr_write_append",
        "gbx_zarr_write",
        "zarr",
        _ZARR_ONLY,
        {
            "case": "W2",
            "workload": "8 appenders of one day each to a one-day store",
            "writers": 8,
            "baseline": "the same 8 appends one after another",
        },
        sources=_ZARR_WRITE,
        variant_of="gbx_zarr_write",
    ),
}


def zarr_case(case: str) -> FnSpec:
    """The Zarr case with ``args["case"] == case`` (``"R1"`` ... ``"W2"``)."""
    for c in ZARR_CASES.values():
        if c.args["case"] == case:
            return c
    raise KeyError(f"no Zarr bench case {case!r}; cases: R1, R2, R3, W1, W2")


def benched_function(name: str) -> str:
    """The registered function a bench case times: its ``variant_of``, else ``name``."""
    fs = REGISTRY.get(name)
    return fs.variant_of if fs is not None and fs.variant_of else name


def benched_functions(specs) -> "frozenset[str]":
    """Registered function names timed by ``specs``; a variant case counts as its function."""
    return frozenset(f.variant_of or f.name for f in specs)


# A manifest row that is another FORM of a function the bench times under its own entry: the array, partial and
# finalize scalars, the table-function form, and the scalar twin of a rasterize aggregate.
_FORM_SUFFIXES = ("_array", "_partial", "_finalize", "_tvf")
_RASTERIZE_TWIN = re.compile(r"(bng|custom|h3|quadbin)_rasterize")


def registered_rst() -> "frozenset[str]":
    """Canonical benched function names, from the function manifest.

    This is the coverage source-of-truth: the bench REGISTRY must equal this set.
    It is the ``rst_*`` (RasterX) and ``st_*`` (VectorX) surfaces PLUS the four
    ``*_cellfill`` GridX grouped aggregators (``{h3,quadbin,bng,custom}_cellfill``)
    -- the only GridX functions with real grouped-shuffle + fill cost worth a
    light-vs-heavy perf-parity comparison. Every OTHER GridX function (kring /
    kloop / distance / pointascell / ...) is trivial cell-index math and is NOT
    benched, so it is deliberately excluded here. A row that is only another form of a benched
    function (see ``_FORM_SUFFIXES``) is left out too.
    """
    from databricks.labs.gbx import manifest

    names = set()
    for sql_name in manifest.load().functions:
        s = sql_name[4:] if sql_name.startswith("gbx_") else sql_name
        if s.endswith(_FORM_SUFFIXES) or (
            s.startswith("rst_") and _RASTERIZE_TWIN.fullmatch(s[4:])
        ):
            continue
        if s.startswith("rst_") or s.startswith("st_") or s.endswith("_cellfill"):
            names.add(s)
    return frozenset(names)


def dump_functions_json(path) -> None:
    """Write the language-neutral function list (no callables) for the Scala runner."""
    data = [
        {
            "name": f.name,
            "sql_name": f.sql_name,
            "category": f.category,
            "modes": list(f.modes),
            "args": f.args,
        }
        for f in REGISTRY.values()
    ]
    Path(path).write_text(json.dumps(data, indent=2))

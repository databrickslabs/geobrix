"""The `NK` set: the native-mode levels of the geometry functions against their Python level (L3), in a `geometry="native"` session.

Two kinds of pair. The SQL kernel (L0) of four functions, and the JVM form (L1) of the scalars: the JVM function behind a builder that takes every geometry form
(`manager.jvm.install_l1` in native mode: `st_asewkb` of a GEOMETRY in, `st_geomfromewkb` out). The JVM
form is forced here, and a default only where `manager/levels.NATIVE_PREFERENCE` lists it; the table functions have none (a native form wraps one value in and one out) and are not in the set.

`gbx_st_crs`, `gbx_st_setcrs`, `gbx_st_makevalid` and `gbx_h3_cell_bbox` each have a SQL kernel that
calls the product's built-in spatial functions (the manifest's L0 key; `modes: ["native"]` on the three that take a geometry, the cell box serves both modes).
`gbx_st_transformcrs` has none: the built-in `st_transform` does not apply the target CRS's area of use, so a kernel answered where the Python level gives NULL.
Its pair is the Python level against the JVM form. A level is a native default only where this set's medians say it is at least 1.2x faster at 4x or
16x rows and the level has a native form (`manager/levels.NATIVE_PREFERENCE`, `native_default_gap`); a kernel default that takes a geometry takes a GEOMETRY alone, a JVM-form default takes every form; the order of every other function names L3.

Each function has two forms of the same SQL over the same input, differing only in the level the session forces: variant
`native-l0` (the kernel) or `native-l1` (the JVM form), and `native-l3` (the Python level). The form builds its native GEOMETRY in its own SQL
(`CAST(st_geomfromwkt(wkt, 4326) AS GEOMETRY(ANY))`), so both levels pay for it alike. `gbx_h3_cell_bbox` has a pair for each of
its two modes. A form of variant `native` registers the function with `geometry="native"` (`levels._register_form`).

Run it on the compute the answer is for (Serverless environment 6 is the design point; the kernel level needs a session that
can create SQL functions, which the form's own probe decides, and an `l1` form needs the JAR on dedicated compute, so on
Serverless it is not applicable by design): `gbx:bench:cluster --levels NK`, one function with `--levels-forms gbx_st_crs:native-l0,...`.
The preflight cannot run these forms locally (OSS Spark has not the built-ins), and says so.
"""

from __future__ import annotations

from typing import Dict, List

from databricks.labs.gbx.bench.levels import Form

MVP = "NK"
BASE_ROWS = {"nk_wgs84_polys": 250_000}

_GEOM = "CAST(st_geomfromwkt(wkt, 4326) AS GEOMETRY(ANY))"
# `invalid_polys` holds bow-ties of 0 to 1000 units, which no geographic CRS takes (a latitude above 90): its form reads them as
# web mercator metres. The kernel and the Python level repair a geometry the same way whatever its SRID, so the A/B is fair.
_GEOM_METRES = "CAST(st_geomfromwkt(wkt, 3857) AS GEOMETRY(ANY))"
_BYTES = (
    "SELECT count(*) AS n, sum(length(st_asewkb(g))) AS fp, count(g) AS n_out "
    "FROM (SELECT {call} AS g FROM {{src}})"
)
_TEXT = (
    "SELECT count(*) AS n, sum(length(g)) AS fp, count(g) AS n_out "
    "FROM (SELECT {call} AS g FROM {{src}})"
)
# the box of a cell: its four bounds, hashed (the struct has no stable length)
_BOX = (
    "SELECT count(*) AS n, sum(pmod(xxhash64(g.xmin, g.ymin, g.xmax, g.ymax), 2147483647)) AS fp, count(g) AS n_out "
    "FROM (SELECT {call} AS g FROM {{src}})"
)

# (function, shape, input, the call, a label for the form when the function has more than one)
SPECS = (
    ("gbx_st_crs", _TEXT, "nk_wgs84_polys", f"gbx_st_crs({_GEOM})", ""),
    ("gbx_st_setcrs", _BYTES, "nk_wgs84_polys", f"gbx_st_setcrs({_GEOM}, 'EPSG:3857')", ""),
    ("gbx_st_transformcrs", _BYTES, "nk_wgs84_polys", f"gbx_st_transformcrs({_GEOM}, 'EPSG:32633')", ""),
    ("gbx_st_makevalid", _BYTES, "invalid_polys", f"gbx_st_makevalid({_GEOM_METRES})", ""),
    ("gbx_h3_cell_bbox", _BOX, "jv_h3_cells", "gbx_h3_cell_bbox(cellid)", "centroid-"),
    ("gbx_h3_cell_bbox", _BOX, "jv_h3_cells", "gbx_h3_cell_bbox(cellid, 4326, 'spatial_envelope')", "envelope-"),
)  # fmt: skip


def _wgs84_polys(spark, n, corpus, schema):
    """`n` quadrilaterals of 0.2 degrees inside longitude 12..18, latitude 45..55: inside the area of use of EPSG:32633 (UTM
    zone 33N) and of web mercator, so the transform keeps every row (a row it nulls would cost less and still read ok).
    """
    from pyspark.sql import functions as F

    from databricks.labs.gbx.bench import levels_forms as lf

    x, y = (F.rand(21) * 5.8 + 12.0).alias("x"), (F.rand(22) * 9.8 + 45.0).alias("y")
    return lf._table(
        spark,
        schema,
        f"mvp_in_nk_wgs84_polys_v{lf.RECIPE_VERSION}_{n}",
        lambda: spark.range(n)
        .select(x, y)
        .select(
            F.format_string(
                "POLYGON((%1$f %2$f, %3$f %2$f, %3$f %4$f, %1$f %4$f, %1$f %2$f))",
                "x",
                "y",
                F.col("x") + 0.2,
                F.col("y") + 0.2,
            ).alias("wkt")
        ),
        rows=n,
    )


# The JVM form (L1) pairs: (function, shape, input, the call, a label for the form when the function has more than one). The input
# of each is a table `levels_jvm` builds (a WKT column the call turns into a native GEOMETRY in its own SQL, so both levels pay for it
# alike). `gbx_st_transformcrs` is in `SPECS` above: it has no kernel, and its pair is `l3` against `l1`. The WKT of the BNG and custom-grid
# inputs is in EPSG:27700.
_G27700 = "CAST(st_geomfromwkt(wkt, 27700) AS GEOMETRY(ANY))"
_GRID = "jv_custom_grid"
_ARRAY = (
    "SELECT count(*) AS n, sum(pmod(xxhash64(array_sort(g)), 2147483647)) AS fp, count(g) AS n_out "
    "FROM (SELECT {call} AS g FROM {{src}})"
)
_HASH = (
    "SELECT count(*) AS n, sum(pmod(xxhash64(g), 2147483647)) AS fp, count(g) AS n_out "
    "FROM (SELECT {call} AS g FROM {{src}})"
)
_CHIPS = (
    "SELECT count(*) AS n, sum(pmod(xxhash64(array_sort(transform(g, c -> c.cellid))), 2147483647)) AS fp, "
    "count(g) AS n_out FROM (SELECT {call} AS g FROM {{src}})"
)
# a chip pair of `jv_bng_chips` (binary chips) as native chips: the chip field made a GEOMETRY in EPSG:27700 in the form's own SQL
_CHIP_L = "named_struct('cellid', left.cellid, 'core', left.core, 'chip', CAST(st_setsrid(st_geomfromwkb(left.chip), 27700) AS GEOMETRY(ANY)))"
_CHIP_R = "named_struct('cellid', right.cellid, 'core', right.core, 'chip', CAST(st_setsrid(st_geomfromwkb(right.chip), 27700) AS GEOMETRY(ANY)))"
_CHIPFP = (
    "SELECT count(*) AS n, sum(coalesce(length(st_asewkb(g.chip)), 0)) AS fp, count(g) AS n_out "
    "FROM (SELECT {call} AS g FROM {{src}})"
)
JVM_SPECS = (
    ("gbx_bng_centroid", _BYTES, "bng_cells", "gbx_bng_centroid(cellid)", ""),
    ("gbx_bng_pointascell", _HASH, "jv_bng_points_wkt", "gbx_bng_pointascell(" + _G27700 + ", 3)", ""),
    ("gbx_bng_geomkring", _ARRAY, "bng_polys", "gbx_bng_geomkring(" + _G27700 + ", 3, 1)", ""),
    ("gbx_bng_geomkloop", _ARRAY, "bng_polys", "gbx_bng_geomkloop(" + _G27700 + ", 3, 1)", ""),
    ("gbx_bng_polyfill", _ARRAY, "bng_polys", "gbx_bng_polyfill(" + _G27700 + ", 3)", ""),
    ("gbx_bng_tessellate", _CHIPS, "bng_polys", "gbx_bng_tessellate(" + _G27700 + ", 3, true)", ""),
    ("gbx_custom_pointascell", _HASH, "jv_custom_cells", f"gbx_custom_pointascell(CAST(st_geomfromwkt(point, 27700) AS GEOMETRY(ANY)), {_GRID}, 0)", ""),
    ("gbx_custom_geomkring", _ARRAY, "jv_custom_polys", f"gbx_custom_geomkring({_G27700}, {_GRID}, 0, 1)", ""),
    ("gbx_custom_geomkloop", _ARRAY, "jv_custom_polys", f"gbx_custom_geomkloop({_G27700}, {_GRID}, 0, 1)", ""),
    ("gbx_custom_polyfill", _ARRAY, "jv_custom_polys", f"gbx_custom_polyfill({_G27700}, {_GRID}, 0)", ""),
    ("gbx_custom_centroid", _BYTES, "jv_custom_cells", f"gbx_custom_centroid(cellid, {_GRID})", ""),
    ("gbx_st_legacyaswkb", _BYTES, "jv_legacy_polys", "gbx_st_legacyaswkb(geom)", ""),
    ("gbx_rst_boundingbox", _BYTES, "dem_1024_mem", "gbx_rst_boundingbox(tile)", ""),
    ("gbx_bng_cellunion", _CHIPFP, "jv_bng_chips", f"gbx_bng_cellunion({_CHIP_L}, {_CHIP_R})", ""),
    ("gbx_bng_cellintersection", _CHIPFP, "jv_bng_chips", f"gbx_bng_cellintersection({_CHIP_L}, {_CHIP_R})", ""),
)  # fmt: skip
# The same call over plain ISO WKB (BINARY) in the native session: the builder passes BINARY through, a GEOMETRY goes in as EWKB. Label `wkb-`:
# the forms are `native-wkb-l1` and `native-wkb-l3`, over the input of the GEOMETRY pair. `gbx_st_transformcrs` names the CRS of the
# plain WKB (it carries no SRID); the JVM serves plain WKB only.
_WKB_G27700 = "st_asbinary(st_geomfromwkt(wkt, 27700))"
WKB_SPECS = (
    ("gbx_bng_polyfill", _ARRAY, "bng_polys", "gbx_bng_polyfill(" + _WKB_G27700 + ", 3)", "wkb-"),
    ("gbx_st_transformcrs", _BYTES, "nk_wgs84_polys", "gbx_st_transformcrs(st_asbinary(st_geomfromwkt(wkt, 4326)), 'EPSG:32633', 'EPSG:4326')", "wkb-"),
)  # fmt: skip
# the pairs of `SPECS` that also have a JVM form
JVM_ALSO = ("gbx_st_transformcrs",)
# the pairs of `SPECS` with no SQL kernel
NO_KERNEL = ("gbx_st_transformcrs",)
_ALL_COMPUTES = ("dedicated", "standard", "serverless")
# the JVM needs the JAR on a session that has a JVM bridge: dedicated compute only
_L1_COMPUTES = ("dedicated",)


def _form(fn, level, tag, label, inp, sql, computes):
    return Form(MVP, fn, level, f"native-{label}{tag}", inp, sql=sql, computes=computes)


def forms() -> List[Form]:
    """Per function, the Python level then the kernel or the JVM form, both `native` (the A/B). The kernel only where SQL
    functions exist, the JVM form on dedicated compute only."""
    out: List[Form] = []
    for fn, shape, inp, call, label in SPECS:
        sql = shape.format(call=call)
        out.append(_form(fn, "L3", "l3", label, inp, sql, _ALL_COMPUTES))
        if fn not in NO_KERNEL:
            out.append(_form(fn, "L0", "l0", label, inp, sql, _ALL_COMPUTES))
        if fn in JVM_ALSO:
            out.append(_form(fn, "L1", "l1", label, inp, sql, _L1_COMPUTES))
    for fn, shape, inp, call, label in JVM_SPECS:
        sql = shape.format(call=call)
        out.append(_form(fn, "L3", "l3", label, inp, sql, _ALL_COMPUTES))
        out.append(_form(fn, "L1", "l1", label, inp, sql, _L1_COMPUTES))
    for fn, shape, inp, call, label in WKB_SPECS:
        sql = shape.format(call=call)
        out.append(_form(fn, "L3", "l3", label, inp, sql, _ALL_COMPUTES))
        out.append(_form(fn, "L1", "l1", label, inp, sql, _L1_COMPUTES))
    return out


def install(lf) -> None:
    """Add the NK input and `FORMS["NK"]` to `levels_forms` (called once, at its import)."""
    lf.INPUTS["nk_wgs84_polys"] = _wgs84_polys
    lf.BASE_ROWS.update(BASE_ROWS)
    lf.FORMS[MVP] = forms()


def by_function() -> Dict[str, List[str]]:
    """`{function: [form ids]}`: what `--levels-forms` names for one function."""
    out: Dict[str, List[str]] = {}
    for f in forms():
        out.setdefault(f.fn, []).append(f"{f.fn}:{f.variant}")
    return out

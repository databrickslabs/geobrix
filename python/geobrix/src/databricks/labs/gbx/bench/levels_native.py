"""The `NK` set: the SQL kernel (L0) of five functions against their Python level (L3), in a `geometry="native"` session.

`gbx_st_crs`, `gbx_st_setcrs`, `gbx_st_transformcrs`, `gbx_st_makevalid` and `gbx_h3_cell_bbox` each have a SQL kernel that
calls the product's built-in spatial functions (the manifest's L0 key; `modes: ["native"]` on the four that take a geometry, the cell box serves both modes). None is a default level: the
manager's order names L3 for each until this set's medians say a kernel is at least as fast (`manager/levels.PREFERENCE`).

Each function has two forms of the same SQL over the same input, differing only in the level the session forces: variant
`native-l0` (the kernel) and `native-l3` (the Python level). The form builds its native GEOMETRY in its own SQL
(`CAST(st_geomfromwkt(wkt, 4326) AS GEOMETRY(ANY))`), so both levels pay for it alike. `gbx_h3_cell_bbox` has a pair for each of
its two modes. A form of variant `native` registers the function with `geometry="native"` (`levels._register_form`).

Run it on the compute the answer is for (Serverless environment 6 is the design point; the kernel level needs a session that
can create SQL functions, which Serverless does not, so on Serverless an `l0` form is not applicable by design and the `l3`
forms give the Python level's timings alone): `gbx:bench:cluster --levels NK`, one function with `--levels-forms gbx_st_crs:native-l0,...`.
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


def forms() -> List[Form]:
    """Per function, the Python level then the kernel, both `native` (the A/B), the kernel only where SQL functions exist."""
    out: List[Form] = []
    for fn, shape, inp, call, label in SPECS:
        sql = shape.format(call=call)
        for level, tag, computes in (
            ("L3", "l3", ("dedicated", "standard", "serverless")),
            ("L0", "l0", ("dedicated", "standard")),
        ):
            out.append(
                Form(
                    MVP,
                    fn,
                    level,
                    f"native-{label}{tag}",
                    inp,
                    sql=sql,
                    computes=computes,
                )
            )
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

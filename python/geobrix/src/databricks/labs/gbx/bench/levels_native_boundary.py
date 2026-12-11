"""The `NB` set: what native mode costs at the boundary of a function, and in a pipeline, against wkb mode.

Two parts, both on one compute in one job.

P1, the boundary. One function of each family that takes or returns a geometry, over one input, in three forms:

- `wkb`: a `geometry="wkb"` session, bytes in and bytes out (what 0.6.0 does).
- `native`: a `geometry="native"` session, a `GEOMETRY` in and a `GEOMETRY` out.
- `wkb-bridge`: the wkb session with the conversions a user writes to keep the data native: `st_asewkb` on a `GEOMETRY` argument and
  `st_geomfromewkb` on a result. Native mode earns its place against this form.

A function with a geometry argument also has two floors (`floor`, `native-floor`): the same input and consumer with no call. The
difference between a form and its floor is the cost of the call, so the boundary share is read off them.

P2, the pipeline. GeoParquet read, one GeoBrix function, a built-in spatial filter and join, a Delta write, as one statement per run,
in a wkb and in a native session (`wkb`, `native`).

The input of each form builds its own geometry in its SQL (`st_geomfromwkt`), so both sessions pay for it alike. A form of variant
`native` or `native-floor` registers the function with `geometry="native"`; the others with `"wkb"` (`levels._register_form`).
"""

from __future__ import annotations

import os
import statistics
import time
import uuid
from dataclasses import dataclass
from typing import List, Optional, Tuple

from databricks.labs.gbx.bench.levels import Form

MVP = "NB"
# a polygon of 0.2 degrees per row (`levels_native._wgs84_polys`), the base rows of the inputs the specs below reuse
BASE_ROWS = {"nb_census_gpq": 62_500}
# the polygons of the P2 input: the census blocks of one US state (Florida, 2020), read from this table (set GBX_NB_POLYGONS to use another table with a
# `geometry` column of WKB in EPSG:4269 and a `GEOID20` key)
DEFAULT_POLYGONS = "geospatial_docs.census_tracts.census_block"
POLYGON_SRID = 4269


@dataclass(frozen=True)
class Spec:
    fn: str
    inp: str
    call: str  # the call; `{g}` is the geometry argument
    geom_in: Optional[
        Tuple[str, int]
    ]  # (WKT column, SRID) of the geometry argument, None when the call takes none
    out: str  # geom | chips | array | rows
    scales: Tuple[int, ...] = (1, 4, 16)
    family: str = ""


VARIANT_ORDER = ("wkb", "wkb-bridge", "native")
_FP_HASH = "sum(pmod(xxhash64(array_sort(g)), 2147483647))"
SPECS = (
    Spec("gbx_st_simplifypreservetopology", "nk_wgs84_polys", "gbx_st_simplifypreservetopology({g}, 0.01)", ("wkt", 4326), "geom", (1, 4, 16), "vectorx"),
    Spec("gbx_st_reduceprecision", "nk_wgs84_polys", "gbx_st_reduceprecision({g}, 0.001)", ("wkt", 4326), "geom", (1, 4, 16), "vectorx"),
    Spec("gbx_bng_centroid", "bng_cells", "gbx_bng_centroid(cellid)", None, "geom", (1, 4, 16), "bng"),
    Spec("gbx_bng_tessellate", "bng_polys", "gbx_bng_tessellate({g}, 3, true)", ("wkt", 27700), "chips", (1, 4), "bng"),
    Spec("gbx_h3_geomkring", "nk_wgs84_polys", "gbx_h3_geomkring({g}, 5, 1)", ("wkt", 4326), "array", (1, 4), "h3"),
    Spec("gbx_quadbin_centroid", "jv_quadbin_cells", "gbx_quadbin_centroid(cellid)", None, "geom", (1, 4, 16), "quadbin"),
    Spec("gbx_custom_centroid", "jv_custom_cells", "gbx_custom_centroid(cellid, jv_custom_grid)", None, "geom", (1, 4, 16), "custom"),
    Spec("gbx_rst_boundingbox", "dem_1024_mem", "gbx_rst_boundingbox(tile)", None, "geom", (1, 4, 16), "rasterx"),
    Spec("gbx_rst_polygonize", "se_classes_1024_mem", "gbx_rst_polygonize(tile, 1, 4)", None, "rows", (1, 4), "rasterx"),
)  # fmt: skip


def _g(spec: Spec, variant: str) -> str:
    """The geometry argument of a form: a native `GEOMETRY` for `native` and `wkb-bridge` (which converts it), EWKB for `wkb`."""
    col, srid = spec.geom_in
    parsed = f"st_geomfromwkt({col}, {srid})"
    native = f"CAST({parsed} AS GEOMETRY(ANY))"
    if variant == "native":
        return native
    if variant == "wkb-bridge":
        return f"st_asewkb({native})"
    return f"st_asewkb({parsed})"


def _call(spec: Spec, variant: str) -> str:
    return spec.call.format(g=_g(spec, variant)) if spec.geom_in else spec.call


def _geom_out(spec: Spec, variant: str) -> str:
    """The SQL of a form whose result is one geometry."""
    call = _call(spec, variant)
    if variant == "wkb":
        return f"SELECT count(*) AS n, sum(length(g)) AS fp, count(g) AS n_out FROM (SELECT {call} AS g FROM {{src}})"
    if variant == "wkb-bridge":
        call = f"st_geomfromewkb({call})"
    return f"SELECT count(*) AS n, sum(length(st_asewkb(g))) AS fp, count(g) AS n_out FROM (SELECT {call} AS g FROM {{src}})"


def _chips_out(spec: Spec, variant: str) -> str:
    call = _call(spec, variant)
    if variant == "wkb":
        return (
            "SELECT count(*) AS n, sum(aggregate(g, CAST(0 AS BIGINT), (a, c) -> a + coalesce(length(c.chip), 0))) AS fp, "
            f"count(g) AS n_out FROM (SELECT {call} AS g FROM {{src}})"
        )
    if variant == "wkb-bridge":
        call = (
            f"transform({call}, c -> named_struct('cellid', c.cellid, 'core', c.core, "
            "'chip', st_geomfromewkb(c.chip)))"
        )
    return (
        "SELECT count(*) AS n, sum(aggregate(g, CAST(0 AS BIGINT), (a, c) -> a + coalesce(length(st_asewkb(c.chip)), 0))) AS fp, "
        f"count(g) AS n_out FROM (SELECT {call} AS g FROM {{src}})"
    )


def _array_out(spec: Spec, variant: str) -> str:
    return f"SELECT count(*) AS n, {_FP_HASH} AS fp, count(g) AS n_out FROM (SELECT {_call(spec, variant)} AS g FROM {{src}})"


def _rows_out(spec: Spec, variant: str) -> str:
    """A table function: its geometry column is `geom_wkb` in both modes (its type changes)."""
    call = _call(spec, variant)
    if variant == "wkb":
        return (
            "SELECT count(*) AS n, sum(length(t.geom_wkb)) AS fp, count(t.geom_wkb) AS n_out "
            f"FROM (SELECT p.* FROM {{src}}, LATERAL {call} p) t"
        )
    col = "t.geom_wkb" if variant == "native" else "st_geomfromewkb(t.geom_wkb)"
    return (
        f"SELECT count(*) AS n, sum(length(st_asewkb({col}))) AS fp, count({col}) AS n_out "
        f"FROM (SELECT p.* FROM {{src}}, LATERAL {call} p) t"
    )


_SHAPES = {
    "geom": _geom_out,
    "chips": _chips_out,
    "array": _array_out,
    "rows": _rows_out,
}


def _floor(spec: Spec, variant: str) -> str:
    """Input and consumer of a geometry-argument form with no call."""
    col, srid = spec.geom_in
    parsed = f"st_geomfromwkt({col}, {srid})"
    if variant == "floor":
        return f"SELECT count(*) AS n, sum(length(g)) AS fp, count(g) AS n_out FROM (SELECT st_asewkb({parsed}) AS g FROM {{src}})"
    return (
        "SELECT count(*) AS n, sum(length(st_asewkb(g))) AS fp, count(g) AS n_out "
        f"FROM (SELECT CAST({parsed} AS GEOMETRY(ANY)) AS g FROM {{src}})"
    )


def _form(spec: Spec, variant: str, sql: str, label: str = "", **kw) -> Form:
    return Form(MVP, spec.fn, "L3", variant + label, spec.inp, sql=sql, **kw)


def _p2_form(variant: str, label: str = "") -> Form:
    return Form(
        MVP,
        "gbx_st_simplifypreservetopology",
        "L3",
        f"{variant}-pipeline{label}",
        "nb_census_gpq",
        run=f"databricks.labs.gbx.bench.levels_native_boundary:pipeline_{variant}",
        allows_null=True,
    )


def forms() -> List[Form]:
    out: List[Form] = []
    for spec in SPECS:
        shape = _SHAPES[spec.out]
        # the three forms, then the same three in the reverse order (`-rev`): a rung runs its forms one after another, so an
        # order that favours the first or the last form is the same for both ends of an A/B and the two copies average it out
        for variant, label in (
            *((v, "") for v in VARIANT_ORDER),
            *((v, "-rev") for v in reversed(VARIANT_ORDER)),
        ):
            out.append(_form(spec, variant, shape(spec, variant), label))
        if spec.geom_in:
            out.append(_form(spec, "floor", _floor(spec, "floor"), register=False))
            out.append(
                _form(
                    spec, "native-floor", _floor(spec, "native-floor"), register=False
                )
            )
    for spec in SPECS:
        out.append(
            Form(
                MVP,
                spec.fn,
                "L3",
                "native-ab",
                spec.inp,
                run=f"{__name__}:ab_{spec.fn}",
                register=False,
            )
        )
    out += [
        _p2_form("wkb"),
        _p2_form("native"),
        _p2_form("native", "-rev"),
        _p2_form("wkb", "-rev"),
        Form(
            MVP,
            "gbx_st_simplifypreservetopology",
            "L3",
            "native-pipeline-ab",
            "nb_census_gpq",
            run=f"{__name__}:ab_pipeline",
            register=False,
            allows_null=True,
        ),
    ]
    return out


def scales_of(fn: str) -> Tuple[int, ...]:
    for s in SPECS:
        if s.fn == fn:
            return s.scales
    return (1, 4, 16)


def by_function() -> dict:
    """`{function: [form ids]}`: what `--levels-forms` names for one function."""
    out: dict = {}
    for f in forms():
        out.setdefault(f.fn, []).append(f"{f.fn}:{f.variant}")
    return out


# --- P2: the pipeline ------------------------------------------------------------------------------------------------------
# One statement: read GeoParquet, call the function, keep the rows that meet a box, join them to a few regions with the built-in
# spatial predicate, and write the result as a Delta table. The two sessions differ in the function's input and output form only:
# wkb mode takes the GEOMETRY as EWKB bytes and makes its result a GEOMETRY again; native mode passes the GEOMETRY through.
_SCHEMA: List[str] = [
    ""
]  # the schema the P2 tables are written in (set by the input builder, which is given it)
# three overlapping boxes over Florida (the polygons of the input), in the CRS of the input: the join keeps a block that meets one
# or more of them, and the filter a block that meets the box below
_REGIONS = (
    "SELECT * FROM VALUES "
    "(1, st_geomfromtext('POLYGON((-88 24, -82.5 24, -82.5 31, -88 31, -88 24))', 4269)), "
    "(2, st_geomfromtext('POLYGON((-84 24, -79 24, -79 31, -84 31, -84 24))', 4269)), "
    "(3, st_geomfromtext('POLYGON((-85 27, -81 27, -81 30, -85 30, -85 27))', 4269)) AS r(rid, rg)"
)
_BOX = "st_geomfromtext('POLYGON((-87 25, -80 25, -80 29, -87 29, -87 25))', 4269)"


def _pipeline_sql(native: bool, target: str, src: str) -> str:
    base = f"SELECT GEOID20 AS id, geom AS g0 FROM parquet.`{src}`"
    if native:
        call = "gbx_st_simplifypreservetopology(g0, 0.001)"
        value = f"st_setsrid({call}, {POLYGON_SRID})"
    else:
        call = "gbx_st_simplifypreservetopology(st_asewkb(g0), 0.001)"
        value = f"st_setsrid(st_geomfromewkb({call}), {POLYGON_SRID})"
    return (
        f"CREATE OR REPLACE TABLE {target} AS "
        f"SELECT a.id, r.rid, a.geom FROM (SELECT id, {value} AS geom FROM ({base})) a "
        f"JOIN ({_REGIONS}) r ON st_intersects(a.geom, r.rg) "
        f"WHERE st_intersects(a.geom, {_BOX})"
    )


def _pipeline(spark, src, native: bool):
    target = (
        f"{_SCHEMA[0]}.nb_p2_{'native' if native else 'wkb'}_{uuid.uuid4().hex[:8]}"
    )
    try:
        spark.sql(_pipeline_sql(native, target, src))
        n_in = spark.read.parquet(src).count()
        r = spark.sql(
            f"SELECT count(*), coalesce(sum(length(st_asewkb(geom))), 0) FROM {target}"
        ).collect()[0]
        return (n_in, r[1], r[0])
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {target}")


def pipeline_wkb(spark, src):
    return _pipeline(spark, src, False)


def pipeline_native(spark, src):
    return _pipeline(spark, src, True)


def _census_geoparquet(spark, n, corpus, schema):
    """`n` census block polygons (GEOMETRY(4269)) as GeoParquet in a folder under the corpus, written once. Returns its path."""
    from databricks.labs.gbx.bench import levels_forms as lf
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    _SCHEMA[0] = schema or ""
    if not corpus:
        raise ValueError(
            "the P2 input is written under the corpus folder, and no corpus is set"
        )
    name = lf.stamped_name(schema, f"nb_census_v{lf.RECIPE_VERSION}_{n}")
    root = os.path.join(corpus.rstrip("/"), "_synth", name)
    marker = os.path.join(root, "_ready")
    if not os.path.exists(marker):
        table = os.environ.get("GBX_NB_POLYGONS", DEFAULT_POLYGONS)
        df = spark.sql(
            f"SELECT GEOID20, st_geomfromwkb(geometry, {POLYGON_SRID}) AS geom FROM {table} ORDER BY xxhash64(GEOID20) LIMIT {int(n)}"
        )
        gbx_geoparquet_write(spark, df, os.path.join(root, "data"), mode="overwrite")
        with open(marker, "w") as fh:
            fh.write("ready")
    return os.path.join(root, "data")


_census_geoparquet.writes_under_corpus = True


# --- the interleaved A/B: the forms alternate inside one form's run ------------------------------------------------------------------
# A rung runs its forms one after another, and a Serverless session's speed moves between them (one function ran at 4.6 s, then 6.5 s,
# in the same job). The `-ab` form (one per function) runs `wkb`, `wkb-bridge` and `native` in turn, each round in a rotated order,
# registering the function in the mode of each, and answers with the median of the rounds after the first as its output fingerprint:
# `ab:<wkb s>,<bridge s>,<native s>,<rounds>`. Run it with `--spark-warmup 0 --spark-measured 1`: the rounds are inside the form.
AB_ROUNDS = 6


def _ab_rounds() -> int:
    return max(2, int(os.environ.get("GBX_NB_AB_ROUNDS", AB_ROUNDS)))


def _ab_result(times: dict, rounds: int) -> str:
    med = {v: statistics.median(ts[1:]) for v, ts in times.items()}
    return "ab:" + ",".join(f"{med[v]:.3f}" for v in VARIANT_ORDER) + f",{rounds - 1}"


def _make_ab(spec: Spec):
    def ab(spark, src):
        from databricks.labs.gbx import register

        rounds, times, last = _ab_rounds(), {v: [] for v in VARIANT_ORDER}, None
        shape = _SHAPES[spec.out]
        forced = {spec.fn: ("L3", "-")}
        for r in range(rounds):
            k = r % len(VARIANT_ORDER)
            for v in VARIANT_ORDER[k:] + VARIANT_ORDER[:k]:
                register(
                    spark,
                    only=[spec.fn],
                    _levels=forced,
                    geometry="native" if v == "native" else "wkb",
                )
                t0 = time.perf_counter()
                last = spark.sql(shape(spec, v).format(src=src)).collect()[0]
                times[v].append(time.perf_counter() - t0)
        register(spark, only=[spec.fn], _levels=forced, geometry="native")
        return (last[0], _ab_result(times, rounds), last[2])

    ab.__name__ = f"ab_{spec.fn}"
    return ab


for _spec in SPECS:
    globals()[f"ab_{_spec.fn}"] = _make_ab(_spec)


def ab_pipeline(spark, src):
    from databricks.labs.gbx import register

    fn = "gbx_st_simplifypreservetopology"
    rounds, times, last = _ab_rounds(), {"wkb": [], "native": []}, None
    for r in range(rounds):
        for v in ("wkb", "native") if r % 2 == 0 else ("native", "wkb"):
            register(spark, only=[fn], _levels={fn: ("L3", "-")}, geometry=v)
            t0 = time.perf_counter()
            last = _pipeline(spark, src, v == "native")
            times[v].append(time.perf_counter() - t0)
    register(spark, only=[fn], _levels={fn: ("L3", "-")}, geometry="native")
    med = {v: statistics.median(ts[1:]) for v, ts in times.items()}
    return (last[0], f"ab:{med['wkb']:.3f},{med['native']:.3f},{rounds - 1}", last[2])


def install(lf) -> None:
    """Add the NB inputs and `FORMS["NB"]` to `levels_forms` (called once, at its import)."""
    lf.INPUTS["nb_census_gpq"] = _census_geoparquet
    lf.BASE_ROWS.update(BASE_ROWS)
    lf.FORMS[MVP] = forms()

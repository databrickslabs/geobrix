import datetime
import re

import pytest

from databricks.labs.gbx.uc import genie_surface as gs

SRC, SCH, UC = (
    "geospatial_catalog.raster_genie.rasters",
    "geospatial_catalog.raster_genie",
    "geospatial_catalog.geobrix_uc",
)


def ddl(**kw):
    return gs.genie_surface(source=SRC, schema=SCH, uc_schema=UC, dry_run=True, **kw)


def by_name(stmts):
    return {re.search(r"FUNCTION\s+\S+\.`?(\w+)`?\(", s).group(1): s for s in stmts}


def test_seven_functions_bound_to_the_source_table():
    stmts = by_name(ddl())
    assert sorted(stmts) == sorted("raster_" + f for f in gs.FUNCTIONS)
    for s in stmts.values():
        assert s.startswith(
            "CREATE OR REPLACE FUNCTION `geospatial_catalog`.`raster_genie`."
        )
        assert "`geospatial_catalog`.`raster_genie`.`rasters`" in s
        assert "RETURNS TABLE" in s and ";" not in s


def test_every_gbx_call_is_qualified_with_the_uc_schema():
    for s in ddl():
        calls = re.findall(r"([\w`.]*)gbx_rst_\w+\(", s)
        assert calls and all(
            c == "`geospatial_catalog`.`geobrix_uc`." for c in calls
        ), calls


def test_called_functions_exist_in_the_manifest():
    from databricks.labs.gbx import manifest

    fns = manifest.load().functions
    for s in ddl():
        for name in set(re.findall(r"(gbx_rst_\w+)\(", s)):
            assert name in fns, name


def test_scalar_parameters_only_and_all_is_explicit():
    for s in ddl():
        sig = s[s.index("(") + 1 : s.index("RETURNS")]
        assert not re.search(r"\b(STRUCT|MAP|BINARY|GEOMETRY|ARRAY|FILE)\b", sig), sig
        assert "'all'" in s and "IS NULL" not in sig


@pytest.mark.parametrize(
    "fn,param,allowed",
    [
        ("raster_stats", "stat", gs.STATS),
        ("raster_index_stats", "index", gs.INDICES),
        ("raster_terrain_stats", "operation", gs.TERRAIN),
    ],
)
def test_closed_vocabularies_are_listed_and_guarded(fn, param, allowed):
    s = by_name(ddl())[fn]
    assert f"{param} must be one of {', '.join(allowed)}" in s
    assert "raise_error" in s and "lower(" in s and "trim(" in s
    comment = re.search(r"COMMENT '(.*?)'\nRETURN", s, re.S).group(1)
    for v in allowed:
        assert v in comment


def test_stats_take_a_comma_list_from_one_partial():
    s = by_name(ddl())["raster_stats"]
    assert (
        s.count("gbx_rst_stats_partial(") == 1
        and "split(replace(lower(stat), ' ', ''), ',')" in s
    )
    assert "array_contains(" in s and "gbx_rst_median(" in s


def test_index_functions_filter_assets_missing_the_bands():
    s = by_name(ddl())["raster_index_stats"]
    for b in ("B04", "B08", "B12", "B03"):
        assert f"array_position(r.`bands`, '{b}') > 0" in s


def test_resolution_reaches_every_read_and_the_comment_names_the_cap_fix():
    for s in ddl():
        assert re.search(
            r"gbx_rst_fromfile\(r\.`file`, 'GTiff',.*?resolution\)", s, re.S
        )
        assert "coarser resolution" in s


def test_zonal_uses_the_overlap_mean():
    s = by_name(ddl())["raster_zonal"]
    for f in ("gbx_rst_merge(", "gbx_rst_align_to(", "gbx_rst_combineavg("):
        assert f in s


def test_bad_names_refused_with_a_fix():
    with pytest.raises(ValueError, match="Fix:"):
        gs.genie_surface(source="a.b", schema=SCH, uc_schema=UC, dry_run=True)
    with pytest.raises(ValueError, match="Fix:"):
        gs.genie_surface(source="a.b.c d", schema=SCH, uc_schema=UC, dry_run=True)


class _FakeSpark:
    """A session that answers DESCRIBE TABLE with the rows of a FILE column of the given type and records every statement."""

    def __init__(self, file_type, describe_fails=False):
        from pyspark.sql import Row

        self.rows = [
            Row(col_name="asset_id", data_type="string", comment=None),
            Row(col_name="file", data_type=file_type, comment=None),
        ]
        self.describe_fails = describe_fails
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        if statement.startswith("DESCRIBE TABLE"):
            if self.describe_fails:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
            rows = self.rows
            return type("R", (), {"collect": lambda _self: rows})()
        return None


def _run(spark, **kw):
    return gs.genie_surface(spark, source=SRC, schema=SCH, uc_schema=UC, **kw)


@pytest.mark.parametrize(
    "file_type", ["file external", "file managed", "FILE MANAGED", "file"]
)
def test_any_file_column_is_refused_before_any_function_is_created(file_type):
    """The functions read the column through gbx_rst_fromfile, which no FILE reaches on Databricks SQL 2026.49 and later."""
    spark = _FakeSpark(file_type)
    with pytest.raises(ValueError) as e:
        _run(spark)
    msg = str(e.value)
    assert "FILE_ACCESS_IN_CATALOG_OBJECT" in msg and "managed or external" in msg
    assert "`file`" in msg and "Fix:" in msg
    assert "pinned to Databricks SQL 2026.48" in msg and "dry_run=True" in msg
    assert "pre-aggregate" in msg and "query that table" in msg
    assert not any(s.startswith("CREATE") for s in spark.statements)


def test_the_refusal_names_a_file_column_given_by_file_col():
    spark = _FakeSpark("file external")
    spark.rows[1] = type(spark.rows[1])(
        col_name="cog", data_type="file external", comment=None
    )
    with pytest.raises(ValueError, match="`cog`"):
        _run(spark, file_col="cog")


def test_a_column_that_is_no_file_type_or_cannot_be_described_is_left_to_create():
    # a STRING column, a missing table: the check says nothing it cannot know; the CREATE reports its own error
    # (a STRING column has no FILE contents to refuse)
    for spark in (
        _FakeSpark("string"),
        _FakeSpark("file external", describe_fails=True),
    ):
        assert len(_run(spark)) == len(gs.FUNCTIONS)


def test_a_dry_run_reads_no_table_and_checks_nothing():
    spark = _FakeSpark("file managed")
    assert len(_run(spark, dry_run=True)) == len(gs.FUNCTIONS)
    assert spark.statements == []


def test_histogram_band_key_matches_the_manifest():
    from databricks.labs.gbx import manifest

    assert "`band_<i>`" in manifest.load().functions["gbx_rst_histogram"].doc.returns
    s = by_name(ddl())["raster_histogram"]
    assert "concat('band_', CAST(" in s and "posexplode(" in s
    # UC refuses a SQL or Python function inside a generator: the histogram is computed before posexplode
    assert not re.search(r"(posexplode|explode)\([^)]*gbx_rst_", s)


def test_one_shared_parameter_prefix_in_every_signature():
    shared = ["asset_filter", "area_wkt", "date_from", "date_to", "product", "tier"]
    for s in ddl():
        sig = s[s.index("(") + 1 : s.index("RETURNS")]
        names = re.findall(r"(?:^|, |\n)\s*(\w+) (?:STRING|INT|DOUBLE)", sig)
        assert names[:6] == shared and names[-1] == "resolution", names


def test_median_condition_has_no_lambda_so_it_folds():
    # a higher-order function is not foldable: with a lambda the median UDF would run on every row
    for fn in (
        "raster_stats",
        "raster_index_stats",
        "raster_terrain_stats",
        "raster_zonal",
    ):
        s = by_name(ddl())[fn]
        cond = re.search(
            r"CASE WHEN (array_contains\(.*?, 'median'\))\s+THEN", s, re.S
        ).group(1)
        assert "->" not in cond and "transform(" not in cond, cond
    s = by_name(ddl())["raster_change"]
    assert "CASE WHEN lower(trim(stat)) = 'median'" in s


def test_parameters_are_qualified_with_the_function_name_in_the_filters():
    s = by_name(ddl())["raster_stats"]
    assert "r.`product` = lower(trim(raster_stats.product))" in s
    assert "r.`tier` = lower(trim(raster_stats.tier))" in s
    assert "raster_stats.resolution) AS t" in s


def test_every_all_test_ignores_case_and_spaces():
    for s in ddl():
        tests = re.findall(r"(\S+) = 'all'", s)
        assert tests and all(t.endswith("))") for t in tests), tests
        assert "<> 'all'" not in s
        assert "lower(trim(raster_" in s


def test_a_table_is_read_once_per_function_body():
    # a CTE with a UDF column that two CTEs read is inlined twice by Spark: every asset would be read twice
    s = by_name(ddl())["raster_zonal"]
    assert len(re.findall(r"FROM g\b", s)) == 1
    assert "FROM ag" in s and "count(a) AS assets" in s


def test_zonal_comment_names_the_asset_limit_and_the_three_area_forms():
    for name, s in by_name(ddl()).items():
        comment = re.search(r"COMMENT '(.*?)'\nRETURN", s, re.S).group(1)
        assert "(SELECT st_astext(geom) FROM zones" in comment
        assert (
            "LATERAL raster_" in comment
            and "Never use LATERAL over a GEOMETRY column" in comment
        )
    z = by_name(ddl())["raster_zonal"]
    assert (
        f"Use at most {gs._ZONAL_MAX_ASSETS} assets" in z and gs._ZONAL_MAX_ASSETS == 6
    )


def test_every_statement_parses_in_spark(spark):
    parser = spark._jsparkSession.sessionState().sqlParser()
    for s in ddl():
        parser.parsePlan(s)
        parser.parsePlan(s.split("\nRETURN ", 1)[1])


def test_the_guard_branch_reads_every_guard_column():
    for fn, s in by_name(ddl()).items():
        n = len(re.findall(r" AS g(\d+)\b", s.split("sel AS (")[0]))
        tail = s.rsplit("\nUNION ALL SELECT ", 1)[1]
        assert "FROM chk WHERE" in tail, fn
        for i in range(n):
            assert f"chk.g{i} IS NOT NULL" in tail, (fn, i)
        assert n >= 3, fn


# --- run the generated bodies on an empty table in local Spark ------------------------------------------------------
_VALID = {
    "asset_filter": "'all'",
    "area_wkt": "'all'",
    "date_from": "'all'",
    "date_to": "'all'",
    "product": "'all'",
    "tier": "'all'",
    "resolution": "80.0",
    "band": "1",
    "stat": "'avg'",
    "index": "'ndvi'",
    "operation": "'slope'",
    "n_buckets": "10",
    "min_val": "0.0",
    "max_val": "1.0",
    "date_from_b": "'all'",
    "date_to_b": "'all'",
}


@pytest.fixture(scope="module")
def empty_surface(spark):
    """The seven bodies, runnable in local Spark: the UC functions are Python stubs and the source is an empty view.

    They run in a session of their own (`newSession`), so the stubs, the views and the session variables the bodies need
    are gone with it and never reach the other modules that share the `spark` fixture.
    """
    spark = spark.newSession()
    from pyspark.sql.types import (
        ArrayType,
        BooleanType,
        DateType,
        DoubleType,
        IntegerType,
        LongType,
        MapType,
        StringType,
        StructField,
        StructType,
    )

    spark.createDataFrame(
        [],
        "asset_id string, product string, tier string, acquired_date date, bands array<string>, file string, footprint string",
    ).createOrReplaceTempView("rasters_empty")
    for view, pixels in (
        ("rasters_refl", "0.1,0.4"),
        ("rasters_scaled", "1000,4000"),
    ):  # one asset: red,nir
        spark.sql(
            f"SELECT 'a1' asset_id, 'p' product, 'standard' tier, DATE'2024-05-01' acquired_date, "
            f"array('B04', 'B08', 'B03', 'B12') bands, '{pixels}' file, 'x' footprint"
        ).createOrReplaceTempView(view)
    tile = StringType()
    partial = ArrayType(
        StructType(
            [StructField(k, DoubleType()) for k in ("sum", "count", "m2", "min", "max")]
        )
    )
    stubs = {
        "gbx_rst_fromfile": tile,
        "gbx_rst_srid": IntegerType(),
        "gbx_rst_numbands": IntegerType(),
        "gbx_rst_pixelwidth": DoubleType(),
        "gbx_rst_stats_partial": partial,
        "gbx_rst_median": ArrayType(DoubleType()),
        "gbx_rst_histogram": MapType(StringType(), ArrayType(LongType())),
        "gbx_rst_merge": tile,
        "gbx_rst_align_to": tile,
        "gbx_rst_combineavg": tile,
        "st_geomfromwkt": tile,
        "st_intersects": BooleanType(),
    }
    for i in tuple(o for o in gs.TERRAIN if o != "none"):
        stubs["gbx_rst_" + i] = tile
    for name, rt in stubs.items():
        spark.udf.register(name, lambda *a: None, rt)

    # Real arithmetic over a tile stand-in: the string "red,nir" of the one pixel (the file column holds it).
    def px(t):
        red, nir = (float(v) for v in t.split(","))
        return red, nir

    spark.udf.register("gbx_rst_fromfile", lambda path, *a: path, tile)
    spark.udf.register(
        "gbx_rst_ndvi",
        lambda t, ri, ni: (lambda r, n: str((n - r) / (n + r)))(*px(t)),
        tile,
    )
    spark.udf.register(
        "gbx_rst_nbr",
        lambda t, ri, ni: (lambda r, n: str((r - n) / (n + r)))(*px(t)),
        tile,
    )
    spark.udf.register(
        "gbx_rst_ndwi",
        lambda t, ri, ni: (lambda r, n: str((r - n) / (n + r)))(*px(t)),
        tile,
    )
    spark.udf.register(
        "gbx_rst_savi",
        lambda t, ri, ni, soil=0.5: (
            lambda r, n: str((n - r) / (n + r + float(soil)) * (1 + float(soil)))
        )(*px(t)),
        tile,
    )
    spark.udf.register(
        "gbx_rst_stats_partial",
        lambda t: None if t is None else [(float(t), 1.0, 0.0, float(t), float(t))],
        partial,
    )
    spark.udf.register(
        "gbx_rst_median",
        lambda t: None if t is None else [float(t)],
        ArrayType(DoubleType()),
    )

    def try_to_date(x):
        try:
            return datetime.date.fromisoformat(x.strip())
        except (ValueError, AttributeError):
            return None

    spark.udf.register(
        "try_to_date", try_to_date, DateType()
    )  # not in open-source Spark 4.0

    def run(fn, scale=1.0, view="rasters_empty", **override):
        stmt = by_name(ddl(reflectance_scale=scale))[fn]
        sig = stmt[stmt.index("(") + 1 : stmt.index("\nRETURNS TABLE")]
        body = stmt.split("\nRETURN ", 1)[1]
        body = body.replace(f"{fn}.", "session.").replace(
            "`geospatial_catalog`.`geobrix_uc`.", ""
        )
        body = body.replace("`geospatial_catalog`.`raster_genie`.`rasters`", view)
        for name, typ in re.findall(
            r"^\s*(\w+) (STRING|INT|DOUBLE) COMMENT", sig, re.M
        ):
            spark.sql(
                f"DECLARE OR REPLACE VARIABLE {name} {typ} DEFAULT {override.get(name, _VALID[name])}"
            )
        return spark.sql(body).collect()

    return run


@pytest.mark.parametrize(
    "band", ["B04') OR true OR ('", "B 04", "B04'", "", "a;b", "B04\n"]
)
def test_a_band_name_that_is_not_a_plain_name_is_refused(band):
    pairs = {
        "ndvi": (band, "B08"),
        "nbr": ("B08", "B12"),
        "savi": ("B04", "B08"),
        "ndwi": ("B03", "B08"),
    }
    with pytest.raises(ValueError, match="band name.*Fix:"):
        ddl(index_bands=pairs)
    pairs["ndvi"] = ("B04", band)
    with pytest.raises(ValueError, match="band name.*Fix:"):
        ddl(index_bands=pairs)


def test_plain_band_names_are_accepted():
    pairs = {i: ("nir08", "swir16") for i in gs.INDICES}
    assert "array_position(r.`bands`, 'nir08')" in " ".join(ddl(index_bands=pairs))


def test_the_runnable_surface_leaves_the_shared_session_clean(spark, empty_surface):
    empty_surface(
        "raster_stats"
    )  # declares the parameters as session variables, registers the stubs
    assert not spark.catalog.tableExists("rasters_empty")
    for name in ("tier", "gbx_rst_ndvi(1, 2, 3)", "try_to_date('2024-01-01')"):
        with pytest.raises(Exception):
            spark.sql(f"SELECT {name}").collect()


@pytest.mark.parametrize("fn", ["raster_" + f for f in gs.FUNCTIONS])
def test_a_valid_call_over_no_rows_returns_no_data(empty_surface, fn):
    rows = empty_surface(fn)
    if fn in (
        "raster_change",
        "raster_zonal",
    ):  # one summary row per period or statistic: no asset, no value
        assert rows and all(r["assets"] == 0 and r["value"] is None for r in rows)
    else:
        assert rows == []


@pytest.mark.parametrize(
    "fn,bad,msg",
    [
        (
            "raster_index_stats",
            {"index": "''"},
            "index must be one of ndvi, nbr, savi, ndwi",
        ),
        ("raster_index_stats", {"index": "'NULL'"}, "index must be one of"),
        ("raster_index_stats", {"stat": "'avg,bogus'"}, "stat must be one of"),
        (
            "raster_stats",
            {"tier": "'gold'"},
            "tier must be one of all, standard, enhanced",
        ),
        (
            "raster_stats",
            {"date_from": "'last week'"},
            "date_from must be all or a date",
        ),
        ("raster_stats", {"band": "0"}, "band must be a whole number from 1"),
        ("raster_histogram", {"band": "-2"}, "band must be a whole number from 1"),
        ("raster_terrain_stats", {"operation": "'sobel'"}, "operation must be one of"),
        ("raster_change", {"date_to_b": "'soon'"}, "date_to_b must be all or a date"),
        ("raster_zonal", {"index": "''"}, "index must be one of"),
    ],
)
def test_a_bad_value_raises_even_when_no_row_is_selected(empty_surface, fn, bad, msg):
    with pytest.raises(Exception, match=msg):
        empty_surface(fn, **bad)


def test_case_and_spaces_in_vocabulary_and_all_are_accepted(empty_surface):
    assert (
        empty_surface(
            "raster_index_stats",
            index="' NDVI '",
            stat="' AVG , Max '",
            tier="' ALL '",
            date_from="' ALL '",
        )
        == []
    )


# --- reflectance_scale: SAVI on scaled imagery ---------------------------------------------------------------------
SAVI_RE = (
    r"gbx_rst_savi\(\w+\.t, CAST\(array_position\(\w+\.bands, 'B04'\) AS INT\), "
    r"CAST\(array_position\(\w+\.bands, 'B08'\) AS INT\)"
)
UCQ = "`geospatial_catalog`.`geobrix_uc`."


def test_a_scaled_surface_calls_savi_with_the_scaled_soil_factor_and_rescales_the_value():
    scaled = by_name(ddl(reflectance_scale=10000.0))
    base = by_name(ddl())
    for fn in ("raster_index_stats", "raster_change", "raster_zonal"):
        s = scaled[fn]
        assert re.search(SAVI_RE + r", 5000\.0\)", s.replace(UCQ, "")), fn
        assert ", 5000.0)" in s
        assert (
            "lower(trim(index)) = 'savi' AND" in s
            and "THEN (1.5D / 5001.0D) ELSE 1.0 END" in s
        ), fn
        assert "<> 'count'" in s, fn
        # the ndvi, nbr and ndwi branches are the same text with and without the scale
        for i in ("ndvi", "nbr", "ndwi"):
            branch = re.search(
                rf"WHEN '{i}' THEN [^\n]*gbx_rst_{i}\([^\n]*", base[fn]
            ).group(0)
            assert branch in s
    assert ddl(reflectance_scale=10000) == ddl(
        reflectance_scale=10000.0
    )  # an int scale is accepted


def test_the_default_scale_adds_no_arithmetic():
    assert ddl() == ddl(reflectance_scale=1.0)
    for s in ddl():
        assert "1.5D /" not in s and "5000.0" not in s and "ELSE 1.0 END" not in s
    for fn in ("raster_index_stats", "raster_change", "raster_zonal"):
        assert re.search(SAVI_RE + r"\)", by_name(ddl())[fn].replace(UCQ, "")), fn


def test_a_reflectance_scale_is_checked():
    for bad in (0, -1.0, float("inf"), float("nan"), True, "10000", None):
        with pytest.raises(ValueError, match="Fix:"):
            ddl(reflectance_scale=bad)


def test_the_savi_factor_is_exact_for_any_scale():
    def savi(red, nir, soil):
        return (nir - red) / (nir + red + soil) * (1 + soil)

    for scale in (1.0, 255.0, 10000.0):
        red, nir = 0.1 * scale, 0.4 * scale
        k = 1.5 / (1 + 0.5 * scale)
        assert savi(red, nir, 0.5 * scale) * k == pytest.approx(savi(0.1, 0.4, 0.5))


def test_savi_over_scaled_imagery_equals_savi_over_reflectance_in_spark(empty_surface):
    expected = (0.4 - 0.1) / (0.4 + 0.1 + 0.5) * 1.5
    stats = "'avg,min,max,median,count'"
    refl = empty_surface(
        "raster_index_stats", view="rasters_refl", index="'savi'", stat=stats
    )
    scaled = empty_surface(
        "raster_index_stats",
        scale=10000.0,
        view="rasters_scaled",
        index="'savi'",
        stat=stats,
    )
    for rows in (refl, scaled):
        got = {r["stat"]: r["value"] for r in rows}
        assert got["count"] == 1.0
        for st in ("avg", "min", "max", "median"):
            assert got[st] == pytest.approx(expected), (st, got)
    # without the scale the soil term vanishes: SAVI comes out as 1.5 x NDVI (0.9, not 0.45)
    wrong = empty_surface(
        "raster_index_stats", view="rasters_scaled", index="'savi'", stat="'avg'"
    )
    assert wrong[0]["value"] == pytest.approx(0.9, rel=1e-3)
    # NDVI is a ratio: unchanged by the scale
    ndvi = empty_surface(
        "raster_index_stats",
        scale=10000.0,
        view="rasters_scaled",
        index="'ndvi'",
        stat="'avg'",
    )
    assert ndvi[0]["value"] == pytest.approx(0.6)


def test_the_scaled_change_agrees_with_reflectance_in_spark(empty_surface):
    rows = empty_surface(
        "raster_change",
        scale=10000.0,
        view="rasters_scaled",
        index="'savi'",
        stat="'avg'",
    )
    got = {r["period"]: r["value"] for r in rows}
    assert (
        got["a"] == pytest.approx(0.45)
        and got["b"] == pytest.approx(0.45)
        and got["change"] == pytest.approx(0)
    )
    # both windows hold the same one asset: the change row counts it once
    assets = {r["period"]: r["assets"] for r in rows}
    assert assets == {"a": 1, "b": 1, "change": 1}

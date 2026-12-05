import datetime
import os
import re
import sys

import pytest

from databricks.labs.gbx.uc import genie_surface as gs

os.environ.setdefault(
    "PYSPARK_PYTHON", sys.executable
)  # local Python workers match the driver

SRC, SCH, UC = (
    "geospatial_catalog.raster_genie.rasters",
    "geospatial_catalog.raster_genie",
    "geospatial_catalog.geobrix_uc",
)


def ddl():
    return gs.genie_surface(source=SRC, schema=SCH, uc_schema=UC, dry_run=True)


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
    """The seven bodies, runnable in local Spark: the UC functions are Python stubs and the source is an empty view."""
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
    for i in gs.INDICES + tuple(o for o in gs.TERRAIN if o != "none"):
        stubs["gbx_rst_" + i] = tile
    for name, rt in stubs.items():
        spark.udf.register(name, lambda *a: None, rt)

    def try_to_date(x):
        try:
            return datetime.date.fromisoformat(x.strip())
        except (ValueError, AttributeError):
            return None

    spark.udf.register(
        "try_to_date", try_to_date, DateType()
    )  # not in open-source Spark 4.0

    def run(fn, **override):
        stmt = by_name(ddl())[fn]
        sig = stmt[stmt.index("(") + 1 : stmt.index("\nRETURNS TABLE")]
        body = stmt.split("\nRETURN ", 1)[1]
        body = body.replace(f"{fn}.", "session.").replace(
            "`geospatial_catalog`.`geobrix_uc`.", ""
        )
        body = body.replace(
            "`geospatial_catalog`.`raster_genie`.`rasters`", "rasters_empty"
        )
        for name, typ in re.findall(
            r"^\s*(\w+) (STRING|INT|DOUBLE) COMMENT", sig, re.M
        ):
            spark.sql(
                f"DECLARE OR REPLACE VARIABLE {name} {typ} DEFAULT {override.get(name, _VALID[name])}"
            )
        return spark.sql(body).collect()

    return run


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

import re

import pytest

from databricks.labs.gbx.uc import genie_surface as gs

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


def test_every_statement_parses_in_spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    spark = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    parser = spark._jsparkSession.sessionState().sqlParser()
    for s in ddl():
        parser.parsePlan(s)
        parser.parsePlan(s.split("\nRETURN ", 1)[1])

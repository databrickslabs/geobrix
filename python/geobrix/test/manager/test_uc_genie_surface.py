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
    assert s.count("gbx_rst_stats_partial(") == 1 and "split(lower(stat), ',')" in s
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

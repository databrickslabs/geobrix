"""The gold functions: screen_aoi, wells_on_slope's contract, assets_near, latest_readings and tile, and the files that serve them.

The SQL of each function is run on a local Spark through `serving/_gold.py` (`host_body`): the tables are temp views over the fixture
world of `gold_geo.py`, the product spatial functions are shapely and h3 stand-ins, and every number is compared with an oracle
computed in Python from the same rows. The product functions themselves are checked on the workspace by the serving task's `check` step.
"""

import re
import sys
from pathlib import Path

import gold_geo as G
import numpy as np
import shapely

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")

LAKEFLOW = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAKEFLOW / "serving"))
import _gold as GOLD  # noqa: E402


@pytest.fixture(scope="module")
def world(spark):
    w = G.World()
    w.register_views(spark)
    return w


def rows(spark, function, **args):
    return spark.sql(GOLD.host_body(function, args)).collect()


def metrics(spark, wkt, name=None):
    """`{metric: value}` of screen_aoi for an area."""
    return {r.metric: r.value for r in rows(spark, "screen_aoi", aoi_wkt=wkt, aoi_name=name)}


def details(spark, wkt, name=None):
    return {r.metric: r.detail for r in rows(spark, "screen_aoi", aoi_wkt=wkt, aoi_name=name)}


def km(g_5070):
    return g_5070.length / 1000.0


# --- the brief's cases: outside, bowtie, across the line ------------------------------------------------------------------


def test_screen_aoi_outside_extent_is_all_zero(spark, world):
    m = metrics(spark, G.OUTSIDE_AOI)
    assert m and all(v == 0 for v in m.values()), m


def test_screen_aoi_bowtie_is_repaired_not_raised(spark, world):
    m = metrics(spark, G.BOWTIE_AOI)
    assert "wells_total" in m


def test_screen_aoi_across_state_line_counts_both_states(spark, world):
    m = metrics(spark, G.CROSS_LINE_AOI)
    assert m["wells_tx"] > 0 and m["wells_nm"] > 0
    assert m["wells_total"] == m["wells_tx"] + m["wells_nm"]


def test_the_bowtie_is_counted_as_its_two_triangles(spark, world):
    """The repaired bowtie covers the two triangles, so a well inside one is counted and a well in the gap is not."""
    wkt = "POLYGON((-103.40 32.02, -103.20 32.30, -103.20 32.02, -103.40 32.30, -103.40 32.02))"
    fixed = G.parse_aoi(wkt)
    assert fixed.geom_type == "MultiPolygon"
    want = sum(1 for w in world.wells if fixed.contains(shapely.Point(w[5], w[6])) or fixed.intersects(shapely.Point(w[5], w[6])))
    assert metrics(spark, wkt)["wells_total"] == want > 0


# --- exact numbers against an oracle --------------------------------------------------------------------------------------


def oracle(world, wkt):
    aoi = G.parse_aoi(wkt)
    a5070 = G.to_5070(aoi)
    inside = [w for w in world.wells if aoi.intersects(shapely.Point(w[5], w[6]))]
    out = {
        "wells_total": len(inside),
        "wells_tx": sum(w[1] == "TX" for w in inside),
        "wells_nm": sum(w[1] == "NM" for w in inside),
    }
    for status in G.STATUSES + ["Unknown"]:
        out["wells_" + status.lower().replace("-", "_").replace(" ", "_")] = sum(w[3] == status for w in inside)
    out["pipeline_km"] = sum(km(G.to_5070(shapely.intersection(p[2], aoi))) for p in world.pipelines if aoi.intersects(p[2]))
    out["roads_km"] = sum(km(G.to_5070(shapely.intersection(r[1], aoi))) for r in world.roads if aoi.intersects(r[1]))
    fed = shapely.union_all([shapely.intersection(f[1], aoi) for f in world.federal if aoi.intersects(f[1])] or [shapely.Polygon()])
    out["federal_land_pct"] = 100.0 * G.to_5070(fed).area / a5070.area if not fed.is_empty else 0.0
    hit = [w for w in world.watersheds if w[1] == 12 and aoi.intersects(w[4])]
    out["watersheds_hu12"] = len(hit)
    gauges = {g[0]: g[1] for g in world.gauges if any(w[4].intersects(shapely.Point(g[2], g[3])) for w in hit)}
    out["gauges_in_watersheds"] = len(gauges)
    out["gauges_falling"] = sum(t == "falling" for t in gauges.values())
    return out


@pytest.mark.parametrize("wkt", [G.CROSS_LINE_AOI, G.WHOLE_AOI, G.INSIDE_MONSTER_AOI])
def test_screen_aoi_numbers_equal_the_oracle(spark, world, wkt):
    got, want = metrics(spark, wkt), oracle(world, wkt)
    for k, v in want.items():
        if k == "federal_land_pct":
            # the chips are H3 cells cut to the polygon: the same area to a fraction of a percent
            assert got[k] == pytest.approx(v, rel=0.01, abs=0.05), (k, got[k], v)
        else:
            assert got[k] == pytest.approx(v, rel=1e-6, abs=1e-6), (k, got[k], v)


def test_the_cross_line_area_exercises_every_part(spark, world):
    """The oracle comparison is only worth something when the area has every kind of thing in it."""
    m = metrics(spark, G.CROSS_LINE_AOI)
    assert m["pipeline_km"] > 0 and m["roads_km"] > 0 and m["federal_land_pct"] > 1
    assert m["watersheds_hu12"] == 2 and m["gauges_in_watersheds"] >= 2 and m["gauges_falling"] >= 1
    assert sum(m["wells_" + s] for s in ("active", "permitted", "shut_in", "plugged", "dry_hole", "cancelled", "unknown")) == m["wells_total"]


def test_status_rows_carry_the_state_split(spark, world):
    d = details(spark, G.CROSS_LINE_AOI)
    m = metrics(spark, G.CROSS_LINE_AOI)
    assert d["wells_active"] == f"TX {int(m['wells_active']) - int(d['wells_active'].split('NM ')[1])}, NM {d['wells_active'].split('NM ')[1]}"
    assert "Draw" in d["watersheds_hu12"] and "(130700000001)" in d["watersheds_hu12"]
    assert "G1" in d["gauges_falling"] and "G3" in d["gauges_falling"]
    assert "Acme Pipe" in d["pipeline_km"]


def test_a_status_outside_the_vocabulary_is_in_the_total_only(spark, world):
    m = metrics(spark, G.WHOLE_AOI)
    assert m["wells_total"] > sum(m["wells_" + s] for s in ("active", "permitted", "shut_in", "plugged", "dry_hole", "cancelled", "unknown"))


# --- the monster join: cells first ----------------------------------------------------------------------------------------


def test_an_area_inside_the_cut_polygon_is_all_federal(spark, world):
    assert metrics(spark, G.INSIDE_MONSTER_AOI)["federal_land_pct"] == pytest.approx(100.0, abs=0.5)


def test_an_area_in_the_hole_of_the_cut_polygon_is_not_federal(spark, world):
    hole = "POLYGON((-103.10 32.20, -102.98 32.20, -102.98 32.30, -103.10 32.30, -103.10 32.20))"
    assert metrics(spark, hole)["federal_land_pct"] == pytest.approx(0.0, abs=0.5)


def test_a_feature_that_was_cut_is_not_counted_twice(spark, world):
    """A cut feature is read from its chips only: its whole geometry must not also be intersected."""
    m = metrics(spark, G.INSIDE_MONSTER_AOI)
    assert m["federal_land_pct"] <= 100.0 + 1e-9


def test_the_whole_feature_is_read_directly(spark, world):
    assert metrics(spark, G.WHOLE_AOI)["federal_land_pct"] == pytest.approx(100.0, abs=0.01)


def test_the_cell_join_uses_the_cell_id_before_any_geometry():
    """The SQL joins the area's cells to the chips on the cell id, and intersects only where both are edge cells."""
    sql = GOLD.sql_file("screen_aoi.sql")
    assert re.search(r"JOIN \{\{chips\}\} m ON m\.cell = ac\.cell", sql)
    # the intersection is the last branch of the CASE: after the whole-cell cases
    case = sql[sql.index("WHEN ac.aoi_core") : sql.index("END) AS m2")]
    assert case.index("WHEN ac.aoi_core") < case.index("WHEN m.core") < case.index("{{st_intersection}}")


# --- degenerate and bad areas never raise ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "wkt",
    [
        None,
        "",
        "garbage",
        "POLYGON((1 1, 1 1, 1 1, 1 1))",  # zero area
        "POLYGON((-103.2 32.1, -103.1 32.1, -103.0 32.1, -103.2 32.1))",  # a flat triangle
        "POLYGON EMPTY",
        "LINESTRING(-103.3 32.0, -102.9 32.0)",  # crosses no line of the fixture
        "POINT(-103.1 32.2)",
        "POLYGON((0 0, 1 0, 1 1, 0 1",  # cut off
    ],
)
def test_a_degenerate_or_bad_area_gives_zero_areas_and_lengths_never_an_error(spark, world, wkt):
    """A polygon with no area, a line and a point have no area or length of anything inside them (a well on the line is still a well)."""
    m = metrics(spark, wkt)
    assert m["federal_land_pct"] == 0 and m["pipeline_km"] == 0 and m["roads_km"] == 0
    # the raster function is never asked about an area without an area
    assert all(m[k] == 0 for k, _ in G.METRICS)


@pytest.mark.parametrize("wkt", [None, "", "garbage", "POLYGON EMPTY", "POLYGON((0 0, 1 0, 1 1, 0 1"])
def test_an_area_that_does_not_parse_or_is_empty_gives_zero_for_every_metric(spark, world, wkt):
    m = metrics(spark, wkt)
    assert m and all(v == 0 for v in m.values()), m


def test_a_zero_area_polygon_has_no_federal_share(spark, world):
    assert metrics(spark, "POLYGON((-103.2 32.1, -103.1 32.1, -103.0 32.1, -103.2 32.1))")["federal_land_pct"] == 0


def test_every_call_returns_the_same_metrics_in_the_same_order(spark, world):
    a = [r.metric for r in rows(spark, "screen_aoi", aoi_wkt=G.CROSS_LINE_AOI, aoi_name=None)]
    b = [r.metric for r in rows(spark, "screen_aoi", aoi_wkt=G.OUTSIDE_AOI, aoi_name=None)]
    c = [r.metric for r in rows(spark, "screen_aoi", aoi_wkt=None, aoi_name=None)]
    assert a == b == c
    assert len(a) == len(set(a)) and a[0] == "wells_total"
    for want in ("wells_tx", "wells_nm", "pipeline_km", "federal_land_pct", "roads_km", "watersheds_hu12", "gauges_falling", "slope_gt_10pct_acres"):
        assert want in a


def test_units_are_never_null(spark, world):
    assert all(r.unit for r in rows(spark, "screen_aoi", aoi_wkt=G.CROSS_LINE_AOI, aoi_name=None))


# --- the raster metrics: a table for a preset, the function for the rest ------------------------------------------------


def test_a_preset_name_reads_the_table_not_the_function(spark, world):
    m = metrics(spark, G.CROSS_LINE_AOI, "hero")
    assert all(m[k] == G.PRESET_VALUE for k, _ in G.METRICS)
    assert details(spark, G.CROSS_LINE_AOI, "hero")["mean_slope_pct"] == "precomputed for hero"


def test_the_exact_polygon_of_a_preset_is_read_as_that_preset_when_there_is_no_name(spark, world):
    """The app sends the hero polygon without a name: it must not pay for a live raster read."""
    m = metrics(spark, G.PRESETS["hero"])
    assert all(m[k] == G.PRESET_VALUE for k, _ in G.METRICS)
    assert details(spark, G.PRESETS["hero"])["mean_slope_pct"] == "precomputed for hero"
    # the same ring written from another corner is the same polygon
    turned = "POLYGON((-103.625 31.965, -103.625 32.0, -103.665 32.0, -103.665 31.965, -103.625 31.965))"
    assert metrics(spark, turned)["mean_slope_pct"] == G.PRESET_VALUE
    assert metrics(spark, G.PRESETS["escarpment"])["mean_slope_pct"] == G.PRESET_VALUE


def test_a_polygon_that_is_nearly_a_preset_is_read_live(spark, world):
    moved = "POLYGON((-103.665 31.965, -103.625 31.965, -103.625 32.001, -103.665 32.001, -103.665 31.965))"
    assert metrics(spark, moved)["mean_slope_pct"] == G.RASTER_VALUE


def test_a_name_wins_over_the_polygon(spark, world):
    assert metrics(spark, G.PRESETS["hero"], "my lease")["mean_slope_pct"] == G.RASTER_VALUE
    assert details(spark, G.CROSS_LINE_AOI, "escarpment")["mean_slope_pct"] == "precomputed for escarpment"


def test_the_preset_polygons_are_those_of_the_land_task():
    from land import sources

    assert GOLD.PRESETS == {"hero": sources.HERO_AOI_WKT, "escarpment": sources.ESCARPMENT_AOI_WKT}
    assert G.PRESETS == GOLD.PRESETS


def test_no_name_calls_the_function(spark, world):
    m = metrics(spark, G.WHOLE_AOI)
    assert all(m[k] == G.RASTER_VALUE for k, _ in G.METRICS)
    assert details(spark, G.WHOLE_AOI)["mean_slope_pct"] == "read from the rasters now"


def test_a_name_that_is_not_a_preset_calls_the_function(spark, world):
    assert metrics(spark, G.WHOLE_AOI, "my lease")["mean_slope_pct"] == G.RASTER_VALUE


def test_the_function_gives_zeros_for_an_area_the_rasters_do_not_cover(spark, world):
    m = metrics(spark, G.OUTSIDE_AOI)
    assert all(m[k] == 0 for k, _ in G.METRICS)


def test_the_raster_function_is_not_called_for_a_preset_or_an_empty_area():
    """The function's argument is NULL (so the function returns at once) for a preset name and for an area without an area."""
    sql = GOLD.sql_file("screen_aoi.sql")
    arg = sql[sql.index("{{raster_stats}}(") : sql.index(") r\n")]
    assert "{{preset_name}} IN ({{preset_names}})" in arg
    assert "= 0 THEN NULL" in arg and "ELSE screen_aoi.aoi_wkt" in arg
    # a subquery cannot be an argument of a table function, so the condition is made of the parameters alone
    assert "SELECT" not in arg.upper().replace("SCREEN_AOI", "")


# --- assets_near ----------------------------------------------------------------------------------------------------------


def nearest(world, lon, lat, radius_m):
    r = min(max(radius_m, 0.0), 15000.0)
    found = [(G.haversine_m(lon, lat, w[5], w[6]), w[0]) for w in world.wells]
    return sorted((d, i) for d, i in found if d <= r)


@pytest.mark.parametrize("radius_m", [50.0, 300.0, 1000.0, 5000.0])
def test_assets_near_finds_exactly_the_wells_within_the_radius(spark, world, radius_m):
    rng = np.random.default_rng(3)
    # a point on a well, a point between wells, and a few random points around the line
    points = [(world.wells[10][5], world.wells[10][6]), (-103.071, 32.113)] + [(float(rng.uniform(-103.4, -102.9)), float(rng.uniform(32.0, 32.4))) for _ in range(4)]
    for lon, lat in points:
        got = [(r.distance_m, r.asset_id) for r in rows(spark, "assets_near", lon=lon, lat=lat, radius_m=radius_m)]
        want = nearest(world, lon, lat, radius_m)[:500]
        assert [i for _, i in got] == [i for _, i in want]
        assert [d for d, _ in got] == pytest.approx([d for d, _ in want])


def test_assets_near_is_ordered_by_distance_and_shaped(spark, world):
    r = rows(spark, "assets_near", lon=-103.07, lat=32.2, radius_m=5000.0)
    assert len(r) > 3
    d = [x.distance_m for x in r]
    assert d == sorted(d)
    assert r[0].asset_class == "well" and r[0].state in ("TX", "NM") and r[0].lon is not None and r[0].lat is not None
    assert set(r[0].asDict()) == {"asset_class", "asset_id", "state", "operator", "status", "well_type", "lon", "lat", "distance_m"}


def test_assets_near_is_capped_at_500_rows(spark, world):
    assert len(rows(spark, "assets_near", lon=-103.07, lat=32.2, radius_m=15000.0)) == min(500, len(nearest(world, -103.07, 32.2, 15000.0)))


def test_the_radius_is_capped_at_15_km(spark, world):
    # the k-ring is capped with the radius, so a larger radius means 15 km, not a wrong answer
    big = {r.asset_id for r in rows(spark, "assets_near", lon=-103.07, lat=32.2, radius_m=1.0e6)}
    assert big == {r.asset_id for r in rows(spark, "assets_near", lon=-103.07, lat=32.2, radius_m=15000.0)}


@pytest.mark.parametrize("args", [dict(lon=None, lat=32.2, radius_m=500.0), dict(lon=-103.07, lat=None, radius_m=500.0), dict(lon=-103.07, lat=32.2, radius_m=None), dict(lon=-103.07, lat=32.2, radius_m=-5.0)])
def test_assets_near_with_a_missing_or_negative_argument_gives_no_rows(spark, world, args):
    assert rows(spark, "assets_near", **args) == []


def test_assets_near_in_the_middle_of_nowhere_gives_no_rows(spark, world):
    assert rows(spark, "assets_near", lon=-110.0, lat=40.0, radius_m=500.0) == []


# --- latest_readings -----------------------------------------------------------------------------------------------------


def test_latest_readings_in_an_area(spark, world):
    r = rows(spark, "latest_readings", aoi_wkt="POLYGON((-103.35 32.0, -103.15 32.0, -103.15 32.3, -103.35 32.3, -103.35 32.0))")
    assert sorted(x.gauge_id for x in r) == ["G1", "G2"]
    assert {x.gauge_id: x.trend for x in r} == {"G1": "falling", "G2": "rising"}
    assert [c for c in r[0].asDict()] == ["gauge_id", "ts", "value", "trend", "lon", "lat"]


@pytest.mark.parametrize("wkt", [None, "", "   "])
def test_latest_readings_without_an_area_gives_every_gauge(spark, world, wkt):
    assert len(rows(spark, "latest_readings", aoi_wkt=wkt)) == len(world.gauges)


@pytest.mark.parametrize("wkt", ["garbage", G.OUTSIDE_AOI, "POLYGON EMPTY"])
def test_latest_readings_of_an_area_that_is_bad_or_empty_gives_nothing(spark, world, wkt):
    assert rows(spark, "latest_readings", aoi_wkt=wkt) == []


# --- tile -----------------------------------------------------------------------------------------------------------------


@pytest.fixture()
def tiles(spark, world):
    cases = G.tile_id_cases()
    tile_rows = [("vector_basin", i, z, x, y, f"t{z}/{x}/{y}".encode(), "mvt") for z, x, y, i in cases]
    # the same id in another tileset must not be returned for the first
    tile_rows += [("naip", i, z, x, y, f"naip{z}/{x}/{y}".encode(), "webp") for z, x, y, i in cases[:3]]
    world.register_tiles(spark, tile_rows)
    return cases


def test_tile_finds_each_tile_by_its_address(spark, tiles):
    for z, x, y, _ in tiles:
        r = rows(spark, "tile", tileset="vector_basin", z=z, x=x, y=y)
        assert [bytes(v[0]) for v in r] == [f"t{z}/{x}/{y}".encode()], (z, x, y)


def test_tile_id_in_sql_equals_the_kernel_for_many_addresses(spark, world):
    """The Hilbert id worked out in the SQL equals `gbx_tile_id` (the library's own function) at every zoom."""
    from databricks.labs.gbx.tiles import _hilbert

    rng = np.random.default_rng(1)
    cases = [(z, int(rng.integers(0, 1 << z)), int(rng.integers(0, 1 << z))) for z in list(range(0, 32)) for _ in range(3)]
    want = [(z, x, y, int(_hilbert.tile_id(z, x, y))) for z, x, y in cases]
    world.register_tiles(spark, [("t", i, z, x, y, b"x", "mvt") for z, x, y, i in want])
    for z, x, y, i in want:
        r = rows(spark, "tile", tileset="t", z=z, x=x, y=y)
        assert len(r) == 1, (z, x, y, i)


def test_tile_takes_the_tileset_into_account(spark, tiles):
    z, x, y, _ = tiles[3]
    assert [bytes(v[0]) for v in rows(spark, "tile", tileset="naip", z=z, x=x, y=y)] == []
    z, x, y, _ = tiles[1]
    assert [bytes(v[0]) for v in rows(spark, "tile", tileset="naip", z=z, x=x, y=y)] == [f"naip{z}/{x}/{y}".encode()]


@pytest.mark.parametrize("zxy", [(40, 0, 0), (-1, 0, 0), (2, 4, 0), (2, 0, 4), (2, -1, 0), (0, 1, 0)])
def test_tile_outside_the_zoom_gives_no_row(spark, tiles, zxy):
    z, x, y = zxy
    assert rows(spark, "tile", tileset="vector_basin", z=z, x=x, y=y) == []


# --- the files: what each engine may use, and what the app calls ----------------------------------------------------------


def test_assets_near_uses_no_rt_forbidden_function():
    body = open(LAKEFLOW / "serving" / "sql" / "assets_near.sql").read().lower()
    assert not any(f in body for f in ("st_buffer", "st_simplify", "st_union_agg", "h3_tessellateaswkb", "st_concavehull", "st_envelope_agg"))


def sql_files():
    return sorted(p.name for p in (LAKEFLOW / "serving" / "sql").glob("*.sql"))


def test_every_sql_file_says_which_engine_runs_it():
    assert sql_files() == sorted(GOLD.ENGINES), "a new file in serving/sql must be added to ENGINES with its engine"
    assert set(GOLD.ENGINES.values()) <= {"dbsql", "rt"}


@pytest.mark.parametrize("name", sorted(n for n, e in GOLD.ENGINES.items() if e == "rt"))
def test_a_file_that_runs_on_rt_uses_no_function_rt_refuses(name):
    """Every serving/sql file that Lakehouse//RT runs: assets_near, latest_readings and tile."""
    text = GOLD.sql_file(name)
    code = "\n".join(line.split("--")[0] for line in text.splitlines())  # a comment may name a function it avoids
    used = set(re.findall(r"[a-z0-9_]+(?=\s*\()", code.lower())) | {n for n in GOLD.names_in(code)}
    bad = [f for f in GOLD.RT_FORBIDDEN if f in used or "{{" + f + "}}" in code]
    assert not bad, f"{name} calls {bad}, which Lakehouse//RT refuses"
    assert "gbx_" not in code.lower().replace("{{gbx}}", ""), f"{name} calls a GeoBrix function: a Python function with a Volume dependency cannot run on RT"


def test_the_forbidden_check_would_catch_a_buffer():
    code = "SELECT st_buffer(geom, 1) FROM t"
    used = set(re.findall(r"[a-z0-9_]+(?=\s*\()", code.lower()))
    assert "st_buffer" in used and "st_buffer" in GOLD.RT_FORBIDDEN


def test_the_rt_files_read_no_table_with_a_file_column():
    for name in (n for n, e in GOLD.ENGINES.items() if e == "rt"):
        assert "{{rasters}}" not in GOLD.sql_file(name), f"{name} reads rasters, which has a FILE column that RT cannot read"


@pytest.mark.parametrize("function", sorted(GOLD.FUNCTIONS))
def test_each_function_is_a_complete_statement_with_comments(function):
    ddl = GOLD.function_ddl(function, "cat", "sch", gbx_schema="cat.sch_gbx")
    assert "{{" not in ddl and ddl.lstrip().startswith("--") and "CREATE OR REPLACE FUNCTION `cat`.`sch`." + function + "(" in ddl
    assert re.search(r"\nCOMMENT '.{80,}'", ddl), "a function has a COMMENT an agent can read"
    params = re.search(r"FUNCTION [^(]+\((.*?)\)\s*RETURNS", ddl, re.S).group(1)
    for p in GOLD.FUNCTIONS[function][1]:
        line = [x for x in params.splitlines() if x.strip().startswith(p + " ")]
        assert line and "COMMENT '" in line[0], f"parameter {p} of {function} has no COMMENT"
    assert GOLD.comment_of(function)


def test_the_comment_of_each_function_has_an_example_an_agent_can_copy():
    for function in GOLD.FUNCTIONS:
        assert "Example: SELECT" in GOLD.comment_of(function), function


def test_the_app_calls_the_functions_as_they_are_declared():
    """`server/routes/engines.ts` calls `screen_aoi(:aoi_wkt)`, `screen_aoi(:aoi_wkt, :aoi_name)` and `assets_near(:lon, :lat, :radius_m)` by position."""
    ts = LAKEFLOW.parents[2] / "apps" / "strata" / "server" / "routes" / "engines.ts"
    if not ts.exists():
        pytest.skip("the app is not in this checkout")
    text = ts.read_text()
    calls = re.findall(r"\b(screen_aoi|assets_near)\(((?::\w+(?:, )?)+)\)", text)
    assert {f for f, _ in calls} == {"screen_aoi", "assets_near"}
    assert {a for f, a in calls if f == "screen_aoi"} == {":aoi_wkt", ":aoi_wkt, :aoi_name"}
    for function, args in calls:
        n = len(args.split(","))
        params = GOLD.FUNCTIONS[function][1]
        defaults = len(re.findall(r"DEFAULT", GOLD.sql_file(GOLD.FUNCTIONS[function][0]).split("RETURNS")[0]))
        assert len(params) - defaults <= n <= len(params), (function, n, params)
    assert re.search(r"SELECT metric, value, unit, detail FROM \$\{schema\}\.\$\{call\}", text), "the app reads the four columns of the report"


def test_the_functions_the_serving_task_creates_are_the_ones_in_the_sql_folder():
    assert {f for f, _ in GOLD.FUNCTIONS.items()} == {Path(GOLD.FUNCTIONS[f][0]).stem for f in GOLD.FUNCTIONS}
    assert sorted(GOLD.FUNCTIONS[f][0] for f in GOLD.FUNCTIONS) == sorted(n for n in GOLD.ENGINES if n != "aoi_raster_stats.sql")


def test_the_preset_names_are_the_ones_the_table_holds():
    """`PRESET_NAMES` of the gold functions and the table written by the raster task are the same two areas."""
    sys.path.insert(0, str(LAKEFLOW / "transformations"))
    import raster

    assert set(GOLD.PRESET_NAMES) == {"hero", "escarpment"}
    assert "hero" in raster.PRESET_COMMENT and "escarpment" in raster.PRESET_COMMENT


def test_the_window_cap_is_the_one_of_the_raster_function():
    sys.path.insert(0, str(LAKEFLOW / "transformations"))
    import raster

    assert GOLD.WINDOW_PIXELS == raster.WINDOW_PIXELS

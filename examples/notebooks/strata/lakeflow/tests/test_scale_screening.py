"""The scale screening: `serving/scale_screening.sql` run on a local Spark over a small world, each number against a shapely oracle.

The product spatial functions are the `h_*` stand-ins of `gold_geo.py` (lengths and areas on EPSG:5070), plus three this file adds
(`st_geomfromtext`, `st_contains`, `st_astext`). The world: two counties (one in AOI-S), wells of each status on both sides, a pipeline
across two cells, a road, a power line, a storage tank, two buildings, and two overlapping BLM leases (their dissolved acres count once).
"""

import math
import sys
from pathlib import Path

import gold_geo as G
import shapely
from pyspark.sql.types import BinaryType, BooleanType, StringType

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")

LAKEFLOW = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAKEFLOW / "serving"))
import scale_screening as SC  # noqa: E402

STEP = SC.STEP_DEG
# two counties, off the grid lines so that no cell only touches one
LOVING = shapely.box(-103.61, 31.61, -103.53, 31.69)  # AOI-S
REEVES = shapely.box(-103.53, 31.61, -103.45, 31.69)
FAR = (-100.0, 30.0)  # a point outside every county


def cell_of(x, y):
    return math.floor(x / STEP), math.floor(y / STEP)


def cell_box(i, j):
    return shapely.box(round(i * STEP, 6), round(j * STEP, 6), round((i + 1) * STEP, 6), round((j + 1) * STEP, 6))


def oracle_cells():
    """`{(i, j): county}`: every grid cell that meets a county, in the county that holds its centre."""
    out = {}
    counties = {"Loving": LOVING, "Reeves": REEVES}
    i0, j0 = cell_of(min(g.bounds[0] for g in counties.values()), min(g.bounds[1] for g in counties.values()))
    i1, j1 = cell_of(max(g.bounds[2] for g in counties.values()), max(g.bounds[3] for g in counties.values()))
    for i in range(i0, i1 + 1):
        for j in range(j0, j1 + 1):
            box = cell_box(i, j)
            meets = [n for n, g in sorted(counties.items()) if g.intersects(box)]
            if not meets:
                continue
            centre = shapely.Point((i + 0.5) * STEP, (j + 0.5) * STEP)
            holds = [n for n in meets if counties[n].contains(centre)]
            out[(i, j)] = max(holds) if holds else max(meets)
    return out


WELLS = [
    ("w1", "TX", "Active", -103.585, 31.625),
    ("w2", "TX", "Active", -103.586, 31.626),
    ("w3", "TX", "Permitted", -103.585, 31.665),
    ("w4", "TX", "Plugged", -103.50, 31.64),
    ("w5", "TX", "Active", *FAR),
]
PIPE = shapely.LineString([(-103.60, 31.63), (-103.55, 31.63)])  # crosses the line at i = -2589 (lon -103.56)
ROAD = shapely.LineString([(-103.50, 31.62), (-103.50, 31.68)])
POWER = shapely.LineString([(-103.58, 31.66), (-103.57, 31.66)])
LEASE_A = shapely.box(-103.60, 31.62, -103.585, 31.635)
LEASE_B = shapely.box(-103.595, 31.625, -103.575, 31.638)  # overlaps A


def _wkb(g):
    return shapely.to_wkb(g)


def _bounds(g):
    return g.bounds


@pytest.fixture(scope="module")
def screened(spark):
    G.register(spark)
    u = spark.udf.register
    u("h_st_geomfromtext", lambda wkt, srid: None if wkt is None else shapely.to_wkb(shapely.from_wkt(wkt)), BinaryType())
    u("h_st_contains", lambda a, b: None if a is None or b is None else bool(shapely.from_wkb(bytes(a)).contains(shapely.from_wkb(bytes(b)))), BooleanType())
    u("h_st_astext", lambda b: None if b is None else shapely.from_wkb(bytes(b)).wkt, StringType())

    def view(name, rows, schema):
        spark.createDataFrame(rows, schema).createOrReplaceTempView(name)

    view("scale_aoi", [(n, "TX", "county", n == "Loving", *g.bounds, _wkb(g)) for n, g in (("Loving", LOVING), ("Reeves", REEVES))],
         "name string, state string, kind string, in_aoi_s boolean, xmin double, ymin double, xmax double, ymax double, geom binary")  # fmt: skip
    view("silver_scale_wells", [(w[0], w[1], w[2], w[3], w[4]) for w in WELLS], "well_id string, state string, status string, x double, y double")
    view("silver_scale_buildings", [("b1", -103.585, 31.625), ("b2", -103.50, 31.65)], "id string, x double, y double")
    view("silver_scale_places", [("p1", -103.585, 31.625)], "id string, x double, y double")
    infra = [
        ("t1", "storage_tank", -103.586, 31.626, None, -103.586, 31.626, -103.586, 31.626),
        ("l1", "power_line", -103.575, 31.66, _wkb(POWER), *POWER.bounds),
    ]
    view("silver_scale_infrastructure", [(r[0], r[1], r[2], r[3], r[4] or _wkb(shapely.Point(r[2], r[3])), *r[5:]) for r in infra],
         "id string, class string, x double, y double, geom binary, xmin double, ymin double, xmax double, ymax double")  # fmt: skip
    view("silver_scale_pipelines", [("pl1", _wkb(PIPE), *PIPE.bounds)], "feature_id string, geom binary, xmin double, ymin double, xmax double, ymax double")
    view("silver_scale_roads", [("r1", "road", _wkb(ROAD), *ROAD.bounds), ("r2", "rail", _wkb(ROAD), *ROAD.bounds)],
         "id string, subtype string, geom binary, xmin double, ymin double, xmax double, ymax double")  # fmt: skip
    # BLM-c states 640 acres but its polygon is a whole county: a placeholder shape, left out
    leases = [("BLM-a", "BLM", None, LEASE_A), ("BLM-b", "BLM", 100.0, LEASE_B), ("BLM-c", "BLM", 640.0, REEVES.union(LOVING))]
    view("silver_scale_leases", [(f, s, a, _wkb(g), *g.bounds) for f, s, a, g in leases],
         "feature_id string, source string, lease_acres double, geom binary, xmin double, ymin double, xmax double, ymax double")  # fmt: skip
    view("silver_scale_surveys", [("s1", _wkb(LOVING), *LOVING.bounds)], "feature_id string, geom binary, xmin double, ymin double, xmax double, ymax double")
    return {(r.i, r.j): r for r in spark.sql(SC.render(host=True)).collect()}


def test_every_cell_that_meets_a_county_is_screened_once_in_the_county_of_its_centre(screened):
    want = oracle_cells()
    assert set(screened) == set(want)
    assert {k: r.county for k, r in screened.items()} == want
    assert all(r.in_aoi_s == (r.county == "Loving") for r in screened.values())
    assert all(r.cell_id == f"c{i}_{j}" for (i, j), r in screened.items())


def test_points_are_counted_in_their_cell_by_status_and_a_point_outside_the_footprint_is_not(screened):
    got = {k: (r.wells, r.wells_active, r.wells_permitted, r.wells_plugged) for k, r in screened.items() if r.wells}
    want = {}
    for _, _, status, x, y in WELLS:
        k = cell_of(x, y)
        if k not in oracle_cells():
            continue
        n, a, p, g = want.get(k, (0, 0, 0, 0))
        want[k] = (n + 1, a + (status == "Active"), p + (status == "Permitted"), g + (status == "Plugged"))
    assert got == want
    assert sum(r.wells for r in screened.values()) == 4
    assert screened[cell_of(-103.585, 31.625)].buildings == 1 and screened[cell_of(-103.585, 31.625)].storage_tanks == 1
    assert screened[cell_of(-103.585, 31.625)].places == 1


def test_a_line_is_cut_at_the_cell_edges_and_its_pieces_add_up_to_its_length(screened):
    total = G.to_5070(PIPE).length / 1000.0
    pieces = {k: r.pipeline_km for k, r in screened.items() if r.pipeline_km}
    assert len(pieces) == 2
    for k, km in pieces.items():
        assert km == pytest.approx(G.to_5070(PIPE.intersection(cell_box(*k))).length / 1000.0, rel=1e-9)
    assert sum(pieces.values()) == pytest.approx(total, rel=1e-6)  # each piece is projected on its own
    assert all(screened[k].pipelines == 1 for k in pieces)
    # only the road subtype counts as road; the power line is its own class
    assert sum(r.roads_km for r in screened.values()) == pytest.approx(G.to_5070(ROAD).length / 1000.0, rel=1e-9)
    assert sum(r.powerline_km for r in screened.values()) == pytest.approx(G.to_5070(POWER).length / 1000.0, rel=1e-9)


def test_overlapping_leases_are_dissolved_before_their_acres_are_counted(screened):
    for k, r in screened.items():
        union = shapely.union_all([LEASE_A, LEASE_B]).intersection(cell_box(*k))
        assert r.blm_lease_acres == pytest.approx(G.to_5070(union).area / 4046.8564224, rel=1e-9, abs=1e-9)
    k = cell_of(-103.59, 31.63)
    assert screened[k].blm_leases == 2 and screened[k].blm_lease_acres < (G.to_5070(LEASE_A).area + G.to_5070(LEASE_B).area) / 4046.8564224


def test_classes_hit_and_the_ranks(screened):
    k = cell_of(-103.585, 31.625)
    r = screened[k]
    # active wells, pipeline, tank, buildings, leases (no permitted well, power line or road here)
    assert r.classes_hit == 5
    assert r.rank_footprint == 1 and r.rank_aoi_s == 1
    assert sorted(x.rank_footprint for x in screened.values()) == list(range(1, len(screened) + 1))
    assert all((x.rank_aoi_s is None) == (not x.in_aoi_s) for x in screened.values())


def test_the_statement_for_a_warehouse_has_every_name_filled_and_is_one_statement():
    text = SC.ctas("cat.sch")
    assert text.startswith("CREATE OR REPLACE TABLE cat.sch.scale_screening ") and "{{" not in text and ";" not in text
    assert "cat.sch.silver_scale_wells" in text and " h_st_" not in text
    host = SC.render(host=True)
    assert "h_st_intersects(" in host and "cat.sch" not in host


def test_the_area_rows_and_the_function_read_the_cells_table():
    assert "UNION ALL" in SC.aoi_sql("c.s") and "WHERE in_aoi_s" in SC.aoi_sql("c.s")
    f = SC.function_sql("c.s")
    assert f.startswith("CREATE OR REPLACE FUNCTION c.s.scale_screened(") and "QUALIFY" not in f and "WHERE rank <= scale_screened.n" in f
    assert "FROM c.s.scale_screening" in f


def test_hero_does_nothing_and_core_needs_a_warehouse(capsys):
    assert SC.main(["--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out
    with pytest.raises(SystemExit, match="warehouse"):
        SC.main(["--scale", "core"])


def test_the_task_reads_its_metadata_through_its_own_spark_with_the_engines_shape(spark):
    rows, ms = SC.SparkSql(spark).run("SELECT 1 AS n, 'a' AS s")
    assert rows == [{"n": 1, "s": "a"}] and ms >= 0


def _lb(states):
    from types import SimpleNamespace as N

    seq = iter(states)
    cur = {}

    def synced_table(name):
        if name == "a":
            cur.update(next(seq))
        return N(status=N(detailed_state=cur[name]))

    return N(synced_table=synced_table)


def test_the_task_waits_for_a_sync_update_the_new_tables_started_until_they_are_online():
    lb = _lb([{"a": "PROVISIONING", "b": "PROVISIONING"}, {"a": "ONLINE_NO_PENDING_UPDATE", "b": "ONLINE_CONTINUOUS"}])
    t = iter(range(0, 100, 10))
    got = SC.wait_online(lb, ["a", "b"], log=lambda m: None, clock=lambda: next(t), sleep=lambda s: None)
    assert all("ONLINE" in v for v in got.values())
    lb = _lb([{"a": "OFFLINE_FAILED", "b": "ONLINE"}])
    with pytest.raises(RuntimeError, match="Fix"):
        SC.wait_online(lb, ["a", "b"], log=lambda m: None, clock=lambda: 0, sleep=lambda s: None)


def test_an_offline_table_whose_pipeline_ran_without_it_gets_one_more_update():
    from types import SimpleNamespace as N

    started, states = [], iter(["SYNCED_TABLE_OFFLINE", "SYNCED_TABLE_OFFLINE", "SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE"])
    lb = N(
        synced_table=lambda name: N(status=N(detailed_state=next(states) if name == "b" else "SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE", pipeline_id="pipe-1")),
        w=N(pipelines=N(start_update=lambda pid: started.append(pid))),
    )
    t = iter(range(0, 1000, 10))
    got = SC.wait_online(lb, ["a", "b"], log=lambda m: None, clock=lambda: next(t), sleep=lambda s: None)
    assert started == ["pipe-1"] and all("ONLINE" in v for v in got.values())  # one update for the pipeline, not one per poll


def test_the_app_drawer_renders_the_screening_with_the_tables_the_task_reads():
    """The app shows the screening SQL rendered with `SQL_TOKENS` (scripts/extract_sources.mjs): each table token names the table of `TABLES`."""
    import re

    text = (Path(__file__).resolve().parents[4] / "apps" / "strata" / "scripts" / "extract_sources.mjs").read_text()
    for token, table in SC.TABLES.items():
        assert re.search(rf'^\s*{token}: "strata\.{table}",', text, re.M), (token, table)

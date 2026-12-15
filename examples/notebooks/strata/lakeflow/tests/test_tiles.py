"""The vector tiles: the zoom plan, the tile properties, a complex polygon cut into cells, and the PMTiles round trip."""

import gzip
import hashlib
import os
import sys
from pathlib import Path

import mapbox_vector_tile
import shapely
from complex import BANDS
from complex_geo import COMPLEX_SHAPELY as GEO
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, DoubleType, StringType, StructField, StructType

import pytest

_LAKEFLOW = Path(__file__).resolve().parent.parent
if str(_LAKEFLOW) not in sys.path:
    sys.path.insert(0, str(_LAKEFLOW))
from tiles import _vector as V  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore")

SCHEMA = StructType(
    [
        StructField("asset_id", StringType()),
        StructField("feature_id", StringType()),
        StructField("name", StringType()),
        StructField("owner_class", StringType()),
        StructField("owner_name", StringType()),
        StructField("acres", DoubleType()),
        StructField("geom", BinaryType()),
    ]
)


def decode(blob):
    raw = bytes(blob)
    return mapbox_vector_tile.decode(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def federal(spark, rows):
    return spark.createDataFrame([("strata.federal_land", fid, name, "BLM", "BLM", 100.0, shapely.to_wkb(g)) for fid, name, g in rows], SCHEMA)


# --- the plan ----------------------------------------------------------------------------------------------------------


def test_the_layers_are_the_ones_the_map_reads():
    assert [layer.name for layer in V.LAYERS] == ["watersheds", "public_land", "pipelines", "roads", "wells_density", "wells"]
    assert V.TILESET == "vector_basin"


def test_every_layer_covers_its_zooms_once():
    for layer in V.LAYERS:
        jobs = V.plan(layer)
        zooms = sorted(z for j in jobs for z in range(j.zmin, j.zmax + 1))
        assert zooms == list(range(layer.first_zoom, V.LAST_ZOOM.get(layer.name, 15) + 1)), (layer.name, zooms)


def test_roads_start_at_z9_the_dots_at_z10_and_the_others_at_z5():
    assert min(j.zmin for j in V.plan(V.BY_NAME["roads"])) == 9 == V.FIRST_ZOOM["roads"]
    assert min(j.zmin for j in V.plan(V.BY_NAME["wells"])) == 10 == V.WELL_DOT_ZOOM
    assert [min(j.zmin for j in V.plan(V.BY_NAME[n])) for n in ("watersheds", "public_land", "pipelines", "wells_density")] == [5] * 4
    assert not V.zoom_of_layer(V.BY_NAME["roads"], 8) and V.zoom_of_layer(V.BY_NAME["roads"], 9)


def test_each_zoom_reads_its_band_and_the_roads_have_no_band_0():
    fed = V.plan(V.BY_NAME["public_land"])
    assert [(j.band, j.zmin, j.zmax) for j in fed] == [(0, 5, 7), (1, 8, 10), (2, 11, 13), (3, 14, 15)]
    assert [(j.band, j.zmin, j.zmax) for j in V.plan(V.BY_NAME["roads"])] == [(1, 9, 10), (2, 11, 13), (3, 14, 15)]
    assert [(j.band, j.zmin, j.zmax) for j in V.plan(V.BY_NAME["wells"])] == [(None, 10, 11), (None, 12, 15)]
    assert [(j.band, j.zmin, j.zmax, j.res) for j in V.plan(V.BY_NAME["wells_density"])] == [(None, 5, 6, 5), (None, 7, 7, 6), (None, 8, 8, 7), (None, 9, 10, 8)]


def test_each_watershed_level_draws_in_its_own_zooms():
    jobs = V.plan(V.BY_NAME["watersheds"])
    assert [(j.huc_level, j.band, j.zmin, j.zmax) for j in jobs] == [(4, 0, 5, 7), (8, 1, 8, 10), (12, 2, 11, 13), (12, 3, 14, 15)]


def test_lod_layers_are_the_layers_with_bands():
    assert [layer.name for layer in V.lod_layers()] == ["watersheds", "public_land", "pipelines", "roads"]
    assert len(BANDS) == 4


def test_vector_layers_metadata_names_each_layer_and_its_zooms():
    meta = {m["id"]: m for m in V.vector_layers_metadata()}
    assert set(meta) == {"watersheds", "public_land", "pipelines", "roads", "wells_density", "wells"}
    assert (meta["roads"]["minzoom"], meta["roads"]["maxzoom"]) == (9, 15)
    assert (meta["wells_density"]["minzoom"], meta["wells_density"]["maxzoom"]) == (5, 10) and meta["wells_density"]["fields"] == {"n": "Number", "d": "Number"}
    assert (meta["wells"]["minzoom"], meta["wells"]["maxzoom"]) == (10, 15)
    assert meta["public_land"]["fields"]["hero"] == "Number"


# --- the tiles ---------------------------------------------------------------------------------------------------------


def test_the_hero_polygon_carries_hero_1_and_the_rest_hero_0(spark):
    hero = shapely.box(-103.7, 31.8, -103.3, 32.2)
    other = shapely.box(-103.1, 31.8, -102.9, 32.0)
    df = federal(spark, [("blm_surface_nm", "BLM surface", hero), ("fl-1", "Park", other)])
    job = [j for j in V.plan(V.BY_NAME["public_land"]) if j.band == 0][0]
    tiles = V.tile_rows(df, V.BY_NAME["public_land"], job, geo=GEO).collect()
    assert {t.z for t in tiles} == {5, 6, 7}
    seen = {}
    for t in tiles:
        layers = decode(t.mvt_bytes)
        assert set(layers) == {"public_land"}
        for f in layers["public_land"]["features"]:
            seen.setdefault(f["properties"]["name"], set()).add(f["properties"]["hero"])
            assert (f["properties"]["owner_class"], f["properties"]["owner_name"], f["properties"]["acres"]) == ("BLM", "BLM", 100.0)
    assert seen == {"BLM surface": {1}, "Park": {0}}


def test_a_state_or_university_feature_carries_its_owner_class_and_is_not_the_hero(spark):
    rows = [
        ("strata.tx_psf", "psf-1", "School land 04-1", "TX PSF (GLO)", "Permanent School Fund", 640.0, shapely.box(-103.9, 31.5, -103.88, 31.52)),
        ("strata.ul_sections", "ul-1", "Block 13, Section 5, Andrews County", "University Lands", "University of Texas System (Permanent University Fund)", 459.5, shapely.box(-102.9, 32.3, -102.88, 32.32)),
        ("strata.nm_trust", "nm-1", "State trust land, T19S R30E", "NM State Trust", "Common Schools", 160.0, shapely.box(-103.5, 32.2, -103.48, 32.22)),
    ]
    df = spark.createDataFrame([(a, f, n, c, o, ac, shapely.to_wkb(g)) for a, f, n, c, o, ac, g in rows], SCHEMA)
    job = [j for j in V.plan(V.BY_NAME["public_land"]) if j.band == 3][0]
    got = {}
    for t in V.tile_rows(df, V.BY_NAME["public_land"], job, geo=GEO).collect():
        for f in decode(t.mvt_bytes)["public_land"]["features"]:
            p = f["properties"]
            got[p["name"]] = (p["owner_class"], p["owner_name"], p["acres"], p["hero"])
    assert got == {r[2]: (r[3], r[4], r[5], 0) for r in rows}


def _per_tile(tiles):
    """`{(z, x, y): (features, area in tile pixels)}` of the public_land layer."""
    out = {}
    for t in tiles:
        feats = decode(t.mvt_bytes)["public_land"]["features"]
        n, a = out.get((t.z, t.x, t.y), (0, 0.0))
        out[(t.z, t.x, t.y)] = (n + len(feats), a + sum(shapely.geometry.shape(f["geometry"]).area for f in feats))
    return out


def test_a_complex_polygon_cut_into_cells_gives_the_same_tiles(spark):
    """The cell edge (lon -104.0625 at z7) runs through the polygon. Each tile still holds one feature, as much of it as
    without the cut: a tile at the cell edge has no outline there."""
    big = shapely.box(-104.6, 31.5, -102.8, 32.5)
    df = federal(spark, [("blm_surface_nm", "BLM surface", big)])
    job = V.Job("public_land", 3, 9, 11, None, True)
    whole = _per_tile(V.tile_rows(df, V.BY_NAME["public_land"], job, geo=GEO, complexes=False).collect())
    cut = _per_tile(V.tile_rows(df, V.BY_NAME["public_land"], job, geo=GEO, complexes=True, cell_zoom=7, threshold=2).collect())
    assert set(whole) == set(cut) and len(whole) > 50
    assert all(n == 1 for n, _ in whole.values())
    assert all(n == 1 for n, _ in cut.values()), {k: v for k, v in cut.items() if v[0] != 1}
    for k, (_, a) in whole.items():
        assert abs(cut[k][1] - a) <= 0.001 * a + 1, k


def test_a_cut_polygon_has_no_edge_on_the_cell_line(spark):
    """In the tile just west of the cell line (x 215 at z10), the polygon runs on into the buffer: it reaches past x = 4096."""
    big = shapely.box(-104.6, 31.5, -102.8, 32.5)
    df = federal(spark, [("blm_surface_nm", "BLM surface", big)])
    job = V.Job("public_land", 3, 10, 10, None, True)
    tiles = V.tile_rows(df, V.BY_NAME["public_land"], job, geo=GEO, complexes=True, cell_zoom=7, threshold=2).collect()
    west = [t for t in tiles if t.x == 215]
    assert west
    reach = []
    for t in west:
        for f in decode(t.mvt_bytes)["public_land"]["features"]:
            reach.append(max(c[0] for c in shapely.geometry.shape(f["geometry"]).exterior.coords))
    assert reach and all(r > 4096 for r in reach), reach


def _wells(spark, n):
    """`n` wells on a 0.001-degree grid near the hero (about 100 m apart), as the silver table holds them."""
    rows = [(f"w{i}", f"w{i}", shapely.to_wkb(shapely.Point(-103.5 + (i % 100) * 0.001, 32.0 + (i // 100) * 0.001))) for i in range(n)]
    return spark.createDataFrame(rows, "feature_id string, status string, geom binary").withColumn("asset_id", F.lit("strata.wells"))


def test_no_job_samples_its_features():
    """A job has no way to keep some of a layer's features: what it draws at a zoom is all of them, or the hexagons that count all of them."""
    assert "keep_every" not in V.Job._fields
    assert not hasattr(V, "WELL_THINNING")


def test_below_z10_every_well_is_counted_in_a_hexagon_at_every_zoom(spark):
    wells = _wells(spark, 4000)
    layer = V.BY_NAME["wells_density"]
    for job in V.plan(layer):
        for z in range(job.zmin, job.zmax + 1):
            frame = V.density_frame(wells, job, geo=GEO)
            feats = [f for t in V.tile_rows(frame, layer, job._replace(zmin=z, zmax=z), geo=GEO).collect() for f in decode(t.mvt_bytes)["wells_density"]["features"]]
            # every well is in exactly one hexagon: the counts add up to all of them
            assert sum(r.n for r in frame.collect()) == 4000, (job.res, z)
            assert feats and all(f["geometry"]["type"] == "Polygon" for f in feats)
            assert all(f["properties"]["n"] >= 1 and f["properties"]["d"] > 0 for f in feats)


def test_a_hexagon_carries_its_count_and_its_density_in_wells_per_square_km(spark):
    wells = _wells(spark, 4000)
    for job in V.plan(V.BY_NAME["wells_density"]):
        rows = V.density_frame(wells, job, geo=GEO).collect()
        area = {res: a for _, _, res, a in V.WELL_DENSITY}[job.res]
        for r in rows:
            assert r.d == pytest.approx(r.n / area, abs=0.006), (job.res, r.feature_id)


def test_the_cell_areas_are_the_h3_areas_at_the_basin_latitude():
    import h3

    for _, _, res, area in V.WELL_DENSITY:
        assert area == pytest.approx(h3.cell_area(h3.latlng_to_cell(32.0, -103.6, res), unit="km^2"), rel=0.02), res


def test_a_hexagon_stays_about_ten_to_twenty_pixels_wide_at_every_zoom():
    """A hexagon much smaller is dust and much larger hides where the wells are. A pixel is 66 km / 2^z at 32 N (512-pixel tiles)."""
    import h3

    for lo, hi, res, _ in V.WELL_DENSITY:
        for z in range(lo, hi + 1):
            width_px = 2 * h3.average_hexagon_edge_length(res, unit="km") / (66.0 / 2**z)
            assert 7 <= width_px <= 40, (res, z, round(width_px, 1))


def test_from_z10_every_well_is_a_dot_and_the_dots_do_not_start_before_the_hexagons_end(spark):
    wells = _wells(spark, 4000)
    layer = V.BY_NAME["wells"]
    for job in V.plan(layer):
        tiles = V.tile_rows(wells, layer, job._replace(zmax=job.zmin), geo=GEO).collect()
        assert len({f["properties"]["status"] for t in tiles for f in decode(t.mvt_bytes)["wells"]["features"]}) == 4000, job.zmin
    assert V.plan(V.BY_NAME["wells_density"])[-1].zmax == V.WELL_DOT_ZOOM == V.plan(layer)[0].zmin  # both are in the z10 tiles: the map fades one into the other


def _drawn_set(layer, z):
    """What a layer draws at zoom `z`, as a key: the layers of its group, and for each the HUC level it draws. Two zooms with the same key
    draw the same features (a band only simplifies the geometry; the hexagon resolution is checked above to count all the wells)."""
    group = {"wells_density": "wells"}.get(layer.name, layer.name)
    return group, frozenset((j.layer, j.huc_level) for j in V.plan(layer) if j.zmin <= z <= j.zmax)


def test_a_layer_changes_what_it_draws_only_at_a_declared_zoom():
    """The class of surprise behind a well count that doubled at z8: between two zooms a layer's features change, and nothing says so.
    Every change of what a layer draws is a zoom in `SWITCHES` (and the legend names it: test_the_legend_names_each_switch)."""
    groups = {}
    for layer in V.LAYERS:
        groups.setdefault(_drawn_set(layer, 5)[0], []).append(layer)
    for group, layers in groups.items():
        seen = []
        for z in range(5, 16):
            key = frozenset().union(*(_drawn_set(l, z)[1] for l in layers))
            seen.append(key)
        changes = [z for z in range(6, 16) if seen[z - 5] != seen[z - 6]]
        if group == "wells":
            # the hexagons' last zoom is the dots' first: both are in the z10 tiles (the dots come in), and the dots alone from z11 (the hexagons are gone)
            assert changes == [V.WELL_DOT_ZOOM, V.WELL_DOT_ZOOM + 1], (group, changes)
        else:
            # a layer that starts late appears once (FIRST_ZOOM, from nothing: the legend says "from z9"); the others change at their declared zooms
            assert changes == sorted({*V.SWITCHES.get(group, ()), *([V.FIRST_ZOOM[group]] if group in V.FIRST_ZOOM else [])}), (group, changes)


def test_the_declared_switches_are_the_zooms_the_plan_changes_at():
    assert V.SWITCHES == {"watersheds": (8, 11), "wells": (10,)}


def test_a_well_carries_its_status_operator_spud_year_state_and_id_from_z12(spark):
    """The tooltips read these. A Texas well has no spud date, so it has no `spud_year`; a NULL operator is left out of the tile.
    The id is a different string for each well and does not compress, so it is only in the tiles from z12."""
    import datetime

    pt = lambda x: shapely.to_wkb(shapely.Point(-103.5 + x, 32.0))  # noqa: E731
    rows = [
        ("TX-1", "TX-1", "producing", "ACME OIL", None, "TX", pt(0.0)),
        ("NM-2", "NM-2", "plugged", None, datetime.date(1987, 5, 17), "NM", pt(0.001)),
    ]
    wells = spark.createDataFrame(rows, "feature_id string, well_id string, status string, operator string, spud_date date, state string, geom binary").withColumn("asset_id", F.lit("strata.wells"))
    layer = V.BY_NAME["wells"]

    def props(job):
        tiles = V.tile_rows(wells, layer, job._replace(zmax=job.zmin), geo=GEO).collect()
        return {f["properties"]["state"]: f["properties"] for t in tiles for f in decode(t.mvt_bytes)["wells"]["features"]}

    jobs = {j.zmin: j for j in V.plan(layer)}
    high = props(jobs[12])
    assert high == {
        "TX": {"status": "producing", "operator": "ACME OIL", "state": "TX", "well_id": "TX-1"},
        "NM": {"status": "plugged", "spud_year": 1987, "state": "NM", "well_id": "NM-2"},
    }
    low = props(jobs[10])
    assert low == {s: {k: v for k, v in p.items() if k != "well_id"} for s, p in high.items()}
    assert jobs[10].omit == ("well_id",) and jobs[12].omit == ()
    fields = [m for m in V.vector_layers_metadata() if m["id"] == "wells"][0]["fields"]
    assert fields == {"status": "String", "operator": "String", "spud_year": "Number", "state": "String", "well_id": "String"}


def test_the_watershed_levels_of_each_band():
    ws = V.BY_NAME["watersheds"]
    assert [V.levels_of_band(ws, b) for b in (0, 1, 2, 3)] == [[4], [8], [12], [12]]
    assert V.levels_of_band(V.BY_NAME["roads"], 1) is None


def test_the_tiles_step_refuses_layers():
    from tiles import tiles_task

    with pytest.raises(SystemExit, match="cannot be used with the `tiles` step"):
        tiles_task.main(["--layers", "roads", "--steps", "tiles"])
    with pytest.raises(SystemExit, match="cannot be used with the `tiles` step"):
        tiles_task.main(["--layers", "roads"])  # no steps: all, and tiles is one


def test_the_tile_write_states_gzip_to_the_writer(spark, monkeypatch):
    """The table property gbx.tiles.tile_compression follows the `tile_compression` the task passes; the property builder of the
    tile writer turns what it was given into the property (the Delta run asserts the stored table)."""
    from databricks.labs.gbx.tiles import _contract as C
    from databricks.labs.gbx.tiles import functions as tf

    seen = {}
    monkeypatch.setattr(tf, "gbx_tiles_write", lambda df, table, **kw: seen.update(table=table, **kw) or table)
    frame = spark.createDataFrame([(5, 1, 1, b"x")], "z int, x int, y int, mvt_bytes binary")
    V.write_tileset(spark, frame, "tiles_mvt_probe", "vector_basin", tile_compression="gzip")
    assert (seen["mode"], seen["tileset_col"], seen["tile_compression"]) == ("overwrite", "tileset", "gzip")
    props = C.properties(
        tile_type="mvt", tile_compression=seen["tile_compression"], minzoom=5, maxzoom=15, bounds=(0, 0, 1, 1), center=None,
        metadata={}, time_col=None, tileset_col=seen["tileset_col"],
    )  # fmt: skip
    assert props["gbx.tiles.tile_compression"] == "gzip"
    assert V.TILE_COMPRESSION == "gzip"


# --- the PMTiles round trip --------------------------------------------------------------------------------------------


def _delta_jars():
    for repo in (os.environ.get("GBX_M2_REPO"), str(_LAKEFLOW.parents[3] / "scripts" / "docker" / "m2"), str(Path.home() / ".m2" / "repository")):
        if not repo:
            continue
        jars = [Path(repo) / "io/delta/delta-spark_2.13/4.0.1/delta-spark_2.13-4.0.1.jar", Path(repo) / "io/delta/delta-storage/4.0.1/delta-storage-4.0.1.jar"]
        if all(j.is_file() for j in jars):
            return jars
    return []


@pytest.fixture(scope="module")
def delta_spark(tmp_path_factory):
    """A local Delta session. Delta 4.0 runs on PySpark 4.0, so this runs in the pyrx venv, alone:
    `.venv-pyrx/bin/python -m pytest tests/test_tiles.py -k round_trip`. In the PySpark 4.2 venv, or after another session, it skips."""
    import pyspark
    from pyspark.sql import SparkSession

    if not pyspark.__version__.startswith("4.0"):
        pytest.skip(f"Delta 4.0 needs PySpark 4.0 (this is {pyspark.__version__}): run with .venv-pyrx")
    jars = _delta_jars()
    if not jars:
        pytest.skip("the Delta 4.0.1 jars are not in a local Maven repository (scripts/ci/fetch-delta-test-jars.sh)")
    if SparkSession.getActiveSession() is not None:
        pytest.skip("another Spark session is live: run the round trip alone with -k round_trip")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", f"--driver-class-path {os.pathsep.join(map(str, jars))} pyspark-shell")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("strata-tiles-delta")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("wh")))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _signature(spark, table, tileset=None):
    df = spark.table(table)
    if tileset is not None:
        df = df.where(F.col("tileset") == tileset)
    return sorted((r.z, r.x, r.y, hashlib.sha256(bytes(r.tile)).hexdigest()) for r in df.select("z", "x", "y", "tile").collect())


def test_pyramid_tiles_round_trip_through_pmtiles(tmp_path, delta_spark):
    """A tiny vector tileset (z5-7, three features that share tiles) goes to a tile table and to PMTiles, and back."""
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_from_pmtiles, gbx_tiles_to_pmtiles

    spark = delta_spark
    register(spark, only=["gbx_st_asmvt_pyramid"])
    spark.sql("CREATE SCHEMA IF NOT EXISTS strata_rt")
    shapes = {
        "blm_surface_nm": ("BLM surface", 1, shapely.box(-103.7, 31.8, -103.3, 32.2)),
        "fl-1": ("Park", 0, shapely.box(-103.5, 31.9, -103.0, 32.4)),
        "fl-2": ("Range", 0, shapely.box(-102.9, 31.5, -102.6, 31.7)),
    }
    rows = [(fid, name, hero, shapely.to_wkb(g)) for fid, (name, hero, g) in shapes.items()]
    small_layer = spark.createDataFrame(rows, "feature_id string, name string, hero int, geom_wkb binary")
    small_layer = small_layer.withColumn("attrs", F.struct("name", "hero"))
    from databricks.labs.gbx.vectorx import functions as vx

    pyramid = vx.st_asmvt_pyramid(small_layer, "geom_wkb", "attrs", 5, 7, "public_land", 4096).select("z", "x", "y", "mvt_bytes")
    table = f"strata_rt.{V.TILE_TABLE}"
    V.write_tileset(spark, V.gzip_tiles(pyramid), table, "vector_basin", metadata={"name": "vector_basin", "vector_layers": V.vector_layers_metadata()}, tile_compression="gzip")
    before = _signature(spark, table, "vector_basin")
    assert before and {z for z, *_ in before} == {5, 6, 7}

    archive = str(tmp_path / "vector_basin.pmtiles")
    assert gbx_tiles_to_pmtiles(spark, table, archive, tileset="vector_basin") == archive
    assert os.path.getsize(archive) > 0
    from databricks.labs.gbx.pmtiles import pmtiles_info

    info = pmtiles_info(archive)
    assert info["tile_type"] == "mvt" and info["tile_compression"] == "gzip"
    assert (info["min_zoom"], info["max_zoom"]) == (5, 7) and info["tile_count"] == len(before)
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    assert props["gbx.tiles.tile_compression"] == "gzip" and props["gbx.tiles.tile_type"] == "mvt"
    stored = [bytes(r.tile) for r in spark.table(table).select("tile").collect()]
    assert all(b[:2] == b"\x1f\x8b" for b in stored)  # every merged tile is gzip
    assert {f["properties"]["hero"] for b in stored for f in decode(b)["public_land"]["features"]} == {0, 1}
    assert {m["id"] for m in info["metadata"]["vector_layers"]} == {"watersheds", "public_land", "pipelines", "roads", "wells_density", "wells"}

    assert V.check_archive_matches_table(spark, table, archive, "vector_basin", n=64) == len(before)  # every tile of this small set is sampled

    back = "strata_rt.tiles_back"
    gbx_tiles_from_pmtiles(spark, archive, back, tileset="vector_basin", tileset_col="tileset")
    assert _signature(spark, back, "vector_basin") == before


def _archive(tmp_path, tiles):
    """A PMTiles archive (gzip MVT) of `{(z, x, y): bytes}`, as bytes."""
    from pmtiles.tile import Compression, TileType, zxy_to_tileid
    from pmtiles.writer import write

    path = tmp_path / "a.pmtiles"
    header = {"tile_type": TileType.MVT, "tile_compression": Compression.GZIP, "min_zoom": 5, "max_zoom": 7, "min_lon_e7": -1090000000, "min_lat_e7": 270000000,
              "max_lon_e7": -970000000, "max_lat_e7": 370000000, "center_zoom": 5, "center_lon_e7": -1030000000, "center_lat_e7": 320000000}  # fmt: skip
    with write(str(path)) as w:
        for (z, x, y), blob in sorted(tiles.items(), key=lambda kv: zxy_to_tileid(*kv[0])):
            w.write_tile(zxy_to_tileid(z, x, y), blob)
        w.finalize(header, {"name": "vector_basin"})
    return path.read_bytes()


def test_the_archive_check_finds_a_tile_whose_bytes_differ_or_that_is_missing(tmp_path):
    """The table and the archive are meant to hold identical bytes (the engines serve one, the file route the other)."""
    blob = lambda n: gzip.compress(mapbox_vector_tile.encode({"name": "public_land", "features": [{"geometry": f"POINT({n} {n})", "properties": {"hero": 1}}]}), 6, mtime=0)  # noqa: E731
    table = {(5, 6, 12): blob(1), (6, 13, 25): blob(2), (7, 27, 51): blob(3)}
    raw = _archive(tmp_path, table)
    assert V.archive_mismatches(table, raw) == []
    other = dict(table)
    other[(6, 13, 25)] = blob(9)  # the table was rewritten after the export
    bad = V.archive_mismatches(other, raw)
    assert len(bad) == 1 and bad[0].startswith("z6/13/25 differs") and "sha256" in bad[0]
    assert V.archive_mismatches({**table, (7, 27, 52): blob(4)}, raw) == ["z7/27/52 is in the table and not in the archive"]


def test_gzip_tiles_are_gzip_the_same_mvt_and_stable(spark):
    tile = bytes(mapbox_vector_tile.encode({"name": "l", "features": [{"geometry": "POINT(1 1)", "properties": {"hero": 1}}]}))
    df = spark.createDataFrame([(5, 1, 1, tile), (5, 2, 2, tile)], "z int, x int, y int, mvt_bytes binary")
    rows = V.gzip_tiles(df).collect()
    assert len(rows) == 2 and all(bytes(r.mvt_bytes)[:2] == b"\x1f\x8b" for r in rows)
    assert all(gzip.decompress(bytes(r.mvt_bytes)) == tile for r in rows)
    assert bytes(rows[0].mvt_bytes) == bytes(rows[1].mvt_bytes)  # no timestamp in the header


def test_the_mvt_tilesets_have_their_own_tile_table():
    assert V.TILE_TABLE == "tiles_mvt"


def _mvt(x):
    return bytes(mapbox_vector_tile.encode({"name": "public_land", "features": [{"geometry": f"POINT({x} {x})", "properties": {"hero": x % 2}}]}))


def _tiles(spark, keys):
    """A pyramid-like frame (gzipped) of one tile for each `(z, x, y, n)` in `keys`, the payload a point at `n`."""
    df = spark.createDataFrame([(z, x, y, _mvt(n)) for z, x, y, n in keys], "z int, x int, y int, mvt_bytes binary")
    return V.gzip_tiles(df)


def _stored(spark, table, tileset):
    return sorted((r.z, r.x, r.y, gzip.decompress(bytes(r.tile))) for r in spark.table(table).where(F.col("tileset") == tileset).collect())


def test_writing_a_tileset_again_replaces_it_whole_and_keeps_the_others(delta_spark):
    spark = delta_spark
    table = "strata_rt.tiles_two"
    first = [(5, 1, 1, 1), (6, 2, 2, 2), (7, 3, 3, 3)]
    second = [(6, 2, 2, 20), (7, 3, 3, 3), (8, 4, 4, 4)]  # one changed, one kept, one gone, one new
    V.write_tileset(spark, _tiles(spark, first), table, "vector_basin", tile_compression="gzip")
    V.write_tileset(spark, _tiles(spark, [(5, 9, 9, 9)]), table, "other", tile_compression="gzip")
    V.write_tileset(spark, _tiles(spark, second), table, "vector_basin", tile_compression="gzip")
    assert _stored(spark, table, "vector_basin") == sorted((z, x, y, _mvt(n)) for z, x, y, n in second)
    assert _stored(spark, table, "other") == [(5, 9, 9, _mvt(9))]
    rows = spark.table(table)
    assert rows.count() == 4 and rows.select("tileset", "tile_id").distinct().count() == 4  # no duplicates
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    assert props["gbx.tiles.tile_compression"] == "gzip" and props["gbx.tiles.tile_type"] == "mvt"
    assert (props["gbx.tiles.minzoom"], props["gbx.tiles.maxzoom"]) == ("5", "8")  # widened to the other tileset's z5
    assert not spark.catalog.tableExists(f"{table}_next_vector_basin")
    V.write_tileset(spark, _tiles(spark, second), table, "vector_basin", tile_compression="gzip")  # again: the same
    assert _stored(spark, table, "vector_basin") == sorted((z, x, y, _mvt(n)) for z, x, y, n in second) and spark.table(table).count() == 4


def test_a_replace_that_the_only_tileset_shrinks_takes_its_zoom_range(delta_spark):
    spark = delta_spark
    table = "strata_rt.tiles_shrink"
    V.write_tileset(spark, _tiles(spark, [(5, 1, 1, 1), (9, 2, 2, 2)]), table, "vector_basin", tile_compression="gzip")
    V.write_tileset(spark, _tiles(spark, [(6, 1, 1, 1), (7, 2, 2, 2)]), table, "vector_basin", tile_compression="gzip")
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    assert (props["gbx.tiles.minzoom"], props["gbx.tiles.maxzoom"]) == ("6", "7")


class _FailsOn:
    """A session that raises when a statement starts with `prefix`, and is the real session otherwise."""

    def __init__(self, spark, prefix):
        self._spark, self._prefix = spark, prefix

    def sql(self, query, *a, **kw):
        if query.lstrip().startswith(self._prefix):
            raise RuntimeError("simulated failure")
        return self._spark.sql(query, *a, **kw)

    def __getattr__(self, name):
        return getattr(self._spark, name)


class _ConflictOnce(_FailsOn):
    """A session whose first statement that starts with `prefix` meets another writer's commit, as Delta reports it."""

    def sql(self, query, *a, **kw):
        if self._prefix and query.lstrip().startswith(self._prefix):
            self._prefix = None
            raise RuntimeError("[DELTA_CONCURRENT_APPEND] ConcurrentAppendException: Files were added by a concurrent update")
        return self._spark.sql(query, *a, **kw)


def test_a_write_that_meets_another_tasks_commit_is_run_again(delta_spark):
    from tiles import _raster as T

    spark = delta_spark
    table = "strata_rt.tiles_conflict"
    V.write_tileset(spark, _tiles(spark, [(5, 1, 1, 1)]), table, "vector_basin", tile_compression="gzip")
    session = _ConflictOnce(spark, "MERGE")
    V.write_tileset(session, _tiles(spark, [(6, 2, 2, 2)]), table, "vector_basin", tile_compression="gzip")
    assert session._prefix is None and _stored(spark, table, "vector_basin") == [(6, 2, 2, _mvt(2))]
    raster = "strata_rt.tiles_conflict_png"
    png = spark.createDataFrame([(5, 1, 1, b"\x89PNG\r\n\x1a\n" + bytes(16))], "z int, x int, y int, bytes binary")
    T.write_raster_tileset(spark, png, raster, "slope", "png")
    session = _ConflictOnce(spark, "DELETE")
    T.write_raster_tileset(session, png, raster, "slope", "png")
    assert session._prefix is None and spark.table(raster).count() == 1


def test_tile_meta_sets_each_tilesets_metadata_from_its_archive_and_writes_no_tile(delta_spark, tmp_path):
    import json

    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles, gbx_tiles_write
    from tiles import _raster as T
    from tiles import meta_task as M

    spark = delta_spark
    spark.sql("CREATE SCHEMA IF NOT EXISTS strata_meta")
    c = {"catalog": "spark_catalog", "schema": "strata_meta"}
    table = "spark_catalog.strata_meta.tiles_meta_png"
    png = spark.createDataFrame([(5, 1, 1, b"\x89PNG\r\n\x1a\n" + bytes(16))], "z int, x int, y int, bytes binary")
    for name in ("slope", "relief_basin"):
        T.write_raster_tileset(spark, png, table, name, "png", metadata={"name": name, "attribution": "USGS"})
        gbx_tiles_to_pmtiles(spark, table, str(tmp_path / f"{name}.pmtiles"), tileset=name, metadata={"name": name, "attribution": "USGS", "gbx_call": f"call of {name}"})
    # the state of a table written before GeoBrix kept metadata per tileset: one set of keys, the last tileset's
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ('gbx.tiles.ts.slope.name', 'gbx.tiles.ts.slope.attribution', 'gbx.tiles.ts.relief_basin.name', 'gbx.tiles.ts.relief_basin.attribution')")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('gbx.tiles.name' = 'relief_basin', 'gbx.tiles.made_by' = 'another task')")
    # a scale table keyed by year, whose archives are one per slice, and a one-tileset table with no archive
    years = spark.createDataFrame([("naip_lease_a", y, 5, 1, 1, b"\x89PNG\r\n\x1a\n" + bytes(16)) for y in (2012, 2024)], "tileset string, year int, z int, x int, y int, bytes binary")
    gbx_tiles_write(years, "spark_catalog.strata_meta.scale_tiles_timelapse", tileset_col="tileset", time_col="year", payload_col="bytes")
    gbx_tiles_to_pmtiles(spark, "spark_catalog.strata_meta.scale_tiles_timelapse", str(tmp_path / "naip_lease_a_2024.pmtiles"), time=2024, tileset="naip_lease_a",
                         metadata={"name": "naip_lease_a_2024", "description": "every flight"})  # fmt: skip
    T.write_raster_tileset(spark, png, "spark_catalog.strata_meta.scale_tiles_png", "slope_aoi_s", "png", metadata={"name": "slope_aoi_s"})
    spark.sql("ALTER TABLE spark_catalog.strata_meta.scale_tiles_png UNSET TBLPROPERTIES IF EXISTS ('gbx.tiles.ts.slope_aoi_s.name')")
    spark.sql("ALTER TABLE spark_catalog.strata_meta.scale_tiles_png SET TBLPROPERTIES ('gbx.tiles.name' = 'slope_aoi_s', 'gbx.tiles.description' = 'the coral slope')")
    spark.createDataFrame([(1, b"x")], "tile_id int, tile binary").write.saveAsTable("spark_catalog.strata_meta.not_a_tile_table")
    tables = M.tile_tables(spark, c)
    assert sorted(tables) == ["scale_tiles_png", "scale_tiles_timelapse", "tiles_meta_png"]  # by their properties, not a name list
    tiles = spark.table(table).count()
    rows = M.plan(spark, c, tables, str(tmp_path))
    got = {r[1]: r[2] for r in rows}
    assert got["relief_basin"]["gbx_call"] == "call of relief_basin" and got["slope"]["gbx_call"] == "call of slope"
    assert json.loads(got["relief_basin"]["legend"])["unit"] == "m"  # relief_task's legend
    assert got["naip_lease_a"] == {"name": "naip_lease_a", "description": "every flight"}  # the newest slice's archive, named for the tileset
    assert got["slope_aoi_s"] == {"name": "slope_aoi_s", "description": "the coral slope"}  # its only writer's table-wide keys
    M.apply(spark, rows)
    M.check(spark, rows)
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    assert props["gbx.tiles.ts.slope.name"] == "slope" and "gbx.tiles.made_by" not in props and "gbx.tiles.name" not in props
    assert spark.table(table).count() == tiles
    again = {r[1]: r[2] for r in M.plan(spark, c, M.tile_tables(spark, c), str(tmp_path))}
    assert again["slope_aoi_s"] == {"name": "slope_aoi_s", "description": "the coral slope"}  # a second run keeps its own keys
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ('gbx.tiles.ts.slope.name', 'gbx.tiles.ts.slope.attribution', 'gbx.tiles.ts.slope.gbx_call')")
    (tmp_path / "slope.pmtiles").unlink()
    with pytest.raises(RuntimeError, match="no metadata for tiles_meta_png.slope"):
        M.plan(spark, c, M.tile_tables(spark, c), str(tmp_path))


def test_a_failed_replace_leaves_the_old_tileset_whole(delta_spark):
    spark = delta_spark
    table = "strata_rt.tiles_fail"
    first = [(5, 1, 1, 1), (6, 2, 2, 2)]
    V.write_tileset(spark, _tiles(spark, first), table, "vector_basin", tile_compression="gzip")
    want = sorted((z, x, y, _mvt(n)) for z, x, y, n in first)
    # the merge fails: the replacement was written, the table has not been touched, and the replacement is dropped
    with pytest.raises(RuntimeError, match="simulated"):
        V.write_tileset(_FailsOn(spark, "MERGE"), _tiles(spark, [(8, 4, 4, 4)]), table, "vector_basin", tile_compression="gzip")
    assert _stored(spark, table, "vector_basin") == want and not spark.catalog.tableExists(f"{table}_next_vector_basin")
    # a payload that is not MVT: the replacement is refused before the table is touched
    # (a payload is decoded when the rows of a tile are merged, so the tile has two rows)
    bad = V.gzip_tiles(spark.createDataFrame([(8, 4, 4, b"not a tile"), (8, 4, 4, _mvt(4))], "z int, x int, y int, mvt_bytes binary"))
    with pytest.raises(Exception):
        V.write_tileset(spark, bad, table, "vector_basin", tile_compression="gzip")
    assert _stored(spark, table, "vector_basin") == want and not spark.catalog.tableExists(f"{table}_next_vector_basin")
    # a replacement of another tile kind is refused
    plain = spark.createDataFrame([(8, 4, 4, _mvt(4))], "z int, x int, y int, mvt_bytes binary")
    with pytest.raises(Exception, match="tile_compression"):
        V.write_tileset(spark, plain, table, "vector_basin", tile_compression="none")
    assert _stored(spark, table, "vector_basin") == want


def test_a_tileset_name_that_is_not_plain_is_refused(spark):
    with pytest.raises(ValueError, match="plain name"):
        V.write_tileset(spark, spark.range(1), "x.y.z", "a'; DROP TABLE t; --")

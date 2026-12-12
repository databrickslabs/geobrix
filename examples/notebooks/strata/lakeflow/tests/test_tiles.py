"""The vector tiles: the zoom plan, the tile properties, the monster cut into cells, and the PMTiles round trip."""

import gzip
import hashlib
import os
import sys
from pathlib import Path

import mapbox_vector_tile
import shapely
from monster import BANDS
from monster_geo import MONSTER_SHAPELY as GEO
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, StringType, StructField, StructType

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
        StructField("unit_name", StringType()),
        StructField("mang_name", StringType()),
        StructField("geom", BinaryType()),
    ]
)


def decode(blob):
    raw = bytes(blob)
    return mapbox_vector_tile.decode(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def federal(spark, rows):
    return spark.createDataFrame([("strata.federal_land", fid, name, "BLM", shapely.to_wkb(g)) for fid, name, g in rows], SCHEMA)


# --- the plan ----------------------------------------------------------------------------------------------------------


def test_the_layers_are_the_ones_the_map_reads():
    assert [layer.name for layer in V.LAYERS] == ["watersheds", "federal_land", "pipelines", "roads", "wells"]
    assert V.TILESET == "vector_basin"


def test_every_layer_covers_its_zooms_once():
    for layer in V.LAYERS:
        jobs = V.plan(layer)
        zooms = sorted(z for j in jobs for z in range(j.zmin, j.zmax + 1))
        assert zooms == list(range(layer.first_zoom, 16)), (layer.name, zooms)


def test_roads_start_at_z9_and_the_others_at_z5():
    assert min(j.zmin for j in V.plan(V.BY_NAME["roads"])) == 9
    assert [min(j.zmin for j in V.plan(V.BY_NAME[n])) for n in ("watersheds", "federal_land", "pipelines", "wells")] == [5] * 4
    assert not V.zoom_of_layer(V.BY_NAME["roads"], 8) and V.zoom_of_layer(V.BY_NAME["roads"], 9)


def test_each_zoom_reads_its_band_and_the_roads_have_no_band_0():
    fed = V.plan(V.BY_NAME["federal_land"])
    assert [(j.band, j.zmin, j.zmax) for j in fed] == [(0, 5, 7), (1, 8, 10), (2, 11, 13), (3, 14, 15)]
    assert [(j.band, j.zmin, j.zmax) for j in V.plan(V.BY_NAME["roads"])] == [(1, 9, 10), (2, 11, 13), (3, 14, 15)]
    assert [(j.band, j.zmin, j.zmax, j.keep_every) for j in V.plan(V.BY_NAME["wells"])] == [(None, 5, 7, 16), (None, 8, 8, 8), (None, 9, 9, 2), (None, 10, 15, 1)]


def test_each_watershed_level_draws_in_its_own_zooms():
    jobs = V.plan(V.BY_NAME["watersheds"])
    assert [(j.huc_level, j.band, j.zmin, j.zmax) for j in jobs] == [(4, 0, 5, 7), (8, 1, 8, 10), (12, 2, 11, 13), (12, 3, 14, 15)]


def test_lod_layers_are_the_layers_with_bands():
    assert [layer.name for layer in V.lod_layers()] == ["watersheds", "federal_land", "pipelines", "roads"]
    assert len(BANDS) == 4


def test_vector_layers_metadata_names_each_layer_and_its_zooms():
    meta = {m["id"]: m for m in V.vector_layers_metadata()}
    assert set(meta) == {"watersheds", "federal_land", "pipelines", "roads", "wells"}
    assert (meta["roads"]["minzoom"], meta["roads"]["maxzoom"]) == (9, 15)
    assert meta["federal_land"]["fields"]["hero"] == "Number"


# --- the tiles ---------------------------------------------------------------------------------------------------------


def test_the_hero_polygon_carries_hero_1_and_the_rest_hero_0(spark):
    hero = shapely.box(-103.7, 31.8, -103.3, 32.2)
    other = shapely.box(-103.1, 31.8, -102.9, 32.0)
    df = federal(spark, [("blm_surface_nm", "BLM surface", hero), ("fl-1", "Park", other)])
    job = [j for j in V.plan(V.BY_NAME["federal_land"]) if j.band == 0][0]
    tiles = V.tile_rows(df, V.BY_NAME["federal_land"], job, geo=GEO).collect()
    assert {t.z for t in tiles} == {5, 6, 7}
    seen = {}
    for t in tiles:
        layers = decode(t.mvt_bytes)
        assert set(layers) == {"federal_land"}
        for f in layers["federal_land"]["features"]:
            seen.setdefault(f["properties"]["name"], set()).add(f["properties"]["hero"])
            assert f["properties"]["mang_name"] == "BLM"
    assert seen == {"BLM surface": {1}, "Park": {0}}


def _per_tile(tiles):
    """`{(z, x, y): (features, area in tile pixels)}` of the federal_land layer."""
    out = {}
    for t in tiles:
        feats = decode(t.mvt_bytes)["federal_land"]["features"]
        n, a = out.get((t.z, t.x, t.y), (0, 0.0))
        out[(t.z, t.x, t.y)] = (n + len(feats), a + sum(shapely.geometry.shape(f["geometry"]).area for f in feats))
    return out


def test_a_monster_cut_into_cells_gives_the_same_tiles(spark):
    """The cell edge (lon -104.0625 at z7) runs through the polygon. Each tile still holds one feature, as much of it as
    without the cut: a tile at the cell edge has no outline there."""
    big = shapely.box(-104.6, 31.5, -102.8, 32.5)
    df = federal(spark, [("blm_surface_nm", "BLM surface", big)])
    job = V.Job("federal_land", 3, 9, 11, None, True)
    whole = _per_tile(V.tile_rows(df, V.BY_NAME["federal_land"], job, geo=GEO, monsters=False).collect())
    cut = _per_tile(V.tile_rows(df, V.BY_NAME["federal_land"], job, geo=GEO, monsters=True, cell_zoom=7, threshold=2).collect())
    assert set(whole) == set(cut) and len(whole) > 50
    assert all(n == 1 for n, _ in whole.values())
    assert all(n == 1 for n, _ in cut.values()), {k: v for k, v in cut.items() if v[0] != 1}
    for k, (_, a) in whole.items():
        assert abs(cut[k][1] - a) <= 0.001 * a + 1, k


def test_a_cut_polygon_has_no_edge_on_the_cell_line(spark):
    """In the tile just west of the cell line (x 215 at z10), the polygon runs on into the buffer: it reaches past x = 4096."""
    big = shapely.box(-104.6, 31.5, -102.8, 32.5)
    df = federal(spark, [("blm_surface_nm", "BLM surface", big)])
    job = V.Job("federal_land", 3, 10, 10, None, True)
    tiles = V.tile_rows(df, V.BY_NAME["federal_land"], job, geo=GEO, monsters=True, cell_zoom=7, threshold=2).collect()
    west = [t for t in tiles if t.x == 215]
    assert west
    reach = []
    for t in west:
        for f in decode(t.mvt_bytes)["federal_land"]["features"]:
            reach.append(max(c[0] for c in shapely.geometry.shape(f["geometry"]).exterior.coords))
    assert reach and all(r > 4096 for r in reach), reach


def test_wells_are_thinned_at_the_low_zooms_and_each_well_stays_once_drawn(spark):
    rows = [(f"w{i}", "Active", shapely.to_wkb(shapely.Point(-103.5 + (i % 100) * 0.001, 32.0 + (i // 100) * 0.001))) for i in range(4000)]
    wells = spark.createDataFrame(rows, "feature_id string, status string, geom binary").withColumn("asset_id", F.lit("strata.wells"))
    layer = V.BY_NAME["wells"]
    counts = {}
    for job in V.plan(layer):
        z = job.zmin
        tiles = V.tile_rows(wells, layer, job._replace(zmax=z), geo=GEO).collect()
        counts[z] = sum(len(decode(t.mvt_bytes)["wells"]["features"]) for t in tiles)
    assert counts[5] < 4000 / 16 * 1.3 and counts[5] > 4000 / 16 * 0.7, counts
    assert counts[5] <= counts[8] <= counts[9] <= counts[10] == 4000, counts


def test_only_monsters_are_cut(spark):
    small = shapely.box(-103.5, 32.0, -103.4, 32.1)
    df = federal(spark, [("fl-1", "Park", small)])
    out = V.split_monsters(df.select("asset_id", "feature_id", "geom"), geo=GEO, threshold=50_000)
    assert out.count() == 1
    forced = V.split_monsters(df.select("asset_id", "feature_id", "geom"), geo=GEO, threshold=2, zoom=12)
    assert forced.count() > 1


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

    pyramid = vx.st_asmvt_pyramid(small_layer, "geom_wkb", "attrs", 5, 7, "federal_land", 4096).select("z", "x", "y", "mvt_bytes")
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
    stored = [bytes(r.tile) for r in spark.table(table).select("tile").collect()]
    assert all(b[:2] == b"\x1f\x8b" for b in stored)  # every merged tile is gzip
    assert {f["properties"]["hero"] for b in stored for f in decode(b)["federal_land"]["features"]} == {0, 1}
    assert {m["id"] for m in info["metadata"]["vector_layers"]} == {"watersheds", "federal_land", "pipelines", "roads", "wells"}

    back = "strata_rt.tiles_back"
    gbx_tiles_from_pmtiles(spark, archive, back, tileset="vector_basin", tileset_col="tileset")
    assert _signature(spark, back, "vector_basin") == before


def test_gzip_tiles_are_gzip_the_same_mvt_and_stable(spark):
    tile = bytes(mapbox_vector_tile.encode({"name": "l", "features": [{"geometry": "POINT(1 1)", "properties": {"hero": 1}}]}))
    df = spark.createDataFrame([(5, 1, 1, tile), (5, 2, 2, tile)], "z int, x int, y int, mvt_bytes binary")
    rows = V.gzip_tiles(df).collect()
    assert len(rows) == 2 and all(bytes(r.mvt_bytes)[:2] == b"\x1f\x8b" for r in rows)
    assert all(gzip.decompress(bytes(r.mvt_bytes)) == tile for r in rows)
    assert bytes(rows[0].mvt_bytes) == bytes(rows[1].mvt_bytes)  # no timestamp in the header


def test_the_mvt_tilesets_have_their_own_tile_table():
    assert V.TILE_TABLE == "tiles_mvt"


def test_writing_a_tileset_again_replaces_it_and_keeps_the_others(delta_spark):
    spark = delta_spark
    table = "strata_rt.tiles_two"
    one = delta_spark.createDataFrame([(5, 1, 1, bytes(mapbox_vector_tile.encode({"name": "l", "features": [{"geometry": "POINT(1 1)", "properties": {}}]})))], "z int, x int, y int, mvt_bytes binary")
    two = delta_spark.createDataFrame([(5, 2, 2, bytes(mapbox_vector_tile.encode({"name": "l", "features": [{"geometry": "POINT(2 2)", "properties": {}}]})))], "z int, x int, y int, mvt_bytes binary")
    V.write_tileset(spark, one, table, "vector_basin")
    V.write_tileset(spark, one, table, "other")
    V.write_tileset(spark, two, table, "vector_basin")
    got = {(r.tileset, r.x) for r in spark.table(table).collect()}
    assert got == {("vector_basin", 2), ("other", 1)}


def test_a_tileset_name_that_is_not_plain_is_refused(spark):
    with pytest.raises(ValueError, match="plain name"):
        V.write_tileset(spark, spark.range(1), "x.y.z", "a'; DROP TABLE t; --")

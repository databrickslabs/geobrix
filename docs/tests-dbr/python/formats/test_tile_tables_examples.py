"""Runs every example of docs/docs/writers/tile-tables.mdx on Databricks."""

import os
import sys
from pathlib import Path

import mapbox_vector_tile
import pytest
from pmtiles.tile import zxy_to_tileid

sys.path.insert(0, str(Path(__file__).parent))
import tile_tables_examples as ex  # noqa: E402

from databricks.labs.gbx.tiles.errors import TileTableError  # noqa: E402
from databricks.labs.gbx.tiles.functions import gbx_tiles_tilejson, gbx_tiles_write  # noqa: E402

pytestmark = pytest.mark.tiles


def _name(gpq, short):
    return f"{gpq.catalog}.{gpq.schema}.{short}"


def _roads(gpq, short="roads"):
    """A fresh ``roads`` table of the two London lines."""
    name = _name(gpq, short)
    values = ", ".join(f"('{n}', '{w}')" for n, w in ex.ROADS)
    gpq.spark.sql(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM VALUES {values} t(name, wkt)")
    return name


def _exports(gpq):
    os.makedirs(gpq.volume + "/exports", exist_ok=True)
    return gpq.volume + "/exports"


def _props(gpq, table):
    return {r.key: r.value for r in gpq.spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def _names(blob):
    layer = mapbox_vector_tile.decode(bytes(blob))["roads"]
    return sorted(f["properties"]["name"] for f in layer["features"])


def test_write_pyramid(gpq):
    roads, table = _roads(gpq), _name(gpq, "roads_tiles")
    assert ex.write_pyramid(gpq.spark, roads, table) == table
    df = gpq.spark.table(table)
    assert df.columns == ["tile_id", "z", "x", "y", "tile"]
    assert df.count() == 7  # both roads lie in one tile at each zoom 0 to 6
    props = _props(gpq, table)
    assert props["gbx.tiles.tile_type"] == "mvt" and props["gbx.tiles.maxzoom"] == "6"
    assert props["gbx.tiles.name"] == "roads" and props["delta.enableChangeDataFeed"] == "true"
    assert {f.name: f.nullable for f in df.schema.fields} == {c: False for c in df.columns}
    assert list(gpq.spark.sql(f"DESCRIBE DETAIL {table}").first().clusteringColumns) == ["tile_id"]
    tile = df.where("z = 6").first()
    assert (tile.x, tile.y, tile.tile_id) == (31, 21, zxy_to_tileid(6, 31, 21))
    assert _names(tile.tile) == ["A1", "A2"]  # the two roads of one tile are merged


def test_merge_refresh(gpq):
    roads, table = _roads(gpq, "roads_merge"), _name(gpq, "roads_tiles_merge")
    ex.write_pyramid(gpq.spark, roads, table)
    before = {r.tile_id for r in gpq.spark.table(table).collect()}
    assert ex.merge_refresh(gpq.spark, roads, table) == table
    after = gpq.spark.table(table)
    assert after.count() > len(before) and before <= {r.tile_id for r in after.collect()}
    paris = after.where("z = 6 AND x = 32").first()  # the new road, a tile that did not exist
    assert paris is not None and _names(paris.tile) == ["A3"]
    assert _names(after.where("z = 6 AND x = 31").first().tile) == ["A1", "A2"]  # London unchanged
    # append refuses the keys that exist
    frame = gpq.spark.table(table).select("z", "x", "y", "tile")
    with pytest.raises(TileTableError, match="Fix:"):
        gbx_tiles_write(frame, table, mode="append")


def test_time_key_and_lookup_in_a_slice(gpq):
    roads, table = _roads(gpq, "roads_time"), _name(gpq, "roads_tiles_time")
    ex.write_time_slices(gpq.spark, roads, table)
    df = gpq.spark.table(table)
    assert df.columns == ["day", "tile_id", "z", "x", "y", "tile"] and df.count() == 14
    assert _props(gpq, table)["gbx.tiles.time_col"] == "day"
    assert _names(ex.lookup_time_slice(gpq.spark, table)) == ["A1", "A2"]


def test_tileset_key(gpq):
    roads, table = _roads(gpq, "roads_sets"), _name(gpq, "roads_tiles_sets")
    ex.write_tilesets(gpq.spark, roads, table)
    df = gpq.spark.table(table)
    assert df.columns[0] == "tileset" and df.count() == 14
    assert _props(gpq, table)["gbx.tiles.tileset_col"] == "tileset"


def test_set_metadata(gpq):
    roads, table = _roads(gpq, "roads_meta"), _name(gpq, "roads_tiles_meta")
    ex.write_tilesets(gpq.spark, roads, table)
    before = gpq.spark.table(table).count()
    doc = ex.set_metadata(gpq.spark, table)
    assert doc["name"] == "Roads (draft)" and doc["attribution"] == "OpenStreetMap contributors"
    assert "name" not in gbx_tiles_tilejson(gpq.spark, table, tileset="roads")  # the other tileset is untouched
    assert gpq.spark.table(table).count() == before  # no tile written
    assert _props(gpq, table)["gbx.tiles.ts.roads_draft.name"] == "Roads (draft)"


def test_lookup_tile(gpq):
    roads, table = _roads(gpq, "roads_lookup"), _name(gpq, "roads_tiles_lookup")
    ex.write_pyramid(gpq.spark, roads, table)
    tile = ex.lookup_tile(gpq.spark, table)
    assert _names(tile) == ["A1", "A2"]
    assert ex.lookup_tile_by_id(gpq.spark, table) == tile  # the id computed outside the query gives the same tile
    assert ex.lookup_tms_tile(gpq.spark, table) == tile  # y = 42 from the south is row 21 from the north
    # a tile with no row is an empty tile
    gone = gpq.spark.sql(f"SELECT tile FROM {table} WHERE tile_id = :t", args={"t": zxy_to_tileid(6, 0, 0)}).first()
    assert gone is None


def test_warehouse_lookup_sql_matches_the_session_lookup(gpq):
    roads, table = _roads(gpq, "roads_wh"), _name(gpq, "roads_tiles_wh")
    ex.write_pyramid(gpq.spark, roads, table)
    ex.lookup_tile(gpq.spark, table)  # registers gbx_tile_id in the session
    # On a warehouse the Unity Catalog function runs; here the session function gives the same id.
    id_sql = ex.WAREHOUSE_ID_SQL.replace("main.geo.gbx_tile_id", "gbx_tile_id")
    tile_id = gpq.spark.sql(id_sql, args={"z": 6, "x": 31, "y": 21}).first().tile_id
    sql = ex.WAREHOUSE_LOOKUP_SQL.replace("main.geo.roads_tiles", table)
    row = gpq.spark.sql(sql, args={"tile_id": tile_id}).first()
    assert bytes(row.tile) == ex.lookup_tile(gpq.spark, table)


def test_tilejson(gpq):
    roads, table = _roads(gpq, "roads_json"), _name(gpq, "roads_tiles_json")
    ex.write_pyramid(gpq.spark, roads, table)
    doc = ex.tilejson(gpq.spark, table)
    assert doc["tilejson"] == "3.0.0" and doc["scheme"] == "xyz"
    assert doc["tiles"] == ["https://tiles.example.com/roads/{z}/{x}/{y}.pbf"]
    assert (doc["minzoom"], doc["maxzoom"]) == (0, 6) and doc["name"] == "roads"
    assert doc == gbx_tiles_tilejson(gpq.spark, table, tiles_url=doc["tiles"][0])


def test_to_and_from_pmtiles(gpq):
    roads, table = _roads(gpq, "roads_pm"), _name(gpq, "roads_tiles_pm")
    ex.write_pyramid(gpq.spark, roads, table)
    archive = _exports(gpq) + "/roads.pmtiles"
    assert ex.to_pmtiles(gpq.spark, table, archive) == archive
    assert Path(archive).stat().st_size > 0
    back = _name(gpq, "roads_tiles_back")
    assert ex.from_pmtiles(gpq.spark, archive, back) == back
    pairs = lambda t: [(r.tile_id, bytes(r.tile)) for r in gpq.spark.table(t).orderBy("tile_id").collect()]  # noqa: E731
    assert pairs(back) == pairs(table)  # every tile comes back byte for byte


def test_to_pmtiles_of_a_time_keyed_table(gpq):
    roads, table = _roads(gpq, "roads_pm_time"), _name(gpq, "roads_tiles_pm_time")
    ex.write_time_slices(gpq.spark, roads, table)
    archive = _exports(gpq) + "/roads_day.pmtiles"
    assert ex.to_pmtiles_one_slice(gpq.spark, table, archive) == archive
    with pytest.raises(TileTableError, match="Fix:"):
        ex.to_pmtiles(gpq.spark, table, _exports(gpq) + "/no_day.pmtiles")


def test_from_pmtiles_into_a_time_keyed_table(gpq):
    roads, table = _roads(gpq, "roads_pm_tk"), _name(gpq, "roads_tiles_pm_tk")
    ex.write_time_slices(gpq.spark, roads, table)
    archive = _exports(gpq) + "/roads_day_back.pmtiles"
    ex.to_pmtiles_one_slice(gpq.spark, table, archive)
    back = _name(gpq, "roads_tiles_pm_tk_back")
    assert ex.from_pmtiles_one_slice(gpq.spark, archive, back) == back
    df = gpq.spark.table(back)
    assert df.columns == ["day", "tile_id", "z", "x", "y", "tile"]
    assert _props(gpq, back)["gbx.tiles.time_col"] == "day"
    day = "day = DATE'2026-01-01'"
    pairs = lambda t: [(r.tile_id, bytes(r.tile)) for r in gpq.spark.table(t).where(day).orderBy("tile_id").collect()]  # noqa: E731
    assert pairs(back) == pairs(table) and df.where("day <> DATE'2026-01-01'").count() == 0


def test_from_pmtiles_refuses_a_folder(gpq):
    with pytest.raises(TileTableError, match="Fix:"):
        ex.from_pmtiles(gpq.spark, _exports(gpq), _name(gpq, "roads_tiles_folder"))

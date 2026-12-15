"""The vector tiles of the basin: which features go in which zoom levels, and how a layer becomes tile rows.

Pure frame builders, so a host test runs them; `tiles_task.py` runs them on Databricks.

A tileset `vector_basin` has six layers (the land layer is `public_land`: federal, state trust and university land, each feature with its `owner_class`). Each draws from a level-of-detail band by zoom level (`complex.band_for_zoom`):
`lod_<layer>` holds the simplified geometries and the original (band 3). Wells are points, so they have no bands and are
tiled from the `wells` table. The layers start at z5, and the roads at z9, so the basin zooms are not full of roads.

The rule for every layer: **it draws the same features at every zoom where it is drawn, or it switches what it draws once, at a zoom the
legend states** (`SWITCHES`; a test holds the plan to it and the legend to the same zooms). No layer is sampled.

Choices that shape the tiles (each is also in the bundle README):

- **The watershed levels draw in their own zooms** (HU4 at z5-7, HU8 at z8-10, HU12 at z11-15). They are nested, so drawn
  together they would lie on top of each other.
- **A well carries its status, operator, spud year, state and id; the id only from z12** (`WELL_ID_ZOOM`): it is unique for each well, so it
  does not compress, and in the densest z9 tile it is most of the tile.
- **Wells are counted below z10 and drawn from z10.** Below `WELL_DOT_ZOOM` the layer `wells_density` holds one hexagon (an H3 cell) for each
  cell with a well, with all of its wells counted (`n`) and their density (`d`, wells per square km); the cell size steps with the zoom
  (`WELL_DENSITY`) so a hexagon stays about 10 to 20 pixels across. From z10 the layer `wells` has a dot for each well. Both are in the z10
  tiles, so the map can fade one into the other. Drawing all 213,057 wells at z5 was a 2.4 MB tile, and keeping one in 16 of them at the
  low zooms (the sample this replaces) made the dots of the map jump from zoom to zoom with nothing to say why.
- **A complex polygon is cut along the z7 grid** before its pyramid. A pyramid clips the whole geometry once for each tile in
  its box: 3.9 ms for each of about 390,000 tiles of the hero at z14-15, about 26 minutes in one task. Each cut piece reaches a
  tile buffer past its cell and keeps only the tiles of its own cell (`complex.owned`), so a tile has the pieces of one cell
  and no outline shows at the cut. Only geometries of more than `COMPLEX_VERTICES` vertices are cut.
- **The tiles are gzipped** (`gzip_tiles`) and the table and the archive say so: the largest tile is 3 times smaller and the
  archive 22%.
- **The tile table is one for the MVT type**: `tiles_mvt`. A GeoBrix tile table holds one tile type, so the raster tilesets
  have their own tables, and a view unions them.
"""

import os
import sys
from collections import namedtuple

_HERE = os.path.dirname(os.path.abspath(__file__))
_TRANSFORMATIONS = os.path.join(os.path.dirname(_HERE), "transformations")
if _TRANSFORMATIONS not in sys.path:
    sys.path.insert(0, _TRANSFORMATIONS)

from _prep import HERO_FEATURE_ID  # noqa: E402
from complex import BANDS, CELL_ZOOM, COMPLEX, COMPLEX_VERTICES, MAX_ZOOM, MIN_ZOOM, band_for_zoom, cells, owned, tile_margin, zooms_of_band  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

TILESET = "vector_basin"
EXTENT = 4096

# name: the MVT layer; table: the silver table; lod: its level-of-detail table (None for points); first_zoom: its lowest zoom;
# attrs: (tile property, silver column) pairs; the tile properties the map reads are `owner_class` and `hero` (the BLM surface polygon) of the land layer.
Layer = namedtuple("Layer", "name table lod first_zoom attrs")
LAYERS = (
    Layer("watersheds", "silver_watersheds", "lod_watersheds", 5, (("huc_level", "huc_level"), ("huc", "huc"), ("name", "name"))),
    Layer("public_land", "silver_public_land", "lod_public_land", 5, (("name", "name"), ("owner_class", "owner_class"), ("owner_name", "owner_name"), ("acres", "acres"))),
    Layer("pipelines", "silver_pipelines", "lod_pipelines", 5, (("pipeline_type", "pipeline_type"), ("operator", "operator"))),
    Layer("roads", "silver_roads", "lod_roads", 9, (("road_class", "road_class"),)),
    Layer("wells_density", "wells", None, 5, (("n", "n"), ("d", "d"))),
    Layer("wells", "wells", None, 10, (("status", "status"), ("operator", "operator"), ("spud_year", "spud_date"), ("state", "state"), ("well_id", "well_id"))),
)
BY_NAME = {layer.name: layer for layer in LAYERS}

# Tile properties that are a function of the silver column: the spud year is the year of `spud_date` (a Number; NULL for the Texas wells, which
# carry no spud date, and a NULL property is left out of the tile).
DERIVED_ATTRS = {"spud_year": F.year}
NUMBER_ATTRS = ("huc_level", "hero", "acres", "spud_year", "n", "d")

# The watershed levels are nested, so each level draws in its own run of zooms: the basin (HU4), the sub-basins (HU8), the
# small watersheds (HU12). They line up with the bands.
WATERSHED_LEVEL_ZOOMS = {4: (5, 7), 8: (8, 10), 12: (11, 15)}

# omit: tile properties the job leaves out (the well id below `WELL_ID_ZOOM`)
# res: the H3 resolution of a `wells_density` job (None for the other layers)
Job = namedtuple("Job", "layer band zmin zmax huc_level complexes omit res", defaults=((), None))

# The first zoom a well is a dot: below it the wells are counted in hexagons (`wells_density`). Both layers are in the tiles of this zoom, so the
# map fades the hexagons out over the half zoom after it while the dots come in.
WELL_DOT_ZOOM = 10

# The hexagons of the wells below `WELL_DOT_ZOOM`: (first zoom, last zoom, H3 resolution, area of a cell in square km at 32 N, the basin's latitude).
# A cell is about 10 to 20 pixels across at its zooms (a pixel is 66 km / 2^z at 32 N): the hexagons get finer as the map zooms in, and the density
# (`d`, wells per square km) is the same measure at every step, so one colour ramp reads at every zoom. The last step runs to the dots' zoom.
WELL_DENSITY = ((5, 6, 5, 294.94), (7, 7, 6, 42.16), (8, 8, 7, 6.02), (9, WELL_DOT_ZOOM, 8, 0.86))

# The last zoom of a layer that stops before the pyramid's top.
LAST_ZOOM = {"wells_density": WELL_DOT_ZOOM}

# Where a layer changes what it draws, by zoom (the zoom of the first tile level that differs); the legend names each. A layer that is not
# here draws the same features at every zoom it has. The watershed levels are nested, so each draws in its own zooms (WATERSHED_LEVEL_ZOOMS); the
# wells are hexagons (`wells_density`) up to the dots' zoom; the roads have none before z9.
SWITCHES = {
    "watersheds": (8, 11),
    "wells": (WELL_DOT_ZOOM,),
}
# The first zoom of a layer that starts after the others (the legend says "from z9").
FIRST_ZOOM = {"roads": 9}

# A well carries its status, operator, spud year, state and id. The id is a different string for every well, so it does not compress:
# in the densest tile (z9, 14,000 wells, when the wells were thinned there) it was 340 KB of a 545 KB tile, and the other four properties together are 33 KB. So the tiles
# carry the id only from this zoom, where a tile holds a few thousand wells at most; below it a well is told apart by its position.
WELL_ID_ZOOM = 12


def lod_layers():
    """The layers that have a level-of-detail table."""
    return [layer for layer in LAYERS if layer.lod]


def bands_of(layer: Layer):
    """The bands a layer draws from: those that hold a zoom level at or above its first zoom."""
    return [b for b in BANDS if zooms_of_band(b, lo=layer.first_zoom)]


def plan(layer: Layer, zmax: int = MAX_ZOOM):
    """The pyramid jobs of a layer: one for each band (for wells, one in all), with the zooms it covers.

    `complexes` is True on a job that draws a band of a layer that may hold a complex polygon: the public land and the
    watersheds, in whose band the feature with the most vertices is tiled by `cells`. A watershed job also names its HUC level.
    """
    if layer.name == "wells_density":
        return [Job(layer.name, None, a, min(b, zmax), None, False, (), res) for a, b, res, _ in WELL_DENSITY if a <= zmax]
    if layer.lod is None:
        # the wells: a dot for each, the id only from WELL_ID_ZOOM
        return [Job(layer.name, None, a, min(b, zmax), None, False, ("well_id",) if b < WELL_ID_ZOOM else ()) for a, b in ((layer.first_zoom, WELL_ID_ZOOM - 1), (WELL_ID_ZOOM, MAX_ZOOM)) if a <= zmax]
    jobs = []
    for band in bands_of(layer):
        zooms = zooms_of_band(band, lo=layer.first_zoom, hi=zmax)
        if not zooms:
            continue
        if layer.name == "watersheds":
            for level, (lo, hi) in WATERSHED_LEVEL_ZOOMS.items():
                a, b = max(lo, zooms[0]), min(hi, zooms[-1])
                if a <= b:
                    jobs.append(Job(layer.name, band, a, b, level, True))
        else:
            jobs.append(Job(layer.name, band, zooms[0], zooms[-1], None, layer.name == "public_land"))
    return jobs


def density_frame(wells, job: Job, geo=COMPLEX):
    """`(asset_id, feature_id, n, d, geom)`: the hexagons of a `wells_density` job, one for each H3 cell of its resolution that holds a well.

    `wells` has a point `geom` for each well. `n` counts every well of the cell (none is left out, and none counted twice: a well is in one cell),
    `d` is `n` over the area of the cell in square km (`WELL_DENSITY`), `geom` the cell's hexagon and `feature_id` its H3 id.
    """
    area = next(a for lo, hi, res, a in WELL_DENSITY if res == job.res and lo <= job.zmin <= hi)
    cell = geo.h3_cell(geo.x(F.col("geom")), geo.y(F.col("geom")), job.res)
    counted = wells.groupBy(cell.alias("cell")).agg(F.count(F.lit(1)).alias("n"))
    return counted.select(
        F.lit("strata.wells_density").alias("asset_id"),
        F.col("cell").cast("string").alias("feature_id"),
        F.col("n"),
        F.round(F.col("n") / F.lit(area), 2).alias("d"),
        geo.h3_boundary(F.col("cell")).alias("geom"),
    )


def levels_of_band(layer: Layer, band: int):
    """The HU levels of a watershed layer that draw from `band` (HU4 from band 0, HU8 from 1, HU12 from 2 and 3); None for other layers."""
    if layer.name != "watersheds":
        return None
    return sorted({j.huc_level for j in plan(layer) if j.band == band})


def zoom_of_layer(layer: Layer, z: int) -> bool:
    """Whether the layer has tiles at zoom `z`."""
    return any(j.zmin <= z <= j.zmax for j in plan(layer))


def attrs_column(layer: Layer, df, feature_col: str = "feature_id", omit=()):
    """`df` with an `attrs` struct: the layer's tile properties, less those named in `omit`. The land layer adds `hero` (1 for the hero polygon, else 0)."""
    cols = [DERIVED_ATTRS.get(prop, lambda c: c)(F.col(src)).alias(prop) for prop, src in layer.attrs if src in df.columns and prop not in omit]
    if layer.name == "public_land":
        cols.append(F.when(F.col(feature_col) == HERO_FEATURE_ID, 1).otherwise(0).alias("hero"))
    return df.withColumn("attrs", F.struct(*cols))


def split_complexes(df, geo=COMPLEX, threshold: int = COMPLEX_VERTICES, zoom=None, margin: float = 0.0):
    """`df` with each geometry of more than `threshold` vertices cut into cells (`complex.cells`); the others as they are.

    Every row has `cell_x` and `cell_y`: the cell of a piece, NULL for a geometry that was not cut.
    """
    kw = {} if zoom is None else {"zoom": zoom}
    n = geo.npoints(F.col("geom"))
    big = df.where(n > threshold)
    small = df.where(~(n > threshold)).withColumn("cell_x", F.lit(None).cast("int")).withColumn("cell_y", F.lit(None).cast("int"))
    return small.unionByName(cells(big, geo=geo, margin=margin, **kw))


def tile_rows(df, layer: Layer, job: Job, geo=COMPLEX, cell_zoom=None, complexes=None, partitions=None, threshold=COMPLEX_VERTICES):
    """`(z, x, y, mvt_bytes)`: the tiles of `df` (`asset_id`, `feature_id`, attributes and `geom`) for the zooms of `job`.

    `complexes` overrides the job's flag; a job that starts below the cell zoom is never cut. `partitions` spreads the features
    over that many tasks (Serverless runs a task for each partition, and a repartition by a column is the only way to get more
    than one). A cut geometry runs a pyramid for each piece, each piece reaching a buffer past its cell, and each piece keeps
    the tiles of its own cell: a tile at the edge of a cell then has no outline there.
    """
    from databricks.labs.gbx.vectorx import functions as vx

    # RUST-REVISIT: the per-feature, per-tile loop is `pyvx/_mvt.py::pyramid_tiles` (GEOS clip, move to tile pixels, MVT encode in
    # Python). `tiles_task.profile_stages` times the three stages; the register row is in section 7 of the Rust register.
    cz = CELL_ZOOM if cell_zoom is None else cell_zoom
    d = attrs_column(layer, df, omit=job.omit)
    if job.huc_level is not None:
        d = d.where(F.col("huc_level") == job.huc_level)
    d = d.select("asset_id", "feature_id", "attrs", "geom")
    cut = (job.complexes if complexes is None else complexes) and job.zmin >= cz
    if cut:
        d = split_complexes(d, geo=geo, threshold=threshold, zoom=cz, margin=tile_margin(job.zmin))
    else:
        d = d.withColumn("cell_x", F.lit(None).cast("int")).withColumn("cell_y", F.lit(None).cast("int"))
    d = d.select("feature_id", "attrs", geo.to_wkb(F.col("geom")).alias("geom_wkb"), "cell_x", "cell_y")
    if partitions:
        d = d.repartition(partitions, F.xxhash64("feature_id", "geom_wkb"))
    out = vx.st_asmvt_pyramid(d, "geom_wkb", "attrs", job.zmin, job.zmax, layer.name, EXTENT)
    if cut:
        out = owned(out, cz)
    return out.select("z", "x", "y", "mvt_bytes")


def vector_layers_metadata():
    """The `vector_layers` list of the PMTiles/TileJSON metadata: each layer's id, zoom range and tile properties."""
    out = []
    for layer in LAYERS:
        fields = {prop: ("Number" if prop in NUMBER_ATTRS else "String") for prop, _ in layer.attrs}
        if layer.name == "public_land":
            fields["hero"] = "Number"
        zooms = sorted(z for j in plan(layer) for z in range(j.zmin, j.zmax + 1))
        out.append({"id": layer.name, "fields": fields, "minzoom": zooms[0], "maxzoom": zooms[-1]})
    return out


def gzip_tiles(frame, col: str = "mvt_bytes"):
    """`frame` with the tile bytes of `col` gzipped (level 6, no timestamp, so the same tile gives the same bytes).

    `gbx_tiles_write` merges the gzipped tiles of one key and writes the merged tile gzipped, and the table property
    `gbx.tiles.tile_compression` and the PMTiles header then say `gzip`.
    """
    import gzip

    import pandas as pd
    from pyspark.sql.functions import pandas_udf
    from pyspark.sql.types import BinaryType

    @pandas_udf(BinaryType())
    def _gz(blobs: pd.Series) -> pd.Series:
        return blobs.map(lambda b: None if b is None else gzip.compress(bytes(b), 6, mtime=0))

    return frame.withColumn(col, _gz(F.col(col)))


def archive_mismatches(table_tiles, archive_raw) -> list:
    """The tiles whose bytes differ between the tile table and the PMTiles archive.

    `table_tiles` maps `(z, x, y)` to the tile bytes in the table; `archive_raw` is the archive file as bytes. Returns a message
    for each tile that is missing from the archive or whose bytes are not the same: the tile table and the archive are meant to
    hold identical bytes (the archive is exported from the table), and the engines and the file route serve one or the other.
    """
    import hashlib

    from pmtiles.reader import MemorySource, Reader

    reader = Reader(MemorySource(archive_raw))
    bad = []
    for (z, x, y), want in sorted(table_tiles.items()):
        got = reader.get(z, x, y)
        if got is None:
            bad.append(f"z{z}/{x}/{y} is in the table and not in the archive")
        elif bytes(got) != bytes(want):
            bad.append(f"z{z}/{x}/{y} differs: table {len(want)} bytes sha256 {hashlib.sha256(bytes(want)).hexdigest()[:12]}, archive {len(got)} bytes sha256 {hashlib.sha256(bytes(got)).hexdigest()[:12]}")
    return bad


def sample_table_tiles(spark, table: str, tileset: str = TILESET, n: int = 64) -> dict:
    """`{(z, x, y): tile bytes}` for a sample of a tileset: the `n` tiles with the smallest hash of the tile id (the same ones on
    every run), and the largest tile of each zoom (the one most likely to be cut or merged differently)."""
    t = spark.table(table).where(F.col("tileset") == tileset).select("z", "x", "y", "tile_id", "tile")
    hashed = t.orderBy(F.xxhash64("tile_id")).limit(n)
    from pyspark.sql import Window

    w = Window.partitionBy("z").orderBy(F.length("tile").desc(), F.col("tile_id"))
    largest = t.withColumn("_r", F.row_number().over(w)).where(F.col("_r") == 1).drop("_r")
    rows = hashed.unionByName(largest).dropDuplicates(["tile_id"]).collect()
    return {(r.z, r.x, r.y): bytes(r.tile) for r in rows}


def check_archive_matches_table(spark, table: str, archive: str, tileset: str = TILESET, n: int = 64) -> int:
    """Compare a sample of the tile table with the archive (`archive_mismatches`); raise ValueError listing the tiles that differ.
    Returns the number of tiles compared."""
    sample = sample_table_tiles(spark, table, tileset, n)
    if not sample:
        raise ValueError(f"{table} has no tiles of {tileset}. Fix: write the tiles step first.")
    with open(archive, "rb") as f:
        raw = f.read()
    bad = archive_mismatches(sample, raw)
    if bad:
        raise ValueError(f"{len(bad)} of {len(sample)} sampled tiles differ between {table} and {archive}: " + "; ".join(bad[:5]) + ". Fix: export the archive again from the table.")
    return len(sample)


PROP = "gbx.tiles."


def _props(spark, table: str) -> dict:
    return {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def _refresh_props(spark, table: str, stage: str, tileset: str) -> None:
    """After a replace, set the zoom range, bounds, centre and metadata of `table` from its replacement.

    A table that holds only this tileset takes the stage's properties as they are. With other tilesets in it the zoom range and
    the bounds are widened to hold both (a replace that shrinks the tileset leaves a wider range until the next write).
    """
    import json

    new, old = _props(spark, stage), _props(spark, table)
    out = {k: v for k, v in new.items() if k.startswith(PROP) and k not in (PROP + "version",)}
    others = spark.sql(f"SELECT 1 FROM {table} WHERE tileset <> '{tileset}' LIMIT 1").collect()
    if others:
        out[PROP + "minzoom"] = str(min(int(new[PROP + "minzoom"]), int(old.get(PROP + "minzoom", new[PROP + "minzoom"]))))
        out[PROP + "maxzoom"] = str(max(int(new[PROP + "maxzoom"]), int(old.get(PROP + "maxzoom", new[PROP + "maxzoom"]))))
        a, b = json.loads(new[PROP + "bounds"]), json.loads(old.get(PROP + "bounds", new[PROP + "bounds"]))
        out[PROP + "bounds"] = json.dumps([min(a[0], b[0]), min(a[1], b[1]), max(a[2], b[2]), max(a[3], b[3])])
    kv = ", ".join("'" + k.replace("'", "''") + "' = '" + v.replace("'", "''") + "'" for k, v in out.items())
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({kv})")


def write_tileset(spark, frame, table: str, tileset: str, metadata=None, tile_compression=None):
    """Write `frame` (`z`, `x`, `y`, `mvt_bytes`) to the tile table as one tileset; the other tilesets stay as they are.

    A new table is created. In an existing tile table the tileset is replaced in one Delta commit: the frame goes to a
    replacement table first (`gbx_tiles_write` merges the rows of a tile and refuses a payload that is not MVT, so a bad frame
    stops here and `table` is untouched), then one `MERGE` updates the changed tiles, adds the new ones and deletes the tiles
    of this tileset that are not in the replacement. A failure at any step leaves the old tileset whole, never empty, and a
    rerun gives the same table. `tile_compression` is stated to the writer ("gzip" for payloads from `gzip_tiles`). A tile
    table holds one tile type: write only MVT tilesets to it. Returns the table name.
    """
    import re

    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    if not re.fullmatch(r"[a-z0-9_]+", tileset):
        raise ValueError(f"tileset {tileset!r} is not a plain name. Fix: use lower-case letters, digits and underscores.")
    df = frame.withColumn("tileset", F.lit(tileset))
    kw = {"tileset_col": "tileset", "payload_col": "mvt_bytes", "metadata": metadata, "tile_compression": tile_compression}
    if not spark.catalog.tableExists(table):
        return gbx_tiles_write(df, table, mode="overwrite", **kw)
    stage = f"{table}_next_{tileset}"  # one per tileset: two tasks can replace tilesets of one table at once
    spark.sql(f"DROP TABLE IF EXISTS {stage}")
    try:
        gbx_tiles_write(df, stage, mode="overwrite", **kw)
        have, want = _props(spark, table), _props(spark, stage)
        for key in ("tile_type", "tile_compression", "tileset_col"):
            if have.get(PROP + key) != want.get(PROP + key):
                raise ValueError(
                    f"{PROP}{key} is {want.get(PROP + key)!r} in the new tiles and {have.get(PROP + key)!r} in {table}. "
                    "Fix: write the same kind of tiles, or write to another tile table."
                )
        from tiles._raster import retried

        retried(lambda: spark.sql(
            f"MERGE INTO {table} t USING {stage} s ON t.tileset = s.tileset AND t.tile_id = s.tile_id "
            "WHEN MATCHED AND t.tile <> s.tile THEN UPDATE SET * "
            "WHEN NOT MATCHED THEN INSERT * "
            f"WHEN NOT MATCHED BY SOURCE AND t.tileset = '{tileset}' THEN DELETE"
        ), f"the merge of {tileset}")
        retried(lambda: _refresh_props(spark, table, stage, tileset), f"the properties of {tileset}")  # reads the table again on each try
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {stage}")
    return table


TILE_COMPRESSION = "gzip"  # the tile payloads of the MVT tile table
TILE_TABLE = "tiles_mvt"  # the tile table of the MVT tilesets; raster tilesets have `tiles_png`, `tiles_jpeg`, `tiles_webp`

__all__ = ["LAYERS", "TILESET", "TILE_TABLE", "TILE_COMPRESSION", "plan", "tile_rows", "gzip_tiles", "write_tileset", "band_for_zoom", "MIN_ZOOM", "MAX_ZOOM"]

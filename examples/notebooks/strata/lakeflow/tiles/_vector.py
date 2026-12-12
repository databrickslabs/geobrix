"""The vector tiles of the basin: which features go in which zoom levels, and how a layer becomes tile rows.

Pure frame builders, so a host test runs them; `tiles_task.py` runs them on Databricks.

A tileset `vector_basin` has five layers. Each draws from a level-of-detail band by zoom level (`monster.band_for_zoom`):
`lod_<layer>` holds the simplified geometries and the original (band 3). Wells are points, so they have no bands and are
tiled from the `wells` table. The layers start at z5, and the roads at z9, so the basin zooms are not full of roads.

Choices that shape the tiles (each is also in the bundle README):

- **The watershed levels draw in their own zooms** (HU4 at z5-7, HU8 at z8-10, HU12 at z11-15). They are nested, so drawn
  together they would lie on top of each other.
- **The wells are thinned at the low zooms** (`WELL_THINNING`): one in 16 at z5-7, one in 8 at z8, one in 2 at z9, all from z10.
  With all 213,057 wells the largest tile was 2.4 MB at z5. A well drawn at a low zoom is drawn at every higher one.
- **A monster polygon is cut along the z7 grid** before its pyramid. A pyramid clips the whole geometry once for each tile in
  its box: 3.9 ms for each of about 390,000 tiles of the hero at z14-15, about 26 minutes in one task. Each cut piece reaches a
  tile buffer past its cell and keeps only the tiles of its own cell (`monster.owned`), so a tile has the pieces of one cell
  and no outline shows at the cut. Only geometries of more than `MONSTER_VERTICES` vertices are cut.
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
from monster import BANDS, CELL_ZOOM, MAX_ZOOM, MIN_ZOOM, MONSTER, MONSTER_VERTICES, band_for_zoom, cells, owned, tile_margin, zooms_of_band  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

TILESET = "vector_basin"
EXTENT = 4096

# name: the MVT layer; table: the silver table; lod: its level-of-detail table (None for points); first_zoom: its lowest zoom;
# attrs: (tile property, silver column) pairs; the tile properties the map reads are `hero` (federal land) only.
Layer = namedtuple("Layer", "name table lod first_zoom attrs")
LAYERS = (
    Layer("watersheds", "silver_watersheds", "lod_watersheds", 5, (("huc_level", "huc_level"), ("huc", "huc"), ("name", "name"))),
    Layer("federal_land", "silver_federal_land", "lod_federal_land", 5, (("name", "unit_name"), ("mang_name", "mang_name"), ("acres", "gis_acres"))),
    Layer("pipelines", "silver_pipelines", "lod_pipelines", 5, (("pipeline_type", "pipeline_type"), ("operator", "operator"))),
    Layer("roads", "silver_roads", "lod_roads", 9, (("road_class", "road_class"),)),
    Layer("wells", "wells", None, 5, (("status", "status"),)),
)
BY_NAME = {layer.name: layer for layer in LAYERS}

# The watershed levels are nested, so each level draws in its own run of zooms: the basin (HU4), the sub-basins (HU8), the
# small watersheds (HU12). They line up with the bands.
WATERSHED_LEVEL_ZOOMS = {4: (5, 7), 8: (8, 10), 12: (11, 15)}

# keep_every: a job draws one feature in `keep_every`, chosen by a hash of its id (the wells at the low zooms; see WELL_THINNING)
Job = namedtuple("Job", "layer band zmin zmax huc_level monsters keep_every", defaults=(1,))

# 213,000 wells in one tile are a 2.4 MB tile at z5 and a blob on the map. A well drawn at a low zoom is drawn at every higher
# one (each divisor divides the one before), so the dots only fill in as the map zooms. (first zoom, last zoom, keep one in n.)
WELL_THINNING = ((5, 7, 16), (8, 8, 8), (9, 9, 2), (10, 15, 1))


def lod_layers():
    """The layers that have a level-of-detail table."""
    return [layer for layer in LAYERS if layer.lod]


def bands_of(layer: Layer):
    """The bands a layer draws from: those that hold a zoom level at or above its first zoom."""
    return [b for b in BANDS if zooms_of_band(b, lo=layer.first_zoom)]


def plan(layer: Layer, zmax: int = MAX_ZOOM):
    """The pyramid jobs of a layer: one for each band (for wells, one in all), with the zooms it covers.

    `monsters` is True on a job that draws a band of a layer that may hold a monster polygon: the federal land and the
    watersheds, in whose band the feature with the most vertices is tiled by `cells`. A watershed job also names its HUC level.
    """
    if layer.lod is None:
        return [Job(layer.name, None, max(a, layer.first_zoom), min(b, zmax), None, False, n) for a, b, n in WELL_THINNING if a <= zmax]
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
            jobs.append(Job(layer.name, band, zooms[0], zooms[-1], None, layer.name == "federal_land"))
    return jobs


def zoom_of_layer(layer: Layer, z: int) -> bool:
    """Whether the layer has tiles at zoom `z`."""
    return any(j.zmin <= z <= j.zmax for j in plan(layer))


def attrs_column(layer: Layer, df, feature_col: str = "feature_id"):
    """`df` with an `attrs` struct: the layer's tile properties. Federal land adds `hero` (1 for the hero polygon, else 0)."""
    cols = [F.col(src).alias(prop) for prop, src in layer.attrs if src in df.columns]
    if layer.name == "federal_land":
        cols.append(F.when(F.col(feature_col) == HERO_FEATURE_ID, 1).otherwise(0).alias("hero"))
    return df.withColumn("attrs", F.struct(*cols))


def split_monsters(df, geo=MONSTER, threshold: int = MONSTER_VERTICES, zoom=None, margin: float = 0.0):
    """`df` with each geometry of more than `threshold` vertices cut into cells (`monster.cells`); the others as they are.

    Every row has `cell_x` and `cell_y`: the cell of a piece, NULL for a geometry that was not cut.
    """
    kw = {} if zoom is None else {"zoom": zoom}
    n = geo.npoints(F.col("geom"))
    big = df.where(n > threshold)
    small = df.where(~(n > threshold)).withColumn("cell_x", F.lit(None).cast("int")).withColumn("cell_y", F.lit(None).cast("int"))
    return small.unionByName(cells(big, geo=geo, margin=margin, **kw))


def tile_rows(df, layer: Layer, job: Job, geo=MONSTER, cell_zoom=None, monsters=None, partitions=None, threshold=MONSTER_VERTICES):
    """`(z, x, y, mvt_bytes)`: the tiles of `df` (`asset_id`, `feature_id`, attributes and `geom`) for the zooms of `job`.

    `monsters` overrides the job's flag; a job that starts below the cell zoom is never cut. `partitions` spreads the features
    over that many tasks (Serverless runs a task for each partition, and a repartition by a column is the only way to get more
    than one). A cut geometry runs a pyramid for each piece, each piece reaching a buffer past its cell, and each piece keeps
    the tiles of its own cell: a tile at the edge of a cell then has no outline there.
    """
    from databricks.labs.gbx.vectorx import functions as vx

    # RUST-REVISIT: the per-feature, per-tile loop is `pyvx/_mvt.py::pyramid_tiles` (GEOS clip, move to tile pixels, MVT encode in
    # Python). `tiles_task.profile_stages` times the three stages; the register row is in section 7 of the Rust register.
    cz = CELL_ZOOM if cell_zoom is None else cell_zoom
    d = attrs_column(layer, df)
    if job.huc_level is not None:
        d = d.where(F.col("huc_level") == job.huc_level)
    if job.keep_every > 1:
        d = d.where(F.pmod(F.xxhash64("feature_id"), F.lit(job.keep_every)) == 0)
    d = d.select("asset_id", "feature_id", "attrs", "geom")
    cut = (job.monsters if monsters is None else monsters) and job.zmin >= cz
    if cut:
        d = split_monsters(d, geo=geo, threshold=threshold, zoom=cz, margin=tile_margin(job.zmin))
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
        fields = {prop: ("Number" if prop in ("huc_level", "hero", "acres") else "String") for prop, _ in layer.attrs}
        if layer.name == "federal_land":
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


def write_tileset(spark, frame, table: str, tileset: str, metadata=None, tile_compression=None):
    """Write `frame` (`z`, `x`, `y`, `mvt_bytes`) to the tile table as one tileset; the other tilesets stay as they are.

    A new table is created. In an existing tile table the tileset's old tiles are deleted first, then the new ones appended
    (an `append` refuses a key that exists, so a tile of the old tileset cannot survive). `tile_compression` is stated to the
    writer ("gzip" for payloads from `gzip_tiles`). A tile table holds one tile type: write only MVT tilesets to it. Returns the
    table name.
    """
    import re

    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    if not re.fullmatch(r"[a-z0-9_]+", tileset):
        raise ValueError(f"tileset {tileset!r} is not a plain name. Fix: use lower-case letters, digits and underscores.")
    df = frame.withColumn("tileset", F.lit(tileset))
    mode = "overwrite"
    if spark.catalog.tableExists(table):
        spark.sql(f"DELETE FROM {table} WHERE tileset = '{tileset}'")
        mode = "append"
    return gbx_tiles_write(df, table, mode=mode, tileset_col="tileset", payload_col="mvt_bytes", metadata=metadata, tile_compression=tile_compression)


TILE_TABLE = "tiles_mvt"  # the tile table of the MVT tilesets; raster tilesets have `tiles_png`, `tiles_jpeg`, `tiles_webp`

__all__ = ["LAYERS", "TILESET", "TILE_TABLE", "plan", "tile_rows", "gzip_tiles", "write_tileset", "band_for_zoom", "MIN_ZOOM", "MAX_ZOOM"]

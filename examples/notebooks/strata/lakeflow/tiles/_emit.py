"""The EMIT methane layer of the raster act: the plume enhancement as web tiles, the plume outlines as vector tiles, and the plumes matched
to the wells and pads near them.

| tileset | source | zooms | tiles | table |
|---|---|---|---|---|
| `emit_ch4` | the enhancement COGs of the plume complexes, coloured by `gbx_rst_color_relief` (ppm m) | 9-13 | RGBA PNG | `tiles_png` |
| `emit_plumes` | `emit_plumes`, layer `emit_plumes`: the outline of each plume with its rate and what is near | 6-14 | MVT, gzip | `tiles_mvt` |

The enhancement is the COG that EMIT publishes for each plume complex (60 m, ppm m); the complexes are few and small (a few km across), so one
mosaic of them is far under the read cap of a Serverless task and its tiles are rendered by the same sharded pyramid as the other raster
tilesets, with only the parent tiles that meet a plume (the rest of the basin has none).
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_TRANSFORMATIONS = os.path.join(os.path.dirname(_HERE), "transformations")
if _TRANSFORMATIONS not in sys.path:
    sys.path.insert(0, _TRANSFORMATIONS)

from pyspark.sql import functions as F  # noqa: E402

RASTER_TILESET = "emit_ch4"
VECTOR_TILESET = "emit_plumes"
VECTOR_LAYER = "emit_plumes"
VECTOR_ZOOMS = (6, 14)
EXTENT = 4096
UTM_SRID = 26913
NEAR_KM_DEFAULT = 1.0  # a plume's fetch is about 1 km, and at 3 km every plume has hundreds of wells: the count stops telling plumes apart
# a parent tile is rendered only when a plume is within this many degrees of it (a plume's pixels reach a few km past its outline)
PARENT_BUFFER_DEG = 0.05

# The colour ramp of the enhancement, in ppm m: (value, (r, g, b), alpha 0-255). Clear up to 0, pale from 100, then orange, red and dark red.
# The stops are percentiles of the real pixels over the basin (155 plume COGs, 109,000 pixels above 0; the 2026-12 archive): 100 is the
# 15th percentile (below it is retrieval noise), 300 the median, 900 the 90th, 2,400 the 99th and 5,000 the 99.9th; the peak is 14,384.
# The colour of the clear entry is the next entry's, so the resampling of a low zoom does not fringe. A NoData pixel is clear.
RAMP = (
    (0, (254, 224, 139), 0),
    (100, (254, 224, 139), 150),
    (300, (253, 141, 60), 200),
    (900, (215, 48, 39), 225),
    (2400, (165, 0, 38), 240),
    (5000, (103, 0, 13), 255),
)
UNIT = "ppm m"
ATTRIBUTION = "NASA EMIT L2B CH4 plume complexes (LP DAAC), JPL"
# the tile properties of a plume: (property, column, TileJSON type). No operator name: a plume beside a named company reads as a charge,
# and a plume is a lead, not an attribution. The gold table keeps `nearest_operator` for the Genie space only.
ATTRS = (
    ("emit_id", "emit_id", "String"),
    ("observed", "observed", "String"),
    ("max_conc_ppmm", "max_conc_ppmm", "Number"),
    ("emission_rate_kg_hr", "emission_rate_kg_hr", "Number"),
    ("wells_near", "wells_near", "Number"),
    ("pads_near", "pads_near", "Number"),
)


def color_table():
    """The `gdaldem` colour table text of the enhancement, for `gbx_rst_color_relief(tile, table)`."""
    lines = [f"nv {' '.join(map(str, RAMP[0][1]))} 0"]
    lines += [f"{v} {' '.join(map(str, rgb))} {a}" for v, rgb, a in RAMP]
    return "\n".join(lines)


def legend():
    """`[(value, '#rrggbb', alpha)]` of the ramp, for the app's legend (units: `UNIT`)."""
    return [(v, "#%02x%02x%02x" % rgb, a) for v, rgb, a in RAMP]


def raster_tileset():
    from tiles import _raster as T

    return T.Tileset(RASTER_TILESET, "PNG", "tiles_png", 9, 13, "EMIT methane plume enhancement (ppm m) over the basin", 11, 100.0)


def keep_jobs(jobs, plume_wkts, buffer_deg=PARENT_BUFFER_DEG):
    """The jobs of a pyramid that can render a tile: the parent tiles (`Job.owner`) that meet a plume, buffered, and every job with no owner.

    `shard_jobs` makes a job for each parent tile of the raster's box, and the box of the plumes is the basin, most of it empty.
    """
    import morecantile
    from shapely import wkt
    from shapely.geometry import box
    from shapely.ops import unary_union

    near = unary_union([wkt.loads(w) for w in plume_wkts]).buffer(buffer_deg)
    tms = morecantile.tms.get("WebMercatorQuad")
    out = []
    for j in jobs:
        if j.owner is None:
            out.append(j)
            continue
        b = tms.bounds(morecantile.Tile(j.owner[1], j.owner[2], j.owner[0]))
        if near.intersects(box(b.left, b.bottom, b.right, b.top)):
            out.append(j)
    return out


def near_sql(plumes, wells, pads, pairs, summary, near_km=NEAR_KM_DEFAULT):
    """The two statements of the gold join, as text: `pairs` (a row for each plume and each well or pad within `near_km` of its outline) and
    `summary` (a row for each plume with the counts and its geometry). `pads` is a table of change polygons, or None for no pads.

    Distances are `st_distance` between the outline and the asset in UTM zone 13N metres (EPSG:26913), `st_dwithin` for the reach; a well
    inside an outline is at 0 m. The wells are first cut to the box of the plumes plus 0.1 degree.
    """
    m = float(near_km) * 1000.0
    pad_part = (
        f"""
  UNION ALL
  SELECT p.emit_id, 'pad' AS asset_kind, c.id AS asset_id, c.window_name AS asset_name,
         CASE WHEN c.has_well_100m THEN 'with a well' ELSE 'no well within 100 m' END AS asset_status,
         round(st_distance(p.g, st_transform(c.geometry, {UTM_SRID})), 1) AS distance_m,
         st_x(st_centroid(c.geometry)) AS lon, st_y(st_centroid(c.geometry)) AS lat
  FROM p JOIN {pads} c ON c.is_pad AND st_dwithin(p.g, st_transform(c.geometry, {UTM_SRID}), {m:g})"""
        if pads
        else ""
    )
    pairs_sql = f"""CREATE OR REPLACE TABLE {pairs} AS
WITH p AS (
  SELECT emit_id, st_transform(geom, {UTM_SRID}) AS g FROM {plumes}
), box AS (
  SELECT st_buffer(st_envelope_agg(geom), 0.1) AS b FROM {plumes}
), w AS (
  SELECT well_id, operator, status, geom FROM {wells} WHERE st_intersects(geom, (SELECT b FROM box))
)
SELECT * FROM (
  SELECT p.emit_id, 'well' AS asset_kind, w.well_id AS asset_id, w.operator AS asset_name, w.status AS asset_status,
         round(st_distance(p.g, st_transform(w.geom, {UTM_SRID})), 1) AS distance_m, st_x(w.geom) AS lon, st_y(w.geom) AS lat
  FROM p JOIN w ON st_dwithin(p.g, st_transform(w.geom, {UTM_SRID}), {m:g}){pad_part}
)"""
    summary_sql = f"""CREATE OR REPLACE TABLE {summary} AS
WITH a AS (
  SELECT emit_id,
         count_if(asset_kind = 'well') AS wells_near,
         count_if(asset_kind = 'well' AND asset_status = 'Active') AS active_wells_near,
         count_if(asset_kind = 'pad') AS pads_near,
         count_if(asset_kind = 'pad' AND asset_status = 'no well within 100 m') AS pads_without_well_near,
         min(distance_m) FILTER (WHERE asset_kind = 'well') AS nearest_well_m,
         min_by(asset_name, distance_m) FILTER (WHERE asset_kind = 'well') AS nearest_operator
  FROM {pairs} GROUP BY emit_id
)
SELECT s.emit_id, s.plume_id, s.observed_at, date_format(s.observed_at, 'yyyy-MM-dd') AS observed, s.max_conc_ppmm,
       s.emission_rate_kg_hr, s.emission_rate_uncert_kg_hr, s.wind_speed_ms, s.fetch_length_m, s.lat_max, s.lon_max,
       {near_km:g} AS near_km, coalesce(a.wells_near, 0) AS wells_near, coalesce(a.active_wells_near, 0) AS active_wells_near,
       coalesce(a.pads_near, 0) AS pads_near, coalesce(a.pads_without_well_near, 0) AS pads_without_well_near,
       a.nearest_well_m, a.nearest_operator, s.geom AS geometry
FROM {plumes} s LEFT JOIN a ON a.emit_id = s.emit_id"""
    return [pairs_sql, summary_sql]


NEAR_CALL = (
    "st_dwithin(st_transform(plume, 26913), st_transform(well or pad, 26913), near_km * 1000) -> st_distance (m) per pair; "
    "per plume: count_if wells, count_if active wells, count_if pads, min distance, min_by operator"
)
RASTER_CALL = (
    "for each plume COG: gbx_rst_color_relief(<COG tile>, ramp in ppm m) -> gtiff_gbx -> mint_vrt (the stronger plume last) -> prepare_cog; "
    "sharded rx.rst_xyzpyramid(.., 9..13, 'PNG', 256, 'bilinear', 'auto') over the parents that meet a plume -> gbx_tiles_write(tile_type='png') -> gbx_tiles_to_pmtiles"
)
VECTOR_CALL = (
    f"vx.st_asmvt_pyramid(emit_plumes.select(emit_id, struct(emit_id, observed, max_conc_ppmm, emission_rate_kg_hr, wells_near, pads_near), st_asbinary(geometry)), 'geom_wkb', 'attrs', {VECTOR_ZOOMS[0]}, {VECTOR_ZOOMS[1]}, '{VECTOR_LAYER}', {EXTENT}) -> gzip "
    "-> gbx_tiles_write(tile_compression='gzip') -> gbx_tiles_to_pmtiles"
)


def vector_layers():
    return [{"id": VECTOR_LAYER, "fields": {p: t for p, _, t in ATTRS}, "minzoom": VECTOR_ZOOMS[0], "maxzoom": VECTOR_ZOOMS[1]}]


def tile_rows(plumes, zmin=VECTOR_ZOOMS[0], zmax=VECTOR_ZOOMS[1], partitions=2):
    """`(z, x, y, mvt_bytes)` of the plume outlines (`geometry` GEOMETRY(4326) and the `ATTRS` columns)."""
    from databricks.labs.gbx.vectorx import functions as vx

    attrs = F.struct(*[F.col(c).alias(p) for p, c, _ in ATTRS])
    d = plumes.select(F.col("emit_id").alias("feature_id"), attrs.alias("attrs"), F.call_function("st_asbinary", F.col("geometry")).alias("geom_wkb"))
    d = d.repartition(partitions, "feature_id")
    return vx.st_asmvt_pyramid(d, "geom_wkb", "attrs", zmin, zmax, VECTOR_LAYER, EXTENT).select("z", "x", "y", "mvt_bytes")

"""Tile series examples: the single source of truth for docs/docs/writers/tile-series.mdx and the series entries of the
tile tables, XYZ folder, PMTiles writer, NetCDF reader, Zarr reader and Tiles function pages.
test_tile_series_examples.py runs every function in Docker.

The pages show each function's body. Names that stand for yours: ``spark`` (the session), ``frames`` (a frame of the
tiles of every step: ``t``, ``z``, ``x``, ``y`` and ``tile``), ``next_hour`` (the same shape, one new step), ``table``
(a tile table), ``root`` (a folder on a Volume for a PMTiles series) and ``folder`` (one for a folder series).
"""

SETUP = """# The tiles of every step: one row per tile, with the step's time in the column `t`
# frames: t TIMESTAMP, z INT, x INT, y INT, tile BINARY
table = "main.geo.msl_hourly"
# The session SQL functions, once per session (Spark 4.1 or later; Serverless: use the Unity Catalog function)
from databricks.labs.gbx import register
register(spark)
# Where a PMTiles series and a folder series are written: folders on a Volume
root = "/Volumes/main/geo/exports/msl_hourly"
folder = "/Volumes/main/geo/exports/msl_hourly_xyz"
"""

# What a PMTiles series holds on disk, and what a folder series holds
pmtiles_layout = """msl_hourly/
  series.json
  20260601T00Z.pmtiles
  20260601T01Z.pmtiles
  20260601T02Z.pmtiles
  ...
"""

folder_layout = """msl_hourly_xyz/
  tilejson.json
  20260601T00Z/
    tilejson.json
    .gbx-xyz.json
    2/0/0.png
    2/0/1.png
    ...
  20260601T01Z/
    ...
"""


def write_hourly_table(spark, frames, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    # One write holds every hour. The column `t` joins the tile key, and the table records its steps.
    gbx_tiles_write(frames, table, time_col="t")
    props = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    for p in props:
        if p["key"].startswith("gbx.tiles.time_"):
            print(p["key"], "=", p["value"])
    return props


write_hourly_table_output = """gbx.tiles.time_col = t
gbx.tiles.time_kind = utc
gbx.tiles.time_max = 2026-06-01T05:00:00Z
gbx.tiles.time_min = 2026-06-01T00:00:00Z
gbx.tiles.time_period = PT1H
gbx.tiles.time_period_source = inferred
gbx.tiles.time_steps = 6
gbx.tiles.time_unit = hour
"""


def export_series_pmtiles(spark, table, root):
    import json

    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    # time="all" writes one archive per hour and the root document series.json, in one job
    gbx_tiles_to_pmtiles(spark, table, root, time="all")
    with open(f"{root}/series.json") as fh:
        series = json.load(fh)
    print(json.dumps(series["time"], indent=2))
    return series


export_series_pmtiles_output = """{
  "values": [
    "2026-06-01T00:00:00Z",
    "2026-06-01T01:00:00Z",
    "2026-06-01T02:00:00Z",
    "2026-06-01T03:00:00Z",
    "2026-06-01T04:00:00Z",
    "2026-06-01T05:00:00Z"
  ],
  "tokens": [
    "20260601T00Z",
    "20260601T01Z",
    "20260601T02Z",
    "20260601T03Z",
    "20260601T04Z",
    "20260601T05Z"
  ],
  "default": "20260601T05Z",
  "period": "PT1H",
  "unit": "hour",
  "zone": "UTC"
}
"""


def append_latest_with_retain(spark, table, root, next_hour):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles, gbx_tiles_write

    # The new hour arrives: add it to the table, then add only that step to the series
    gbx_tiles_write(next_hour, table, mode="append", time_col="t")
    gbx_tiles_to_pmtiles(
        spark, table, root, time="latest", mode="append", retain="P3D"
    )
    return root


def retain_a_short_window(spark, table, root):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    # retain keeps the steps within three hours of the latest step, and deletes the others
    gbx_tiles_to_pmtiles(
        spark, table, root, time="latest", mode="append", retain="PT3H"
    )
    return root


def declare_the_period(spark, frames, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    # A scheduled job declares the period once. Every step then sits on it, whichever steps one export holds.
    gbx_tiles_write(frames, table, time_col="t", period="PT1H")
    return table


def export_series_folder_stac(spark, table, folder):
    import datetime as dt

    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder

    # A range of steps, both ends included. catalog="stac" adds collection.json and items.json.
    start = dt.datetime(2026, 6, 1, 1, tzinfo=dt.timezone.utc)
    end = dt.datetime(2026, 6, 1, 3, tzinfo=dt.timezone.utc)
    gbx_tiles_to_folder(spark, table, folder, time=(start, end), catalog="stac")
    return folder


def writer_series_direct(frames, root):
    from pyspark.sql import functions as F

    # The writer takes z, x, y, bytes and the time column. A series needs the period of its steps.
    (
        frames.select("z", "x", "y", F.col("tile").alias("bytes"), "t")
        .write.format("pmtiles_gbx")
        .mode("overwrite")
        .option("timeCol", "t")
        .option("period", "PT1H")
        .save(root)
    )
    return root


def time_token_sql(spark, table):
    # The same token the writer gave the step, computed in SQL (a TIMESTAMP is read as its UTC wall clock)
    tokens = spark.sql(
        f"""
        SELECT t, gbx_tiles_time_token(t, 'PT1H') AS token
        FROM (SELECT DISTINCT t FROM {table})
        ORDER BY t
        """
    )
    tokens.show(truncate=False)
    return tokens


time_token_sql_output = """+-------------------+------------+
|t                  |token       |
+-------------------+------------+
|2026-06-01 00:00:00|20260601T00Z|
|2026-06-01 01:00:00|20260601T01Z|
|2026-06-01 02:00:00|20260601T02Z|
|2026-06-01 03:00:00|20260601T03Z|
|2026-06-01 04:00:00|20260601T04Z|
|2026-06-01 05:00:00|20260601T05Z|
+-------------------+------------+
"""

LIST_STEPS_SQL = """-- Every step of a tile table with its token. On a SQL warehouse, call <catalog>.<schema>.gbx_tiles_time_token.
SELECT s.t, k.token
FROM (SELECT DISTINCT t FROM main.geo.msl_hourly) AS s,
     LATERAL (SELECT gbx_tiles_time_token(s.t, 'PT1H') AS token) AS k
ORDER BY s.t
"""


def list_steps_sql(spark, table):
    steps = spark.sql(LIST_STEPS_SQL.replace("main.geo.msl_hourly", table))
    return steps


def pyramid_per_step(spark, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_rst_xyzpyramid"])
    # `scenes` has one raster tile per day, in the column `tile`. A WHERE on `day` limits the steps rendered.
    frames = spark.sql(
        """
        SELECT s.day, p.z, p.x, p.y, p.bytes
        FROM scenes AS s, LATERAL gbx_rst_xyzpyramid(s.tile, 5, 6) AS p
        WHERE s.day BETWEEN DATE'2026-06-01' AND DATE'2026-06-03'
        """
    )
    gbx_tiles_write(frames, table, time_col="day", period="P1D")
    return table


def overviews_per_step(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_build_overviews

    # Build the coarser levels of every step down to zoom 0. A later call builds only the steps with no levels yet.
    gbx_tiles_build_overviews(spark, table, 0, time="all")
    state = spark.table(f"{table}__gbx_state")
    state.select("tileset", "time_text").orderBy("time_text").show(truncate=False)
    return state


def rebuild_after_a_restore(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_build_overviews

    # After RESTORE TABLE, or a hand DELETE of overview levels, the state table may still say the levels exist.
    # Rebuild every step: replace=True deletes the levels of the selected steps and builds them again.
    gbx_tiles_build_overviews(spark, table, 0, time="all", replace=True)
    return table


def geojson_tiles_folder(spark, table, folder):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder, gbx_tiles_write

    register(spark, only=["gbx_st_asgeojson_pyramid"])
    # `features` holds `geom` (WKB, EPSG:4326) and `attrs`, a struct with a TIMESTAMP field `observed`.
    # The time becomes an epoch-millisecond number in each feature's properties.
    tiles = spark.sql(
        "SELECT t.z, t.x, t.y, t.bytes "
        "FROM features, LATERAL gbx_st_asgeojson_pyramid(geom, attrs, 0, 3) AS t"
    )
    gbx_tiles_write(tiles, table)  # one row per feature and tile becomes one tile per (z, x, y)
    gbx_tiles_to_folder(spark, table, folder, tileCompression="gzip", catalog="tilejson")
    return folder


def mvt_time_attributes(spark):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_st_asmvt"])
    # `features` holds one tile's features: geom (WKB in tile coordinates), z, x, y, id and a TIMESTAMP t.
    # The fourth argument, to_json(attrs), keeps the time exact in any session time zone.
    return spark.sql(
        """
        SELECT z, x, y,
               gbx_st_asmvt(geom, struct(id, t AS time), 'pings',
                            to_json(struct(id, t AS time))) AS bytes
        FROM features
        GROUP BY z, x, y
        """
    )


VECTOR_LAYERS = """{
  "vector_layers": [
    {
      "id": "pings",
      "fields": {"id": "Number", "time": "Number"}
    }
  ]
}"""

NETCDF_SETUP = """# A NetCDF file with a CF time dimension, for example a forecast: nine steps, three hours apart
path = "/Volumes/main/geo/weather/forecast.nc"
"""


def netcdf_time_dim(spark, path):
    from pyspark.sql import functions as F

    from databricks.labs import gbx

    gbx.register(spark)
    # timeDim adds a TIMESTAMP column `time`: one tile per step, the step's instant in UTC
    df = (
        spark.read.format("netcdf_gbx")
        .option("variable", "t2m")
        .option("timeDim", "time")
        .option("bbox", "0,40,20,60")  # cut the grid to an area on read (this grid is 0-360)
        .option("bboxCrs", "EPSG:4326")
        .load(path)
    )
    df.select("time", F.col("tile.metadata")["sliceDims"].alias("slice")).orderBy(
        "time"
    ).show(truncate=False)
    return df


def zarr_tile_time(spark, cube):
    from pyspark.sql import functions as F

    from databricks.labs.gbx.zarr import gbx_zarr_read

    # A Zarr tile keeps its time label as ISO 8601 UTC text. Cast it to get a TIMESTAMP column.
    tiles = gbx_zarr_read(
        spark,
        cube,
        variables=["t2m"],
        sel={"time": ["2023-01-01T00:00", "2023-01-01T02:00"]},
        output="tiles",
    )
    return tiles.select(
        F.col("tile.metadata")["sliceCoord_time"].cast("timestamp").alias("time"),
        "tile",
    )


netcdf_time_dim_output = """+-------------------+------+
|time               |slice |
+-------------------+------+
|2024-11-11 00:00:00|time=0|
|2024-11-11 03:00:00|time=1|
|2024-11-11 06:00:00|time=2|
|2024-11-11 09:00:00|time=3|
|2024-11-11 12:00:00|time=4|
|2024-11-11 15:00:00|time=5|
|2024-11-11 18:00:00|time=6|
|2024-11-11 21:00:00|time=7|
|2024-11-12 00:00:00|time=8|
+-------------------+------+
"""

ARCO_ERA5_CUT = """from databricks.labs.gbx.sample import ArcoEra5Downloader

# Two days of hourly pressure and wind over the North Atlantic, as a Zarr store on a Volume
store = ArcoEra5Downloader().download(
    "/Volumes/main/geo/weather",
    variables=["mean_sea_level_pressure", "10m_u_component_of_wind", "10m_v_component_of_wind"],
    start="2024-10-07",
    end="2024-10-08",  # the whole day: the end is inclusive at the resolution of the text
    bbox=(-100.0, 10.0, -40.0, 50.0),  # west, south, east, north, in degrees (-180 to 180)
    name="atlantic_oct_2024",
)
# store is "/Volumes/main/geo/weather/atlantic_oct_2024.zarr"; read it with zarr_gbx or gbx_zarr_read
"""


def series_slider(root):
    from databricks.labs.gbx.vizx import plot_interactive, pmtiles_series_layer

    # The latest 24 steps of the series, one map with a slider and a play button
    layer = pmtiles_series_layer(root, max_steps=24)
    return plot_interactive(layer)


# --- clients ------------------------------------------------------------------------------------------------------

MAPLIBRE_PMTILES_SERIES = """import maplibregl from "maplibre-gl";
import { Protocol } from "pmtiles";

maplibregl.addProtocol("pmtiles", new Protocol().tile);

const root = "https://example.com/msl_hourly";
const series = await (await fetch(`${root}/series.json`)).json();
const map = new maplibregl.Map({ container: "map", style: baseStyle, center: [0, 20], zoom: 1 });

// Swap the source for a step: the archive is named by its token
function show(token) {
  const url = `pmtiles://${root}/${series.pmtiles.replace("{time}", token)}`;
  if (map.getLayer("msl")) map.removeLayer("msl");
  if (map.getSource("msl")) map.removeSource("msl");
  map.addSource("msl", { type: "raster", url });
  map.addLayer({ id: "msl", type: "raster", source: "msl" });
}

map.on("load", () => show(series.time.default));
// series.time.tokens lists every step, oldest first: drive a slider from it
"""

OPENLAYERS_FOLDER_SERIES = """import XYZ from "ol/source/XYZ";
import TileLayer from "ol/layer/Tile";

const root = "https://example.com/msl_hourly_xyz";
const tilejson = await (await fetch(`${root}/tilejson.json`)).json();
const template = (token) => `${root}/${tilejson.tiles[0].replace("{time}", token)}`;

const source = new XYZ({ url: template(tilejson.time.default) });
map.addLayer(new TileLayer({ source }));

// A step is a URL: set it and the layer loads that step's tiles
slider.addEventListener("input", () => source.setUrl(template(tilejson.time.tokens[slider.value])));
"""

OPENLAYERS_GEOJSON = """import VectorTileLayer from "ol/layer/VectorTile";
import VectorTileSource from "ol/source/VectorTile";
import GeoJSON from "ol/format/GeoJSON";

// OpenLayers reads GeoJSON tiles as they are. The tiles are in longitude and latitude.
const layer = new VectorTileLayer({
  source: new VectorTileSource({
    format: new GeoJSON({ dataProjection: "EPSG:4326", featureProjection: "EPSG:3857" }),
    url: "https://example.com/pings/{z}/{x}/{y}.geojson",
  }),
});
map.addLayer(layer);
"""

LEAFLET_GEOJSON = """// Leaflet has no GeoJSON tile layer. A grid layer fetches each tile and draws it.
const GeoJSONTiles = L.GridLayer.extend({
  initialize(url, options) {
    L.GridLayer.prototype.initialize.call(this, options);
    this._url = url;
    this._groups = {};
  },
  createTile(coords, done) {
    const tile = document.createElement("div");
    const url = this._url.replace("{z}", coords.z).replace("{x}", coords.x).replace("{y}", coords.y);
    const group = L.layerGroup().addTo(this._map);
    this._groups[`${coords.z}/${coords.x}/${coords.y}`] = group;
    fetch(url)
      .then((r) => (r.ok ? r.json() : { type: "FeatureCollection", features: [] }))
      .then((data) => { L.geoJSON(data).addTo(group); done(null, tile); })
      .catch((e) => done(e, tile));
    return tile;
  },
});
const layer = new GeoJSONTiles("https://example.com/pings/{z}/{x}/{y}.geojson", { maxNativeZoom: 3 });
layer.on("tileunload", (e) => {
  const key = `${e.coords.z}/${e.coords.x}/${e.coords.y}`;
  layer._groups[key]?.remove();
  delete layer._groups[key];
});
layer.addTo(map);
"""

MAPLIBRE_GEOJSON = """// MapLibre has no GeoJSON tile source. Fetch the tiles in view, merge them and set one GeoJSON source.
const url = "https://example.com/pings/{z}/{x}/{y}.geojson";
map.addSource("gj", { type: "geojson", data: { type: "FeatureCollection", features: [] } });
map.addLayer({ id: "gj", type: "circle", source: "gj" });

async function load() {
  const z = Math.min(3, Math.max(0, Math.floor(map.getZoom())));
  const b = map.getBounds();
  const n = 2 ** z;
  const x = (lon) => Math.floor(((lon + 180) / 360) * n);
  const y = (lat) => {
    const r = (lat * Math.PI) / 180;
    return Math.floor(((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2) * n);
  };
  const tiles = [];
  for (let i = Math.max(0, x(b.getWest())); i <= Math.min(n - 1, x(b.getEast())); i++) {
    for (let j = Math.max(0, y(b.getNorth())); j <= Math.min(n - 1, y(b.getSouth())); j++) {
      tiles.push(url.replace("{z}", z).replace("{x}", i).replace("{y}", j));
    }
  }
  const parts = await Promise.all(
    tiles.map((u) => fetch(u).then((r) => (r.ok ? r.json() : { features: [] })))
  );
  // A feature that crosses a tile edge is in each tile: keep one copy of each
  const seen = new Set();
  const features = parts.flatMap((p) => p.features).filter((f) => {
    const key = JSON.stringify(f);
    return seen.has(key) ? false : seen.add(key);
  });
  map.getSource("gj").setData({ type: "FeatureCollection", features });
}
map.on("moveend", load);
map.on("load", load);
"""

MAPLIBRE_TIME_FILTER = """// The time property is epoch milliseconds, so a filter compares numbers
const from = Date.UTC(2026, 5, 1, 6);
const to = Date.UTC(2026, 5, 1, 12);
map.setFilter("pings", ["all", [">=", ["get", "time"], from], ["<", ["get", "time"], to]]);
"""

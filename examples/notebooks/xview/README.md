# Clipping - xView — Per-Object Raster Clipping with GeoBrix

An end-to-end example showing how to load high-resolution aerial GeoTIFFs from the [xView Detection Challenge](https://challenge.xviewdataset.org/) dataset into Lakehouse tables and clip rasters to labeled objects in the accompanying GeoJSON, using GeoBrix RasterX together with Databricks built-in Spatial SQL functions.

The single notebook moves from raw xView TGZ archives → a raster table loaded by the built-in `gtiff` reader → GeoJSON-derived object table (EWKT with SRID) → per-object clipped tiles, written back to a Unity Catalog Volume as individual TIFs by the built-in `gtiff` writer.

![xView — clip aerial rasters to labeled objects](../../../resources/images/diagrams/xview/xview-clipping.png)

> **Runs on Serverless by default.** The notebook uses the `rasterx` Python API plus the `geobrix` env6 wheel — so it runs on Serverless with no JAR. The same code runs on a dedicated cluster; add the GeoBrix JAR beside the env wheel as a cluster library, or use the GeoBrix [DCS image](https://databrickslabs.github.io/geobrix/docs/installation/dcs). See [Choose an install path](https://databrickslabs.github.io/geobrix/docs/installation#choose-an-install-path). Either way the preview cells render with the [VizX](https://databrickslabs.github.io/geobrix/docs/api/vizx) helpers (`plot_raster` / `plot_file`), pulled in via the `geobrix[vizx]` extra. See [Surfaces and levels](https://databrickslabs.github.io/geobrix/docs/api/execution-tiers).

---

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 6 Python helpers.
- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 2 functions.
- [Read and write raster file formats: GeoTIFF, COG, NetCDF, EXIF and LiDAR](https://databrickslabs.github.io/geobrix/docs/readers/overview): 1 format.
- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 1 function.
- [Raster statistics, sampling and zonal statistics](https://databrickslabs.github.io/geobrix/docs/api/raster-sampling): 1 function.

### Functions called

4 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_boundingbox`, `gbx_rst_clip`, `gbx_rst_srid`, `gbx_rst_summary`

Python helpers: `vizx.as_gdf`, `vizx.plot_file`, `vizx.plot_interactive`, `vizx.plot_raster`, `vizx.raster_layer`, `vizx.vector_layer`.

### Formats

[`gtiff_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geotiff)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog

### How to run

1. Import `Clipping - xView.ipynb` into a Databricks workspace.
2. Set `catalog_name` and `schema_name` at the top, and create the Volume `data`.
3. Paste your xView download links into the `train_url` and `labels_url` cells.
4. Run all cells.

Tested with GeoBrix 0.6.0.
<!-- END GENERATED what-this-shows -->

## Files

| File | Purpose |
|---|---|
| `Clipping - xView.ipynb` | The full pipeline. Sets up the catalog / schema / Volume, downloads + extracts the xView training TGZ and label GeoJSON to `/Volumes/<cat>/<schema>/data/`, loads rasters with the `gtiff` reader (one whole-image tile per `.tif`), builds an object table from `xView_train.geojson` via `st_geomfromgeojson` + `st_asewkt`, joins objects to their source tiles, applies `rst_clip(tile, wkt_clip, True)` with EWKT-encoded polygons, and writes the clipped rasters back to the Volume with the `gtiff` writer as `<index_right>_<type_id>_<feature_id>.tif`. |

---

## Prerequisites

- **Databricks Runtime 17.3 LTS / 18 LTS, or Serverless** (Scala 2.13 / Spark 4 / Python 3.12). The default runs at the Python level on Serverless. The JVM level needs a dedicated cluster. Install the env wheel and the GeoBrix JAR as cluster libraries, or use the GeoBrix DCS image on DBR 19.
- **GeoBrix** (version 0.6.0). The setup cell `%pip`-installs the `geobrix[vizx]` env6 wheel: the wheel brings the Python API (`databricks.labs.gbx.rasterx`) and its dependencies, and `[vizx]` brings the [VizX](https://databrickslabs.github.io/geobrix/docs/api/vizx) preview helpers (`plot_raster` / `plot_file`) used for the in-notebook previews. To use the JVM engine too, run on a dedicated cluster with the JAR installed (see [Choose an install path](https://databrickslabs.github.io/geobrix/docs/installation#choose-an-install-path)).
- **Unity Catalog**: set `catalog_name` / `schema_name` at the top of the notebook. A Volume named `data` must already exist under `<catalog>/<schema>`; the notebook will create the schema but not the Volume.
- **xView account**: you need a free account at [challenge.xviewdataset.org](https://challenge.xviewdataset.org/) to obtain session-based download links for `xView_train.tgz` (training imagery) and the labels archive. Paste those URLs into the `train_url` / `labels_url` cells before running the download step.
- **Compute sizing**: xView training tiles are ~3000×3000 RGB GeoTIFFs. On a dedicated cluster, memory/disk-optimized variants (e.g. `r6id.*`, `m5d.*`) are recommended for the raster-processing step.

---

## Pipeline

```
xView train TGZ + xView_train.geojson  (session-signed downloads)
          │
          ▼  download_extract → /Volumes/<cat>/<schema>/data/{train_images, train_labels}
gtiff reader over train_images/*.tif  (one whole-image tile per file)
          │
          ▼  + rst_boundingbox + rst_srid                 →  xview_raster
GeoJSON objects (features)
          │
          ▼  st_geomfromgeojson → st_asewkt (SRID=4326)   →  xview_object
Join objects to rasters on image_file (basename)
          │
          ▼  rst_clip(tile, wkt_clip, True)                →  xview_object_clip
gtiff writer (nameCol)
          │
          ▼  /Volumes/<cat>/<schema>/data/clip/<index_right>_<type_id>_<feature_id>.tif
```

---

## Key GeoBrix / Databricks functions shown

- **GeoBrix RasterX** (`rx.rst_*`): `rst_boundingbox`, `rst_srid`, `rst_summary`, `rst_clip` (with EWKT input).
- **Databricks built-in ST** (`DBF.*`): `st_geomfromgeojson`, `st_asewkt` — used to emit each feature's polygon as `SRID=4326;POLYGON(...)` so that the SRID travels with the WKT into `rst_clip`.
- **Readers**: the GeoBrix `gtiff` reader (`format("gtiff_gbx")`) loads each `.tif` straight into a `tile` column — the default `sizeInMB=-1` means no windowed split, i.e. one whole-image tile per file, so every label clips against the single tile that contains it; `json` (multiline) reads the xView labels GeoJSON. Readers/writers are installed by `register(spark)`.
- **Writers**: the GeoBrix `gtiff` writer (`format("gtiff_gbx")`) materializes clipped TIFs as individual files on the Volume; `nameCol` points at the `source` column for deterministic `<index_right>_<type_id>_<feature_id>.tif` names.

---

## Gotchas

- **xView is session-signed**: download links from `challenge.xviewdataset.org` are time-limited. If `download_extract` hangs or returns tiny files, regenerate your links and re-run — the helper cleans `/tmp` on each run, so it is safe to retry.
- **Pass `[E]WKT` strings or `[E]WKB` bytes — not native geometry columns**: `rst_clip` expects a `String`/`Binary` column. Do **not** pass `st_geomfromtext(...)` / `st_geomfromwkb(...)` / DBR geometry or geography types directly. Serialize with `st_asewkt` (preferred — carries SRID) or `st_aswkb` / `st_asewkb` first.
- **Prefer EWKT/EWKB for `rst_clip` (SRID handling)**: **EWKT/EWKB is the recommended input** because the SRID travels with the geometry, so `rst_clip` reprojects the cutline to the raster CRS automatically when they differ. Plain **WKT**/**WKB** (no SRID) is assumed to already be in the raster's CRS and is **not reprojected** — silently wrong if it isn't. xView imagery is EPSG:4326, and `st_asewkt(st_geomfromgeojson(...))` emits `SRID=4326;...`, so the two match for this dataset — but EWKT keeps the pipeline correct when sources differ.
- **`gtiff` writer enforces an exact `(source, tile)` schema**: to control output filenames, set `nameCol` and put the desired basename in `source` (the writer emits `<source>.tif`). Drop any extra columns down to exactly `source` + `tile` before `.save(...)` — extras or a missing column both fail.
- **Filter before clipping for demo runs**: `xview_object` contains hundreds of thousands of features across 60+ classes. The notebook filters to `type_name = 'Yacht'` (type_id=50) before the join + clip so the demo finishes quickly. Remove the filter for a full materialization.
- **Class label dictionary is inline**: `xv_type_dict` is copied from the [xView baseline repo](https://github.com/DIUx-xView/xView1_baseline/blob/master/xview_class_labels.txt); update it if xView publishes new classes.

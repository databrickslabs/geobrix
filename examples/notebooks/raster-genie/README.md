# raster-genie — Raster in Genie and SQL warehouses

A notebook series that lands master Cloud Optimized GeoTIFFs in **FILE** columns, queries them with the `gbx_rst_*` functions in plain SQL, and then asks a **Genie Agent** the same questions in plain English, using [GeoBrix](https://databrickslabs.github.io/geobrix/) on Databricks.

The first notebook is a vertical slice on one event: the **2024 Smokehouse Creek fire** in the Texas Panhandle. It answers *how much land burned, how severe was it, and how many people live there* from Sentinel-2 and WorldPop rasters.

> **Runs on Serverless by default.** `config_nb` installs the `geobrix[stac,vizx,databricks]` env6 wheel, so the notebook runs on Serverless environment 6 with no JAR. The `gbx_rst_*` functions run in the session; the same calls run in Unity Catalog once the GeoBrix UC functions are installed (see [Query FILE columns from Unity Catalog](https://databrickslabs.github.io/geobrix/docs/readers/file#query-file-columns-from-unity-catalog)).

> **Data sources.** Sentinel-2 L2A from Microsoft Planetary Computer (`StacClient`), the incident perimeter from NIFC WFIGS (`FirePerimeterDownloader`), population from WorldPop (`WorldPopDownloader`), and county and state boundaries from the US Census TIGER cartographic files. All are fetched over HTTPS, online only.

![Raster is ready for Genie and SQL warehouses: sources, master COGs, the FILE table, GeoBrix Unity Catalog functions and the Genie Agent.](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/raster-genie/raster-genie-architecture-light.gif)

`genie/seed_agent.py` creates two Genie Agents for the example. The live agent answers from the seven tables (`rasters`, `aois`, `s2_scene_assets`, `coverage`, `wells`, `population_bg` and `index_summary`) and composes the GeoBrix Unity Catalog raster functions itself, starting from `gbx_rst_fromfile` on the `rasters` FILE table. The precomputed agent also reads `burn_severity_summary`. On a SQL warehouse of Databricks SQL 2026.49 or later the Unity Catalog function `gbx_rst_fromfile` is refused, so the live agent's raster reads need a SQL warehouse pinned to Databricks SQL 2026.48 and the precomputed agent answers otherwise; see [Known limitations in 0.6.1](https://databrickslabs.github.io/geobrix/docs/release-notes/0-6-1/changes#pin-warehouse).

---

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 7 functions, 1 Python helper.
- [GeoBrix on SQL warehouses and Genie: Unity Catalog functions and raster in Genie](https://databrickslabs.github.io/geobrix/docs/api/uc-functions): 7 Python helpers.
- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 5 Python helpers.
- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 4 functions.
- [Raster statistics, sampling and zonal statistics](https://databrickslabs.github.io/geobrix/docs/api/raster-sampling): 3 functions.
- [Spectral indices and terrain analysis from rasters (NDVI, slope, hillshade, viewshed)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 3 functions.
- [Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON](https://databrickslabs.github.io/geobrix/docs/readers/vector): 1 format.
- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 1 Python helper.

### Functions called

17 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_align_to`, `gbx_rst_avg`, `gbx_rst_boundingbox`, `gbx_rst_combineavg`, `gbx_rst_fromfile`, `gbx_rst_height`, `gbx_rst_histogram`, `gbx_rst_mapalgebra`, `gbx_rst_merge`, `gbx_rst_nbr`, `gbx_rst_ndvi`, `gbx_rst_pixelcount`, `gbx_rst_pixelheight`, `gbx_rst_pixelwidth`, `gbx_rst_savi`, `gbx_rst_srid`, `gbx_rst_width`

Offered to the Genie agent: `gbx_rst_aspect`, `gbx_rst_clip`, `gbx_rst_hillshade`, `gbx_rst_land_cover`, `gbx_rst_ndwi`, `gbx_rst_slope`, `gbx_rst_tpi`, `gbx_rst_tri`.

Python helpers: `genie.agent.ask`, `genie.ask`, `genie.space.apply_space`, `genie.space.build_serialized_space`, `rasterx.helpers.prepare_cogs`, `sample.FirePerimeterDownloader`, `sample.WorldPopDownloader`, `sample.dem.DemDownloader`, `sample.wells.WellsDownloader`, `stac.StacClient`, `uc.ddl.quote_ident`, `uc.ddl.quote_str`, `uc.genie_surface.genie_surface`, `vizx.plot_tile`.

### Formats

[`shapefile_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/shapefile)

### Compute and products

- Compute: Serverless environment 6, with no JAR; notebooks 05 and 06 also need a SQL warehouse.
- Products: Unity Catalog, Genie, SQL warehouses, Lakeflow Declarative Pipelines, Databricks Asset Bundles

### How to run

1. Import the notebooks into a Databricks workspace.
2. Check `catalog_name` and `schema_name` in `config_nb`.
3. Run notebooks 01 to 06 in order.
4. To run the whole flow as one job, deploy the Lakeflow bundle in `lakeflow/`.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Notebooks at a glance

### 01 — Smokehouse Creek

- **FILE + COG** — each Sentinel-2 scene becomes one seven-band master COG (`stack_scene`: 512-pixel blocks, average overviews 2/4/8/16, GeoBrix compression, nodata 0). The scene is cloud-masked once, when the COG is written: SCL classes 0, 1, 3, 8, 9, 10, 11 become nodata in the reflectance bands at 10 m, so no query needs an SCL mask. SCL stays as band 7, valid at full resolution only, registered in the `rasters` table by a `FILE EXTERNAL` column. Nothing is copied.
- **Windowed reads** — `gbx_rst_fromfile(file, 'GTiff', <perimeter>, 'EPSG:4326', <resolution>)` fetches only the COG blocks the perimeter needs, at a suitable overview.
- **Burn severity in SQL** — the notebook first sizes the perimeter's window against the 64 MiB a Unity Catalog function can return and picks the overview to read. `gbx_rst_nbr`, `gbx_rst_mapalgebra` (dNBR, and each tile's offset from an unburned ring), `gbx_rst_merge`, `gbx_rst_align_to`, `gbx_rst_combineavg` and `gbx_rst_histogram` turn a pre-fire and a post-fire scene of each tile (same relative orbit where possible) into dNBR severity classes (Key & Benson, 2006; USGS) and an area per class. Where tiles overlap, the mosaic takes the mean of their dNBR, and the notebook prints the difference against the last-tile-wins rule. WorldPop gives the people inside the perimeter.
- **Map and Genie** — the severity classes over an Esri basemap, then the same question asked of two Genie Agents in Agent mode, with the SQL each wrote and the time each took: the **live** agent writes the whole GeoBrix chain from the COGs, following the method its instructions teach; the **precomputed** agent reads the saved `burn_severity_summary` table for severity and writes the rest the same way.


### 04 to 06 — Map, agent and extras (GeoBrix 0.6.1 or newer)

- **Coverage map** (04) — the `coverage` view per product, tier and area, and a static map of the Standard and Enhanced footprints over an Esri basemap.
- **Genie Agent** (05) — `gbx.uc.genie_surface` writes seven table functions over `rasters`; the notebook seeds the live and the precomputed agent and asks the live agent the headline questions with the SQL and time of each answer.
- **Extras** (06) — `burn_severity` and `coverage_for` as `LANGUAGE SQL` functions assembled from GeoBrix, and the precomputed agent's speed-up on the severity question.

---

## Files

| File | Purpose |
|---|---|
| `config_nb.ipynb` | Shared setup (`%run ./config_nb`). Installs the env6 wheel with extras, registers the functions with `gbx.register(spark)`, holds the USER SETTINGS (`catalog_name`, `schema_name`, the fire, the pre and post windows, `MAX_CLOUD`, `MAX_NODATA`, `BURN_RES_M`, `GENIE_SPACE_ID`, `GENIE_SPACE_ID_PRECOMPUTED`), creates the schema, the `data` Volume and its directory tree, and defines `finalize_delta`. |
| `01_smokehouse_creek.ipynb` | The Smokehouse Creek slice: `aois`, Sentinel-2 master COGs, WorldPop, the `rasters` FILE table, the `coverage` view, the burn severity query, a map and the Genie Agent. |
| `02_statewide_standard.ipynb` | The Standard tier for all of Texas, one quarter at a time (`QUARTERS` in `config_nb`): the clearest Sentinel-2 scene of each MGRS tile and quarter as a raw-band master COG (no cloud mask), a 30 m 3DEP elevation model and ESA WorldCover land cover. New `rasters` rows (`tier = 'standard'`) and the `downloads` ledger table; a re-run skips every file already held. Run it after notebook 01. |
| `03_focus_enhanced.ipynb` | The Enhanced tier for the focus areas in `FOCUS_AREAS` (Permian Basin, Texas High Plains, Texas Hill Country). Per focus area, the clearest Sentinel-2 scene of each MGRS tile in each month of `ENHANCED_YEARS` (`ENHANCED_CADENCE = "all"` takes every clear scene instead), cloud-masked and windowed to the area, plus 10 m 3DEP elevation: new `rasters` rows (`tier = 'enhanced'`). It also writes `wells` (the University Lands WellSHL layer), `population_bg` (census block groups of the counties that meet a focus area) and `index_summary` (per scene, the mean and the 10th and 90th percentiles of NDVI, SAVI and NBR, read at `MAP_RES_M`; percentiles are exact to 0.01), and merges the focus areas and every Texas county into `aois`. A re-run skips held scenes and adds no second row. Run it after notebook 02. |
| `04_catalog_and_coverage_map.ipynb` | What the series holds and where. Prints the `coverage` view per product, tier and area, and draws a static map of Texas over an Esri basemap: Standard Sentinel-2 footprints in grey, Enhanced footprints in colour, the focus areas dashed and the fire perimeter in red. It writes nothing. Run it after notebook 03. |
| `05_genie_agent.ipynb` | The Genie Agent. Generates the seven `raster_*` surface functions with `gbx.uc.genie_surface` (`reflectance_scale=10000.0`), seeds the live and the precomputed agent with the functions of `genie/seed_agent.py` (`SEED_AGENTS`, `WAREHOUSE_ID` in the first cell), warms the live agent with `run_questions.PREWARM`, then asks it the headline questions Q1 to Q4 and prints each answer, the first SQL statement it ran and its time. It prints only the end of each space id. Needs the GeoBrix UC functions installed in the `geobrix_uc` schema. Run it after notebook 03. |
| `06_extras.ipynb` | Two `LANGUAGE SQL` table functions built from GeoBrix in the data schema: `burn_severity(fire_aoi, resolution)`, the notebook 01 severity chain, and `coverage_for(aoi)`, the rows of the `coverage` view for one area. It creates them, calls them, compares `burn_severity` with the saved `burn_severity_summary`, and times one severity question on the live and the precomputed agent. Needs the GeoBrix UC functions and, for the timing, both agents. |
| [`genie/agent_spec.py`](genie/agent_spec.py) | The two Genie Agents (live and precomputed): their tables, attached GeoBrix functions, instruction text and example SQL. |
| [`genie/seed_agent.py`](genie/seed_agent.py) | Creates or updates a Genie space from `agent_spec` and prints its id: `python genie/seed_agent.py --profile <name> --warehouse-id <id> --variant live\|precomputed [--space-id <id>]`. |
| [`genie/run_questions.py`](genie/run_questions.py) | Asks one or both agents (`--space live\|precomputed\|both`) plain-language questions in Agent mode, `--runs` times each, and writes a row per run (answer, SQL, seconds, correct) to `evidence.json`. Ids come from `--live-id`, `--precomputed-id`, `--warehouse-id` or the environment (`GENIE_SPACE_ID`, `GENIE_SPACE_ID_PRECOMPUTED`, `GENIE_WAREHOUSE_ID`). `--questions Q3,Q1,Q5n,Q2,Q4` picks the questions (default: all five on each space). The agent's SQL is re-run on the warehouse and its rows are judged; `--no-rerun` judges the answer text alone. It judges against `genie/truths.json` and refuses to run, with a Fix, when that file is missing or was written for another gate version. Q5n has no example in the agent: it asks for Hutchinson County's mean burn severity and acres at moderate-low or worse, and the row records whether the SQL differs from every example (`novel`) and how close it is (`similarity`). `--rejudge EVIDENCE_JSON --out FILE` judges a saved evidence file again with the current gates, without asking Genie; a Q1 or Q4 answer with no re-run rows is `unverified`, not correct. |
| [`genie/truths.py`](genie/truths.py) | Computes the ground truths the evidence is judged against and writes `genie/truths.json`: rasterio and numpy on the master COGs (the same overview the agents read) for the fire, Hutchinson County, the Lubbock County cropland and the Permian wells, and direct SQL for the `coverage` rows. It runs as one `spark_python_task` on a classic job cluster that mounts the Volumes, through the notebook runner's `--python-task` with `--new-cluster` (Serverless does not run it): `bash scripts/commands/gbx-test-notebooks-serverless.sh --python-task examples/notebooks/raster-genie/genie/truths.py --python-args "--out,/Volumes/<catalog>/<schema>/<volume>/truths.json" --new-cluster <runtime> --wheel <env wheel on a Volume> --profile <name>`. It prints the JSON between two marker lines, and `WARNING:` lines for a thin truth; `--extract RUN_LOG --out genie/truths.json` writes the file from a saved log. Run it again after any notebook run that changes the data. |
| [`lakeflow/land/scenes.py`](lakeflow/land/scenes.py) | `stack_scene`: per-band Sentinel-2 files in, one master COG out. Tested in `lakeflow/tests/`. |

Tables in `geospatial_catalog.raster_genie`: `aois` (the perimeter, the counties it touches and the Texas outline), `s2_scene_assets` (the Sentinel-2 scenes chosen), `rasters` (one row per master COG, with a `FILE EXTERNAL` column), the `coverage` view, and `burn_severity_summary`. Notebook 02 adds `downloads` (the ledger of the master COGs it holds) and the Standard rows of `rasters`. Notebook 03 adds `wells`, `population_bg` and `index_summary`, the focus areas and counties in `aois`, and the Enhanced rows of `rasters`. The population row of `coverage` shows a low valid percent (below 1% for the fire area): WorldPop's constrained grid is nodata wherever nobody lives, so most pixels of a rural window hold no value.

---

## Prerequisites

- **Serverless environment 6** (or Databricks Runtime 19), Python 3.12. The series needs no JAR.
- **GeoBrix.** Notebooks 01 to 03 run on GeoBrix 0.6.0. Notebooks 04 to 06 and the Lakeflow bundle need GeoBrix 0.6.1 or newer: notebook 05 and the bundle use `gbx.uc.genie_surface`, which is new in 0.6.1. `config_nb` installs the env6 wheel from a GitHub release. For other installs, see [Installation](https://databrickslabs.github.io/geobrix/docs/installation).
- **The GeoBrix UC functions installed** in your catalog, if you want to query the `rasters` table from a SQL warehouse or Genie. The notebook itself calls the session functions.
- **Unity Catalog.** `config_nb` creates the schema and a Volume named `data` under it (`CREATE ... IF NOT EXISTS`), so you need `CREATE SCHEMA` and `CREATE VOLUME` on the catalog. Edit `catalog_name` and `schema_name` to change them.
- **The whole folder.** Open the series from a Git folder, or copy the `lakeflow/` folder next to the notebooks, so that `lakeflow/land/scenes.py` sits beside notebook 01: it imports `stack_scene` from `./lakeflow` and stops with a Fix if the file is missing.
- **Genie spaces (last step only).** Create them with `genie/seed_agent.py` (`--variant live`, and `--variant precomputed` for the second), then paste the ids it prints into `GENIE_SPACE_ID` and `GENIE_SPACE_ID_PRECOMPUTED` in `config_nb`; until `GENIE_SPACE_ID` is set the Genie step prints a message and skips, and the precomputed agent is skipped while its id is empty. The spaces need the GeoBrix UC functions installed in `geospatial_catalog.geobrix_uc` and a SQL warehouse.
- **Network access.** Planetary Computer, NIFC, WorldPop and Census are all fetched over HTTPS.

---

## Run order

Run notebooks 01 to 06 in order, then the bundle if you want it.

1. Open `config_nb.ipynb`, check `catalog_name` / `schema_name`, and (optionally) set `GENIE_SPACE_ID` and `GENIE_SPACE_ID_PRECOMPUTED`.
2. Run `01_smokehouse_creek.ipynb` top to bottom. It starts with `%run ./config_nb`.
3. Run `02_statewide_standard.ipynb` to add the Standard tier for Texas. Set `QUARTERS` in `config_nb` (for example `("Q1",)`) to land one quarter first. A re-run skips the scenes listed in the `downloads` table and never repeats an `asset_id` in `rasters`. If you re-run notebook 01 and it rebuilds `rasters`, run notebook 02 again: it lands the Standard rows again from the files it already holds.
4. Run `03_focus_enhanced.ipynb` to add the Enhanced tier for the focus areas. `ENHANCED_YEARS` and `ENHANCED_CADENCE` in `config_nb` set which scenes. `STACK_THREADS` (default 4) sets how many scenes the driver stacks at once: the workers download, and the driver stacks, because a full 10 m tile is too big for a worker task. A re-run skips the scenes held in `downloads` and the scenes already in `index_summary`. A re-run rebuilds `population_bg` only when it lacks a county that meets a focus area, for example after you change `FOCUS_AREAS`.
5. Run `04_catalog_and_coverage_map.ipynb` for the coverage table and the map. It only reads.
6. Run `05_genie_agent.ipynb` to generate the surface functions, seed the two agents and ask the headline questions. It needs the GeoBrix UC functions in the `geobrix_uc` schema and a SQL warehouse. Set `WAREHOUSE_ID` in its first cell to the id of your SQL warehouse, or leave it empty to use one you created. The notebook prints the warehouse name. Open the series from a Git folder so that `genie/` sits beside it.
7. Run `06_extras.ipynb` to create `burn_severity` and `coverage_for` and to time the two agents.
8. Optional: deploy the Lakeflow bundle in `lakeflow/` to run the whole flow as one job. Set `raw_dir` to the notebook Volume folder so that land adopts the master COGs the notebooks staged. It needs GeoBrix 0.6.1 or newer. See `lakeflow/README.md`.

The first run downloads the national WorldPop file once (about 0.5 GB) and the Sentinel-2 windows (a few GB). Every step is guarded: files already on the Volume are not downloaded again and existing tables are not rewritten. A master COG without the current `GBX_STACK_VERSION` tag (written by an older `stack_scene`) is rebuilt, so master COGs written before the tag existed are rebuilt on the next full run. Set `FORCE_REBUILD = True` in the cell right after `%run ./config_nb` to rebuild everything.

Rebuilt master COGs cascade: when any master COG is written in a run, the `rasters` table (the FILE size and checksum of each COG) is rewritten from the new files, the `coverage` view follows it, and `burn_severity_summary` is dropped and rebuilt by the burn step. The notebook stamps `gbx.stack_version` as a table property on `rasters`, so a table written for an older stack version is rewritten on the next run too. The cell that rebuilds the COGs prints which COGs were written.

### Asking the agents

After a run, seed the two spaces (`genie/seed_agent.py`, once per variant) and ask them the headline questions. Run both scripts with the same catalog and schema you set in `config_nb`: pass `--catalog` and `--schema`, and `--uc-schema` for the schema of the GeoBrix UC functions (defaults `geospatial_catalog`, `raster_genie`, `geobrix_uc`).

```bash
uv run --no-project --python <python with geobrix installed> --with databricks-sdk==0.157.0 \
  python examples/notebooks/raster-genie/genie/run_questions.py --profile <name> --space both \
  --live-id <id> --precomputed-id <id> --warehouse-id <id> --runs 3
```

`run_questions.py` and `seed_agent.py` need `databricks-sdk` besides GeoBrix (`genie.ask` comes from the GeoBrix package): the `uv run --with databricks-sdk==0.157.0` form adds it to a Python that has GeoBrix installed without touching that environment. With both packages already installed, plain `python examples/notebooks/raster-genie/genie/run_questions.py ...` works.

Run it after the notebook, not during it: the notebook rewrites the tables the agents read. Every question is judged against truth values in `genie/truths.json`, which `genie/truths.py` computes from the master COGs and the tables without the agents' SQL (rasterio and numpy for the pixels, direct SQL for the `coverage` rows); a different perimeter or scene pick needs a fresh file, and `run_questions.py` refuses to judge without a current one.

- **Q3** (the fire's burned land, severity and people): the five severity classes, the low-or-worse acres and the people inside the perimeter.
- **Q1** (the coverage of Hutchinson County): the `coverage` rows of the county (product, tier, resolution, dates, assets), read from the view, so the Standard tier of notebook 02 is judged once it is landed.
- **Q5n** is a question no example answers. The agent applies the method its instructions teach (dNBR, the per-tile ring offset, the USGS classes) to a new area and a new aggregate: mean dNBR within 0.002 and acres at moderate-low or worse within 2% of the numpy computation. It does not invent the method, and the evidence records how close its SQL is to the examples. As in the notebook, where Sentinel-2 tiles overlap the mosaic takes the mean of their dNBR (`gbx_rst_combineavg`); the notebook prints the difference against the last-tile-wins rule.
- **Q2** (the cropland of Lubbock County, 2024 against 2023): the mean NDVI of the cropland pixels (WorldCover class 40, read at the overview the agent's example reads) of each May to September scene, averaged per season; both seasons within 0.01 and the direction of the change right.
- **Q4** (Permian wells near new bare ground on steep terrain): the wells the agent lists against the numpy computation over the 200 most recently spudded wells (a Jaccard index of at least 0.9 against the top 50, both lists in the evidence row). The truth also records how many wells had no pixel in their 100 m buffer (dropped) and the share flagged.

---

## Tests

`stack_scene` has unit tests that write real small rasters and check the COG layout (blocks, overviews, compression, nodata, no mask band, band descriptions, resampling, the `GBX_STACK_VERSION` tag). `agent_spec` has tests for its function names, instruction count and example SQL:

```bash
bash scripts/commands/gbx-test-python.sh --path examples/notebooks/raster-genie/lakeflow/tests
```

---

## Learn more

- [Raster functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): `rst_fromfile`, `rst_nbr`, `rst_mapalgebra`, `rst_merge`, `rst_histogram`
- [File reader](https://databrickslabs.github.io/geobrix/docs/readers/file): FILE columns and querying them from Unity Catalog
- [STAC client](https://databrickslabs.github.io/geobrix/docs/api/stac): search and windowed download
- [COG writer](https://databrickslabs.github.io/geobrix/docs/writers/cog) and [Large rasters](https://databrickslabs.github.io/geobrix/docs/api/large-rasters): master COG preparation

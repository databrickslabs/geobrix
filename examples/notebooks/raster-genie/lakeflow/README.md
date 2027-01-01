# raster-genie — Lakeflow job and pipeline (SDP)

A [Lakeflow job](https://docs.databricks.com/aws/en/jobs/) with a [Lakeflow Declarative Pipeline](https://docs.databricks.com/aws/en/dlt/) (SDP), built as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/). It runs the [raster-genie notebook series](../README.md) at the GeoBrix Python level over Serverless compute, with no JAR.

> The staged wheel (`gbx_wheel`) must be the `+env6` wheel, for example `geobrix-0.6.1+env6-py3-none-any.whl`, and it must hold `gbx.uc.genie_surface`. Lakeflow pipelines run DBR 19 on the `PREVIEW` channel. The pipeline installs `[vizx,stac]` from that wheel, and the job tasks add `[databricks]` for the SDK. To fall back to the `CURRENT` channel (DBR 18), set `pipeline_channel=CURRENT`, point `gbx_wheel` at the `+env5` wheel and set the job `environment_version` to 5. The wheel and the runtime must agree: the other family's wheel refuses to import.

This is the scheduled counterpart to the notebook series. It stages the same Sentinel-2, elevation, land-cover and population data for Texas, lands every master COG in a `rasters` table with a FILE column, builds the catalog tables over it, and seeds two Genie Agents.

## How it works

The job `raster_genie_lf_job` runs four tasks in order: `land`, `pipeline`, `genie`, `validate`.

1. **land** stages the inputs to a Volume and records every master COG in the `downloads` table. It writes the reference files the pipeline reads (counties, the state outline, the fire perimeter, wells and block groups). It then lands each master COG as a row of `rasters`, with `gbx_file_write`, merged by `asset_id`. It also writes `s2_scene_assets`, the scenes chosen for the fire.
2. **pipeline** runs the SDP: five materialized views. `aois`, `wells` and `population_bg` read the files land staged. `coverage` joins the `rasters` footprints to `aois`. `index_summary` reads each Enhanced scene's FILE and keeps the mean and the 10th and 90th percentiles of NDVI, SAVI and NBR over each focus area. No view stores the FILE column.
3. **genie** writes the seven Genie surface functions over `rasters`. When `burn_severity_summary` is missing it creates the `burn_severity` function (notebook 06) and saves its answer as that table. It then seeds the live and the precomputed Genie Agent, and asks the live agent one cheap question of each function family, so the first timed answer is not a cold start. A warm-up question that fails prints a warning; the task fails only when every one fails.
4. **validate** checks that every table has rows, that `coverage` holds both tiers, that the index means are in range, that the seven functions and both agents exist, that the tables of the precomputed agent have rows, and that one surface call returns rows. It prints one table of PASS and FAIL lines.

The agents carry the schema in their titles, `Texas raster (live) - <schema>` and `Texas raster (precomputed) - <schema>`, so the bundle never replaces the notebook series' own agents.

## Prerequisites

- **Unity Catalog.** A catalog (default `geospatial_docs`). The `land` task creates the schema (default `raster_genie_lf`) and, when `raw_dir` is empty, a Volume named `data` in it.
- **The GeoBrix functions in Unity Catalog.** Install them in the `uc_schema` of the catalog (default `geobrix_uc`) with `gbx.uc.install`. The Genie Agents call them.
- **The wheel on a Volume.** Stage the `+env6` wheel with the steps on the [installation page](https://databrickslabs.github.io/geobrix/docs/installation), and set `gbx_wheel` to its path.
- **A SQL warehouse** for the Genie Agents: set `warehouse_id`, or leave it empty to take one of your own warehouses (a running one first). The task never takes another team's.
- **Network access.** The `land` task fetches Sentinel-2, elevation, land cover, population, wells and census files over HTTPS. Serverless has outbound access by default.

## Deploy and run

1. Stage the env6 wheel on a Unity Catalog Volume and set `gbx_wheel`.
2. Copy `databricks.override.yml.example` to `databricks.override.yml` (git-ignored). Fill in your CLI profile, catalog, wheel, `raw_dir` and `warehouse_id`.
3. Validate and deploy, then run the job. The schedule is paused.

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run raster_genie_lf_job
```

Or use the runner, which validates, plans, deploys, runs and checks the pipeline's tables:

```bash
gbx:test:sdp --bundle raster_genie_lf --profile <profile> --wheel <path to the env6 wheel> --warehouse-id <id> --timeout-min 600
```

A first run that stages from nothing takes hours: about 360 Standard scenes and several hundred Enhanced scenes. To reuse the files the notebook series staged, set `raw_dir` to its folder. Land then adopts every master COG that is already on the Volume and passes its checks, so it downloads nothing for them and only records and lands them. Only one deploy at a time may target a schema. The pipeline needs its schema to exist: land creates it, so on a fresh workspace where the pipeline deploys first, create it once with `CREATE SCHEMA <catalog>.<schema>`.

## Variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog`, `schema`, `volume` | `geospatial_docs`, `raster_genie_lf`, `data` | Where the tables and the staged files go |
| `raw_dir` | empty | The staged files; empty is `<volume>/raster-genie` |
| `uc_schema` | `geobrix_uc` | The schema of the GeoBrix Unity Catalog functions |
| `standard_year`, `quarters` | `2024`, `Q1,Q2,Q3,Q4` | The year and the quarters of the Standard tier |
| `standard_res_m` | `20` | The pixel size of a Standard scene: 20, or 10 for full resolution |
| `enhanced_years`, `enhanced_cadence` | `2023,2024`, `monthly` | The years of the Enhanced tier; `monthly` takes the clearest scene of each tile in each month, `all` takes every clear scene |
| `pipeline_channel`, `gbx_wheel` | `PREVIEW`, the env6 wheel | The Lakeflow channel and the wheel that matches it |
| `warehouse_id` | empty | The SQL warehouse of the Genie Agents; empty picks one of your own warehouses |

## Tables

All tables live in the bundle schema.

| Written by | Table | Holds |
|---|---|---|
| land | `downloads` | The ledger: one row per master COG, with its path, size and validity |
| land | `rasters` | One row per master COG, with the FILE column `file` |
| land | `s2_scene_assets` | The band files of the scenes chosen for the fire |
| pipeline | `aois` | The fire, the focus areas, every Texas county and the Texas outline |
| pipeline | `wells` | The University Lands WellSHL layer: well locations |
| pipeline | `population_bg` | Census block-group population for the counties that meet a focus area |
| pipeline | `coverage` | Per product, tier and area: the best resolution, the dates and the number of files |
| pipeline | `index_summary` | Per Enhanced scene, focus area and index: the mean and the 10th and 90th percentiles |
| genie | `burn_severity_summary` | The saved burn severity of the fire, with `overlap_rule` = `mean`, built by the `burn_severity` function when notebook 01 has not written it |
| genie | `raster_metadata`, `raster_stats`, `raster_index_stats`, `raster_terrain_stats`, `raster_histogram`, `raster_change`, `raster_zonal` | The Genie surface functions |

## Notebook cells each module mirrors

| Module | Mirrors |
|---|---|
| `land/land_task.py` | Notebooks 01 to 03: the staging, the held-skip ledger and the landing of `rasters`; it uses `land/scenes.py`, `sources.py`, `ledger.py`, `cogs.py` and `fanout.py` |
| `transformations/_config.py` | `config_nb`: the focus areas, the fire, the search limits and the folder tree |
| `transformations/reference.py` | Notebook 01 (`aois`) and notebook 03 (`aois`, `wells`, `population_bg`) |
| `transformations/catalog.py` | Notebook 01 (`coverage`) and notebook 03 (`index_summary`) |
| `transformations/_index.py` | Notebook 03, section 9, with `land/stats.py`; a host test checks its percentiles against `stats.percentile_from_buckets` |
| `genie/genie_task.py` | Notebook 05, sections 1 to 3, with `../genie/agent_spec.py`, `seed_agent.py` and `run_questions.py` |
| `land/severity.py` | Notebook 06's `burn_severity` function and the saved table of notebook 01; a host test pins its text to the notebook's cell (the notebooks stay as they ran) |
| `validate/validate_rg_lf.ipynb` | The checks of the series, as one notebook |

## The land task

`land/land_task.py` prints one progress line per step and per batch of 25 scenes. A file is held when the `downloads` table lists it and it is still on the Volume at the recorded size. A master COG that is on the Volume, is not in the table yet, and passes the checks is adopted: it is recorded and landed, never fetched again. The checks are a whole file, the current stack version, and the pixel size of its tier (`standard_res_m` for Standard, 10 m for Enhanced and the fire). A file that fails them is stacked again. A scene that fails is listed and left out of the ledger, and the task raises after every stage has landed what it could. Run the job again and only the failed scenes are fetched.

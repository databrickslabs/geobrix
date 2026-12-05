# H3 Pixels (Crop Yield) — Lakeflow job and pipeline (SDP)

A [Lakeflow job](https://docs.databricks.com/aws/en/jobs/) with a [Lakeflow Declarative Pipeline](https://docs.databricks.com/aws/en/dlt/) (SDP), built as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/), that runs the [H3 Pixels (Crop Yield) notebook series](../README.md) on the GeoBrix **lightweight tier** over Serverless compute.

The job `h3_pixels_crop_yield_lf_job` runs six tasks in order: `land`, `pipeline`, `train`, `score`, `tiles`, `validate`. The logic is ported from the notebook series, not copied from it: `transformations/_downloads.py` mirrors the download helpers of `config_nb` (cell 15) and the NASS and Census steps of `01_download` (cells 11 and 13), and the host tests in `tests/` pin each one to its notebook cell.

## Deploy

1. Stage the env6 wheel on a Unity Catalog Volume ([installation](https://databrickslabs.github.io/geobrix/docs/installation)) and set `gbx_wheel`.
2. Copy `databricks.override.yml.example` to `databricks.override.yml` and fill in the profile, the warehouse and any variable.
3. `databricks bundle validate`, then `databricks bundle deploy`, then run the job. The schedule is paused.

## Variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog`, `schema`, `volume` | `geospatial_docs`, `h3_pixels_crop_yield_lf`, `data` | Where the tables and the staged files go |
| `raw_dir` | empty | The staged files; empty is `<volume>/h3-pixels-crop-yield` |
| `full_aoi` | `true` | All of Iowa; `false` is Story and Boone counties |
| `seasons` | `2022,2023,2024,2025,2026` | The seasons to stage and build; 2026 is forecast-only |
| `forecast_season` | `2026` | The season the forecast is for |
| `force_aoi`, `skip_earthdata` | `false`, `false` | Stage over another area's raw dir; leave HLS and GRACE-DA out |
| `earthdata_secret` | `geospatial_docs.vapor_eyes.earthdata_token` | A UC secret with an Earthdata Login token (HLS and GRACE-DA) |
| `pipeline_channel`, `gbx_wheel` | `PREVIEW`, the env6 wheel | The Lakeflow channel and the wheel that matches it |
| `field_h3_res`, `setback_m`, `edge_weight_d_m`, `hls_mask_bits` | `13`, `10`, `30`, `1` | The series settings |
| `min_gain`, `retrain` | `0.5`, `false` | The forecaster's stop rule and a forced refit |

## Seasons

`seasons` lists the seasons the job builds on and trains on, and the layer and score tables hold what earlier runs built. Narrowing it (`seasons=2025` after all five) never deletes a layer or score row: the held rows stay, and only what is built next narrows. `train` and `score` use the listed seasons only, so a narrowed run rewrites `field_yield_pred` and `county_yield_pred` for the listed seasons only: both tables are overwritten and then hold those seasons alone. A run with fewer than two consecutive labelled seasons does not train; `train` says so and exits 0, and the job's later checks skip what needs a model.

## The land task

`land/land.py` stages Stage IV precipitation, the 2006-2020 normals, gridMET, GRACE-DA, HLS, the CSB field polys and, for a full-Iowa run, the NASS county yields and the Census county shapes. It records every file in the `downloads` table of the bundle schema and skips what the table already holds: per dataset and season, every recorded file is valid and still on the Volume, for this area and these months. A run over held seasons takes minutes and prints one line per dataset and season: `held (n files)`, `downloaded n` or `pending (NASS not published)`.

- A season NASS has not published yet is logged as pending. It is forecast-only and never fails the run.
- `land` writes `<raw_dir>/_aoi.json` (`{"aoi": "<west,south,east,north>"}`) with the area of the run that first staged there. A run for another area, whether the marker or the `downloads` table records it under the same `raw_dir`, stops before it writes anything and names both areas. Set `force_aoi` to `true` to stage there anyway; the marker is then rewritten.
- The Earthdata token is read from the UC secret only when a download needs it, and is never printed. If it cannot be read, `land` fails naming the secret; set `skip_earthdata` to `true` to leave HLS and GRACE-DA out instead.

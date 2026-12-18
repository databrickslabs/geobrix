# H3 Pixels (Crop Yield) — Lakeflow job and pipeline (SDP)

A [Lakeflow job](https://docs.databricks.com/aws/en/jobs/) with a [Lakeflow Declarative Pipeline](https://docs.databricks.com/aws/en/dlt/) (SDP), built as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/). It runs the [H3 Pixels (Crop Yield) notebook series](../README.md) at the GeoBrix Python level over Serverless compute, with no JAR.

> The staged wheel (`gbx_wheel`) must be the `+env6` wheel, for example `geobrix-0.6.1+env6-py3-none-any.whl`. Lakeflow pipelines run DBR 19 on the `PREVIEW` channel. The pipeline and the job tasks install `[vizx,stac]` from that wheel. To fall back to the `CURRENT` channel (DBR 18), set `pipeline_channel=CURRENT`, point `gbx_wheel` at the `+env5` wheel and set the job `environment_version` to 5. The wheel and the runtime must agree: the other family's wheel refuses to import. Check the [Lakeflow runtime channel versions](https://docs.databricks.com/aws/en/release-notes/dlt/#current-databricks-runtime-channel-versions) when you deploy.

This is the production counterpart to the notebook series. It covers the same Iowa datasets and the seasons 2022 to 2026. Each run adds only what is new.

## How it works: from staged files to a validated forecast

![The Lakeflow bundle of the crop-yield series: six tasks in a row. Land stages the inputs to a Volume. The pipeline builds the H3 layer, the fields, the scores and the features. Train fits the forecaster. Score writes the predictions. Tiles writes a PMTiles map. Validate checks the run.](../../../../resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-lakeflow-flow.png)

The job `h3_pixels_crop_yield_lf_job` runs six tasks in order: `land`, `pipeline`, `train`, `score`, `tiles`, `validate`.

1. **land** stages the inputs to a Volume and records every file in the `downloads` table. A held season is skipped.
2. **pipeline** runs the SDP. Auto Loader inventories list the staged files. The H3 dataset layer follows, with one run-once flow per dataset and season. Then come the field polys (2026 uses the 2024 corn fields), the per-season score helper tables, the field scores, and the field and county features.
3. **train** runs the walk-forward forecaster and registers it in Unity Catalog as `crop_yield_model`, alias `champion`.
4. **score** writes the field and county predictions with p10 and p90. It also writes the 2026 forecast for each history length.
5. **tiles** writes the field map as a PMTiles archive.
6. **validate** checks the tables, the model and the archive.

The logic is ported from the notebook series, not copied from it. The host tests in `tests/` pin each module to its notebook cell (see [Notebook cells each module mirrors](#notebook-cells-each-module-mirrors)).

## Prerequisites

- **Unity Catalog.** A catalog (default `geospatial_docs`). The `land` task creates the schema (default `h3_pixels_crop_yield_lf`) and a Volume named `data` in it, if they do not exist, and the folders in the Volume.
- **The wheel on a Volume.** Stage the `+env6` wheel with the steps on the [installation page](https://databrickslabs.github.io/geobrix/docs/installation), and set `gbx_wheel` to its path.
- **An Earthdata Login token in a Unity Catalog secret.** HLS and GRACE-DA need it. Set `earthdata_secret` to `<catalog>.<schema>.<key>`. The `land` task reads it only when a download needs it, and never prints it. `skip_earthdata` is for partial reruns and demos: it leaves both datasets out where the secret cannot be read. A full model needs those inputs, because three of its seven features come from them, and `train` stops a full run that lacks them.
- **Network access.** The `land` task fetches every dataset over HTTPS. Serverless has outbound access by default.

## Deploy and run

1. Stage the env6 wheel on a Unity Catalog Volume and set `gbx_wheel`.
2. Copy `databricks.override.yml.example` to `databricks.override.yml` (git-ignored). Fill in your CLI profile and any variable.
3. Validate and deploy, then run the job. The schedule is paused.

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run h3_pixels_crop_yield_lf_job
```

A full-Iowa run takes hours. The `gbx:test:sdp` runner cancels a run after 30 minutes by default, so pass `--timeout-min` (for example 600). A fresh clone with no override file validates with the committed defaults. To reuse files that the notebook series or an earlier run staged, set `raw_dir`. Land then skips those downloads. Only one deploy at a time may target a schema.

## Variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog`, `schema`, `volume` | `geospatial_docs`, `h3_pixels_crop_yield_lf`, `data` | Where the tables and the staged files go |
| `raw_dir` | empty | The staged files; empty is `<volume>/h3-pixels-crop-yield` |
| `full_aoi` | `true` | All of Iowa; `false` is Story and Boone counties |
| `seasons` | `2022,2023,2024,2025,2026` | The seasons to stage and build; 2026 is forecast-only |
| `forecast_season` | `2026` | The season the forecast is for |
| `force_aoi`, `skip_earthdata` | `false`, `false` | Stage over another area's raw dir, only while it holds no `_staged/` markers (see [The land task](#the-land-task)); leave HLS and GRACE-DA out, for a partial rerun or a demo |
| `earthdata_secret` | `geospatial_docs.vapor_eyes.earthdata_token` | A UC secret with an Earthdata Login token (HLS and GRACE-DA) |
| `pipeline_channel`, `gbx_wheel` | `PREVIEW`, the env6 wheel | The Lakeflow channel and the wheel that matches it |
| `field_h3_res`, `setback_m`, `edge_weight_d_m`, `hls_mask_bits` | `13`, `10`, `30`, `1` | The series settings |
| `min_gain`, `retrain` | `0.5`, `false` | The forecaster's stop rule and a forced refit |

## The demo target

A demo run is a small first run: two counties (Story and Boone), one season, and its own schema and raw dir. Add a target to your git-ignored `databricks.override.yml`:

```yaml
targets:
  demo:
    presets:
      name_prefix: "demo_"
    workspace:
      profile: YOUR_CLI_PROFILE
    variables:
      schema: h3_pixels_crop_yield_lf_demo
      full_aoi: "false"
      raw_dir: /Volumes/<catalog>/<schema>/data/h3-pixels-crop-yield-demo
      seasons: "2023"
      gbx_wheel: /Volumes/<catalog>/<schema>/<volume>/geobrix-0.6.1+env6-py3-none-any.whl
      earthdata_secret: <catalog>.<schema>.<key>
```

Then run `databricks bundle deploy -t demo` and `databricks bundle run -t demo h3_pixels_crop_yield_lf_job`. Never point a demo at the full-Iowa schema or its raw dir: `land` refuses a run for another area before it writes. The demo runs end to end in about 18 minutes with the inputs already staged. A fresh demo first downloads about 11 GB. `train`, `score` and `tiles` print a clear skip and exit 0, because two counties do not train a model. The checks that need a model report `skipped (demo)`.

## Tables

All tables live in the bundle schema. Counts are from a full run: all of Iowa, seasons 2022 to 2026.

| Group | Table | Rows | Holds |
|---|---|---|---|
| Ledger | `downloads` | | One row per staged file: path, size, validity, area and months. Land writes it. |
| Inventories | `inv_stage4`, `inv_normals`, `inv_gridmet`, `inv_grace`, `inv_hls` | 765; 1; 15; 114; 11,376 | One row per staged file, by path, season and date. Streaming tables that never read a file. |
| Reference | `csb_fields_raw` | 628,672 | The CSB polys of Iowa, as land staged them |
| Reference | `nass_county_yield` | 9,796 | The NASS county corn yields, in bu/acre, of every year |
| Reference | `iowa_counties` | 99 | The Census county shapes of Iowa |
| Layer | `h3_dataset_measures` | 25,470,406,695 | One row per dataset, date, attribute and cell. Res 7 for Stage IV, normals and gridMET, 6 for GRACE-DA, 12 for HLS |
| Layer | `layer_resolution_check` | 8 | One row per dataset; fails the update if a dataset holds two resolutions |
| Fields | `field_polys` | 1,365,349 | One row per corn field and season (264,735 / 270,033 / 271,698 / 287,185 / 271,698 for 2022 to 2026) |
| Scores | `h3_field_scores_otf` | 58,958,068 | One row per field, season, dataset, date and attribute |
| Scores | `h3_field_scores_otf_geom` | 1,365,349 | The per-season geometry helper |
| Scores | `h3_field_scores_otf_band_cells` | 1,086,877,131 | The res-13 cells of each field's edge band |
| Scores | `h3_field_scores_otf_band_links_raw`, `_band_links` | 4,201,328,724 each | The links from band cells to dataset cells, before and after the overlap shares |
| Scores | `scores_band_check` | 5 | One row per season; fails the update if the band cells are off by more than the tolerance |
| Features | `field_features` | 1,365,349 | One row per field and season, with the seven features |
| Features | `county_features` | 495 | One row per county and season, the area-weighted mean of its fields |
| Model | `yield_forecast_skill` | 96 | The walk-forward forecasts: variant, model, weighting, target season and seasons of history |
| Model | `crop_yield_model` | | The Unity Catalog model, alias `champion`; returns p10, p50 and p90 |
| Predictions | `field_yield_pred` | 1,364,070 | One row per field and season, with p10, p50 and p90 |
| Predictions | `county_yield_pred` | 495 | One row per county and season, with p10, p50 and p90 |
| Predictions | `yield_forecast` | 396 | One row per county and history length, for 2026 |

`tiles` writes `field_yield_pred_v<version>_<run id>_<season>.pmtiles` to `<volume>/h3-pixels-crop-yield/tiles/`.

## What a full run produced

Seasons 2022 to 2026 over all of Iowa; all six tasks passed. The update that added four seasons took about 14 minutes of setup and about 3 hours of work. The walk-forward picked two seasons of history, and the champion is `hgb_quantile` on 2024 and 2025. Its forecast RMSE is 12.99 bu/acre, against 16.92 for the history-mean baseline, and its p10-p90 range holds 61% of the target counties. The validation notebook passed 12 of 12 checks. On the same seasons, the layer, scores, fields and features match the notebook series, and the model and forecasts are identical.

## Notebook cells each module mirrors

| Module | Mirrors |
|---|---|
| `transformations/_downloads.py` | `config_nb` cell 15 (the download ledger), `01_download` cell 11 (NASS) and cell 13 (Census shapes) |
| `transformations/_config.py` | `config_nb`: the areas of interest and the settings |
| `transformations/_layer.py` | `03_datasets_to_h3` and `config_nb` cells 9 and 10 (the gridding builders) |
| `transformations/_fit.py` | `02_fit_resolution`, plus the first-tile reads of `03_datasets_to_h3`, measured once by `land` |
| `transformations/_fields.py` | `04_field_polys` cells 3 and 4 (the corn polys; the res-13 fill is not ported) |
| `transformations/_scores.py` | `07_score_on_the_fly` cells 5, 7, 11, 13 and 18, and `config_nb` cell 11 |
| `transformations/_features.py` | `09_train_yield_model` cells 4 and 10 (the features) |
| `transformations/_forecast.py` | `forecast_nb` |
| `transformations/_champion.py` | No notebook cell: the `@champion` lookup that `train`, `score` and `tiles` share |
| `transformations/bronze_inventory.py` | The staged files of `01_download`, as Auto Loader inventories |
| `transformations/silver_layer.py` | `03_datasets_to_h3` (`h3_dataset_measures`) |
| `transformations/silver_fields_scores.py` | `04_field_polys` and `07_score_on_the_fly` |
| `transformations/gold_features.py` | `09_train_yield_model`, the feature cells |
| `land/land.py` | `01_download`, without its Sentinel-2 and field-detection inputs |
| `train/train.py` | `09_train_yield_model` |
| `score/score.py` | `10_score_fields` |
| `tiles/tiles.py` | `10_score_fields`, "The field map", and `write_field_archive` of `config_nb` |

Sentinel-2 and FTW field detection (`08_detect_fields`) are not part of the bundle.

## Seasons

`seasons` lists the seasons the job builds on and trains on, and the layer and score tables hold what earlier runs built. Narrowing it (`seasons=2025` after all five) never deletes a layer or score row: the held rows stay, and only what is built next narrows. `train` and `score` use the listed seasons only, so a narrowed run rewrites `field_yield_pred` and `county_yield_pred` for the listed seasons only: both tables are overwritten and then hold those seasons alone. A run with fewer than two consecutive labelled seasons does not train; `train` says so and exits 0, and the job's later checks skip what needs a model.

## The land task

`land/land.py` stages Stage IV precipitation, the 2006-2020 normals, gridMET, GRACE-DA, HLS, the CSB field polys and, for a full-Iowa run, the NASS county yields and the Census county shapes. It records every file in the `downloads` table of the bundle schema and skips what the table already holds: per dataset and season, every recorded file is valid and still on the Volume, for this area and these months. A run over held seasons takes minutes and prints one line per dataset and season: `held (n files)`, `downloaded n` or `pending (NASS not published)`.

- A season NASS has not published yet is logged as pending. It is forecast-only and never fails the run.
- `land` writes `<raw_dir>/_aoi.json` (`{"aoi": "<west,south,east,north>"}`) with the area of the run that first staged there. A run for another area, whether the marker or the `downloads` table records it under the same `raw_dir`, stops before it writes anything and names both areas. Set `force_aoi` to `true` to stage there anyway; the marker is then rewritten. `land` refuses that while `<raw_dir>/_staged/` holds markers: those parts' run-once flows have run at the other area and will not be rebuilt. Use a fresh schema and `raw_dir`, or drop the bundle's pipeline tables and delete `_staged/` and `_aoi.json` first.
- The Earthdata token is read from the UC secret only when a download needs it, and is never printed. If it cannot be read, `land` fails naming the secret; set `skip_earthdata` to `true` to leave HLS and GRACE-DA out instead.

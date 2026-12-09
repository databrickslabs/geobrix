# H3 Pixels (Crop Yield)

A ten-notebook series that predicts corn yield in Iowa as a data engineering pattern. It uses [GeoBrix](https://databrickslabs.github.io/geobrix/) and the Databricks built-in H3 and ST functions.

Each weather, soil and vegetation dataset goes onto H3 once, at the resolution that fits its pixel. Field polys from USDA become res-13 H3 cells. Field cells then join to the dataset cells on integer keys. The result is a score per field, per attribute and per date, ready for a model. The last notebook runs the centroid baseline, the pixel under the field centroid, and compares it with the H3 scores. Notebook 07 gets the same scores for any table of field polys without the field-cell tables, so it reaches all of Iowa. Notebook 08 detects field outlines from Sentinel-2 imagery with the Fields of The World (FTW) model and compares them with CSB. Notebook 09 trains a walk-forward county corn-yield forecaster on USDA NASS yields and registers it in Unity Catalog. Notebook 10 scores every Iowa field with the model, maps the result and forecasts 2026. The layer and the scores hold the seasons 2022 to 2026, added one at a time. Two seasons of history and one state are a demonstration, not a harvest planner.

![H3 Pixels (Crop Yield) overview: config_nb, notebooks 01 to 05 build the layer, 07 scores Iowa, 09 trains, 10 forecasts.](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-overview.png)

> **For the job version, see [`lakeflow/`](lakeflow/README.md).** It packages the same flow as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/): a job of six tasks around a [Lakeflow Declarative Pipeline](https://docs.databricks.com/aws/en/dlt/) (SDP). It lands the inputs, builds the layer, fields, scores and features, trains the forecaster, scores every field and writes the map. A run adds only the seasons that are new.

> **Requires GeoBrix 0.6.1 or newer.** The series uses the recommender `gbx_rst_h3_fitresolution` and the six new downloaders. `netcdf_gbx` now honours `bbox`, and the series relies on it.

> **Data sources.** Precipitation is the NWS Stage IV daily CONUS NetCDF, with the NCEI 2006-2020 monthly normals beside it. NOAA nClimGrid monthly precipitation is an optional cross-check. Wind, maximum temperature and vapour pressure deficit are gridMET (CC0). County corn yields are USDA NASS Quick Stats survey data (public domain). County shapes for the yield maps are the Census cartographic-boundary counties (public domain). Groundwater and soil moisture are NASA GRACE-DA, and vegetation is NASA HLS (Landsat and Sentinel-2 at 30 m). GRACE-DA and HLS need an Earthdata Login token. Field polys are the USDA NASS Crop Sequence Boundaries (CSB, public domain). Field detection reads Sentinel-2 L2A scenes from Earth Search, which needs no login, and compares with FTW's published second-edition fields (CC-BY-4.0). For Stage IV, the normals, GRACE-DA, HLS and Sentinel-2 L2A, see the provider's terms. Every downloader lives in `databricks.labs.gbx.sample` and stages to a Volume. A re-run skips valid files.

---

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 17 Python helpers.
- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 10 functions, 1 Python helper.
- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 6 functions.
- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 6 Python helpers.
- [Vector tiles, PMTiles and tile tables](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions): 1 function, 1 format, 1 Python helper.
- [Raster statistics, sampling and zonal statistics](https://databrickslabs.github.io/geobrix/docs/api/raster-sampling): 2 functions.
- [Rasters onto grids: H3, BNG, Quadbin and custom grid cells](https://databrickslabs.github.io/geobrix/docs/api/grid-raster-tessellation): 2 functions.
- [Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON](https://databrickslabs.github.io/geobrix/docs/readers/vector): 2 formats.
- [Geo AI on rasters: GeoSAM segmentation, model serving and orthomosaics](https://databrickslabs.github.io/geobrix/docs/models/overview): 1 Python helper.
- [Geometry validity, cleaning and coverage checks](https://databrickslabs.github.io/geobrix/docs/api/geometry-validity): 1 function.
- [Read and write raster file formats: GeoTIFF, COG, NetCDF, EXIF and LiDAR](https://databrickslabs.github.io/geobrix/docs/readers/overview): 1 format.

### Functions called

22 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_boundingbox`, `gbx_rst_clip`, `gbx_rst_crs`, `gbx_rst_derivedband`, `gbx_rst_frombands`, `gbx_rst_fromcontent`, `gbx_rst_fromfile`, `gbx_rst_georeference`, `gbx_rst_getsubdataset`, `gbx_rst_h3_fitresolution`, `gbx_rst_h3_rastertogrid_partial`, `gbx_rst_height`, `gbx_rst_mapalgebra`, `gbx_rst_numbands`, `gbx_rst_retile`, `gbx_rst_sample`, `gbx_rst_srid`, `gbx_rst_stats_partial`, `gbx_rst_width`, `gbx_rst_worldtorastercoord`, `gbx_st_asmvt_pyramid`, `gbx_st_simplifypreservetopology`

Python helpers: `models.segment_raster`, `pmtiles.pmtiles_info`, `rasterx.functions.search`, `sample.CsbDownloader`, `sample.GraceDaDownloader`, `sample.GridmetDownloader`, `sample.HlsDownloader`, `sample.NclimgridDownloader`, `sample.fetch_files`, `sample.grace.week_date_of`, `sample.gridmet.TIME_DIM`, `sample.gridmet.VARIABLE_NAMES`, `sample.hls.parse_name`, `sample.nclimgrid.NORMALS_VARIABLE`, `sample.nclimgrid.TIME_DIM`, `sample.parquet_valid`, `sample.raster_valid`, `sample.stage4.StageIvDownloader`, `sample.stage4.TO_MM`, `stac.StacClient`, `vizx.cells_as_gdf`, `vizx.grid_layer`, `vizx.plot_interactive`, `vizx.plot_pmtiles`, `vizx.plot_tile`, `vizx.vector_layer`.

### Formats

[`gpkg_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geopackage), [`netcdf_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/netcdf), [`pmtiles_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/pmtiles), [`shapefile_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/shapefile)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog, Lakeflow Declarative Pipelines, Databricks Asset Bundles, MLflow

### How to run

1. Import the notebooks into a Databricks workspace.
2. Set `catalog_name` and `schema_name` in `config_nb`, and check that the Volume `data` exists.
3. Run the notebooks in order. Notebook 07 replaces notebook 05 for a whole state.
4. To run it as a job, deploy the Lakeflow bundle in `lakeflow/`.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Notebooks at a glance

### 01 — Download

![Notebook 01 — ten public sources → validated files → downloads](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-01.png)

- **Ten sources, one Volume.** `StageIvDownloader`, `GridmetDownloader`, `NclimgridDownloader`, `GraceDaDownloader`, `HlsDownloader` and `CsbDownloader` stage the files for the AOI and `SEASONS`. Two more cells stage Sentinel-2 and FTW's published fields. Two more stage the gridMET heat files and the NASS county corn yields, the public yield labels. A last cell stages the Census county shapes and keeps Iowa's 99 as `iowa_counties`. Only notebooks 09 and 10 use the NASS and Census tables, so those cells run only with `FULL_AOI = True`.
- **Sentinel-2 pairs.** For each MGRS tile the notebook keeps the least cloudy scene near planting and near harvest, from Earth Search. The `sentinel2_scenes` table records each scene and its `dn_offset`.
- **FTW's published fields.** The second-edition GeoParquet of each UTM zone of the AOI goes to the Volume whole. The clip to the AOI happens when the file is read.
- **Idempotent.** Each file is read-checked. Valid files stay on a re-run, and `repair()` re-fetches only the broken ones. A season whose files are recorded valid for this area and these months is skipped.
- **One season at a time.** Add a year to `SEASONS` and only that season is fetched. The `downloads` table keeps its rows for each dataset and season, with the area and months of each run.
- **Field-detection inputs.** Notebook 01 stages Sentinel-2 for the one season notebook 08 detects, the latest that FTW covers. For a multi-season run that skips notebook 08, set `STAGE_FIELD_DETECTION = False` in `config_nb` to skip the Sentinel-2 and FTW downloads.
- **One CSB download.** The national CSB zip (2018-2025) is fetched once and clipped to Iowa. The Iowa file holds 628,672 polys.
- **Imagery up front.** Three figures from the HLS scenes on the Volume: NDVI and the Fmask cloud mask of one scene, and the footprint of every scene over the AOI. A fourth figure is true colour from one Sentinel-2 scene.

### 02 — Fit a resolution

![Notebook 02 — one tile per dataset → centre pixel → dataset_resolutions](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-02.png)

- **One rule.** `gbx_rst_h3_fitresolution` returns the coarsest H3 resolution whose average cell is no larger than the pixel at the tile centre.
- **Result.** Stage IV (HRAP, 4,762.5 m) and the 1/24 degree grids fit res 7. GRACE-DA (0.125 degrees) fits res 6. HLS (30 m) fits res 12.
- **Fields are finer.** Field cells use res 13. The notebook asserts that the field resolution is at least the finest dataset resolution. It shows the pixel area and the cell area beside each resolution.

### 03 — Datasets to H3

![Notebook 03 — source rasters → covering → months and NDVI](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-03.png)

- **One covering pass per dataset.** `gbx_rst_h3_rastertogrid_partial` with `assignment='covering'` shares each pixel over the cells it overlaps, by area. `attr_measure` is the area-weighted mean. `pixel_weight` is the sum of the pixel-area shares.
- **Months from days.** Stage IV daily totals sum to a month, and gridMET wind, maximum temperature and vapour pressure deficit average to a month. The two heat variables cover July and August. The normals and GRACE-DA go to months too. The precipitation anomaly is the Stage IV month minus the normal.
- **NDVI per August scene.** `gbx_rst_mapalgebra` masks Fmask bit 1 (cloud) and negative reflectance, and computes NDVI. A check asserts that no HLS NDVI cell falls outside -1 to 1. Each scene goes to H3 at res 12.
- **The layer in one month.** The last cell draws the August precipitation anomaly, NDVI and soil moisture as H3 cells, with a picker for the attribute when `INTERACTIVE_PLOTS = True`.
- **Measured.** Covering one HLS scene at res 12 takes 24 s for 3.1 million cells with a valid pixel, and 85 s for 15.5 million cells when every covered cell is kept (Serverless environment 6).

### 04 — Field polys to cells

![Notebook 04 — CSB corn polys → res-13 fill → h3_field_cells](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-04.png)

- **Demo fields.** The demo keeps 3,500 corn polys near the Story County centre. For 2023 there are 5,250 corn polys in Story and Boone counties.
- **Measured.** The 3,500 polys fill 18,557,719 res-13 cells, and 16,865,043 stay after the 10 m setback.
- **Res-13 fill.** `h3_polyfillash3` keeps the cells whose centre is in the poly. Each cell gets `edge_dist_m` and `centroid_dist_m` in metres (`st_distance`, `st_boundary`, `st_centroid`).
- **Setback later.** `h3_field_cells` keeps every filled cell. The 10 m setback applies in notebook 05, so changing it needs no re-fill.

### 05 — Field measures

![Notebook 05 — links → raw and weighted → blended](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-05.png)

- **Link once.** `h3_field_cell_links` maps each field cell to dataset cells. A cell inside one parent gets `h3_toparent` and 100 percent. A straddle cell, one that crosses a parent edge, gets the exact overlap share from `st_intersection`. `h3_kring` finds the neighbouring parents to test.
- **Raw, then weighted.** `h3_field_measures_perc` is a key join of the links to `h3_dataset_measures`. `h3_field_measures_weighted` is the overlap-weighted mean per field cell.
- **Size.** `h3_field_measures_perc` holds 782,262,451 rows (5.2 GB) and takes about 1 minute to write on Serverless environment 6.
- **Blended per field.** `h3_field_measures_blended` holds a plain score and an edge-weighted score (`w = min(1, d / 30)`). It also holds the August NDVI mean.

### 06 — Centroid baseline

![Notebook 06 — field centroids → sample and zonal mean → comparison](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-06.png)

- **The centroid baseline.** `gbx_rst_sample` reads the source pixel under each field centroid, for every dataset except NDVI.
- **NDVI the same way.** `gbx_rst_clip` with an all-touched cutline cuts each August scene to the field poly. `gbx_rst_avg` takes the mean, then the scene means are averaged.
- **Comparison.** The notebook sets `h3_field_measures_centroid` beside the blended scores. It shows the gaps per attribute and keeps interior fields apart from edge fields.

### 07 — Score on the fly

![Notebook 07 — inset each field → interior chips and band cells → h3_field_scores_otf](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-07.png)

- **No field-cell tables.** Each field is cut in EPSG:5070 into an interior and a 20 m band, inside the 10 m setback. The interior is tessellated at each dataset resolution with `h3_tessellateaswkb`, and a chip weighs its area in res-13 cells. The band is filled with res-13 cells and linked with the builder notebook 05 uses.
- **Same scores as notebook 05.** On the demo fields the 99th percentile of the relative gap is 3e-4 or less for Stage IV, normals, gridMET and GRACE-DA. It is 8.7e-4 for the precipitation anomaly and `ndvi_aug_mean`. Per-scene NDVI stays within 2.8e-3.
- **Your own fields.** Set `FIELDS_TABLE` to a table with `field_id`, `season` and `field_poly`. The output is `h3_field_scores_otf`, with the blended columns plus `n_interior_cells`, `n_band_cells` and `method`.
- **One field, explained.** A map of one field shows its setback line, interior chips and band cells with their edge weights, over one August NDVI scene.
- **August NDVI through the month.** One panel per August scene date shows each field's NDVI score on one colour scale, with fields that have no clear pixels in grey.
- **Weight check.** The interior is checked exactly. The band is checked against a bound that grows with its boundary.
- **A field-scores map.** The last cell writes the August NDVI scores to a PMTiles archive with `gbx_st_asmvt_pyramid` and the `pmtiles_gbx` writer, and draws them as a choropleth.
- **Stale guard.** It compares `(field_id, season)` keys only. If you edit polygons and keep their ids, set `FORCE_REBUILD = True`.
- **Measured.** All Iowa corn for 2023, 270,033 fields, scored in about 46 minutes on Serverless environment 6, into 11,491,593 rows (0.274 GB). The geometry, band and link stages took 19 minutes and the score stages 27. The notebook 03 write of 4.7 billion rows took 29 minutes, plus 12 minutes when the heat attributes were added.

### 08 — Detect fields

![Notebook 08 — two Sentinel-2 dates → segment → dedupe and compare](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-08.png)

- **The model.** FTW's `prue_efnetb5_ccby`, a U-Net with an EfficientNet-B5 encoder. The weights are CC-BY-4.0, in ONNX form, pinned to one commit. They run on Serverless CPU with ONNX Runtime, which the notebook installs. No GPU.
- **Two dates, eight bands.** B04, B03, B02 and B08 of the planting scene and of the harvest scene go in. Each 10 m pixel comes out as background, field interior or field boundary.
- **Windows, chips and seams.** Each tile is cut into 768 pixel windows, one task each, with a 64 pixel margin. `gbx.models.segment_raster` cuts a window into chips and merges the pieces at the seams. Cloud and shadow are masked with the scene classification.
- **One polygon per field.** The notebook fills holes under 100 m², drops polygons under 900 m², and keeps the larger of two polygons that overlap by half of the smaller one.
- **Three sets, compared.** CSB, ours (`field_polys_ftw`) and FTW's published fields are matched by IoU in EPSG:5070. On the demo area, 22.2% of the CSB fields match ours at IoU 0.5 and 45.0% match the published set. The median field is 3.6 ha in ours, 5.2 ha in the published set and 13.6 ha in CSB.
- **Scored with notebook 07.** Each detected set is scored by notebook 07. To score a set, add a cell after `%run ./config_nb` and before notebook 07's inputs cell: `FIELDS_TABLE = "field_polys_ftw"`. Change the value for the next set. The scores land in `h3_field_scores_otf_field_polys_ftw`.
- **Read it as agreement, not accuracy.** FTW trained on fields outside the United States. Both scene dates are close to bare soil, and the notebook applies no cropland filter, so ours agrees less with CSB than the published set does.
- **Measured.** Demo area: detection about 5 minutes. All Iowa: 41 tiles, 82 scenes, 1,100,483 fields detected in 59.6 minutes of tile time. Notebook 07 then scored them in a 53 minute score stage, plus about 20 minutes of checks.

> **Attribution.** Fields of The World (CC-BY-4.0), Taylor Geospatial Engine; contains modified Copernicus Sentinel data [2023].

### 09 — Train the yield forecaster

![Notebook 09 — county features and NASS yields → walk-forward forecasts → log and register](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-09.png)

- **The label.** The USDA NASS county corn-for-grain yield, in bushels per acre. 97, 87, 73 and 79 Iowa counties have one in 2022 to 2025. NASS pools the others as `OTHER (COMBINED) COUNTIES`.
- **Seven features.** August NDVI, July precipitation anomaly, July soil moisture and July groundwater. Then the May to September Stage IV total, and the July and August maximum temperature and vapour pressure deficit. Each is averaged over a county's fields, weighted by field area, into `county_features`.
- **Walk-forward forecasts only.** A forecast of a season trains on the `h` seasons right before it. Four baselines and three models run on the same six forecasts, and `yield_forecast_skill` holds the scores.
- **How many seasons.** An older season stays only when the mean RMSE improves by 0.5 bu/acre and improves for every target. From 1 to 2 seasons the gain is +1.81, which is clear. From 2 to 3 it is +0.25 on 2025, which is not. The staging stopped at 2022, and the model uses two seasons of history.
- **The champion.** The quantile model with 2 seasons of history, no weighting, trained on 2024 and 2025. Its walk-forward RMSE is 12.99 bu/acre against 16.92 for the history mean. For 2024 it is 13.50 against 20.49, and for 2025 12.48 against 13.03. R² is near 0 except for 2024.
- **Selection on the targets.** The model, the weighting and the history were chosen by RMSE on the same forecasts, so the 12.99 is somewhat optimistic. The 2 to 3 step rests on one target year.
- **The interval.** The p10 to p90 interval holds 61% of the target counties, against 80% intended. A forecast through July is worse than the full one, so the series claims no in-season skill.
- **MLflow and Unity Catalog.** One run per model goes to an experiment in your home folder. The chosen model is refit and registered as `crop_yield_model` with the alias `champion`. It returns p10, p50 and p90.
- **Needs `FULL_AOI = True` and the Earthdata token.** Two demo counties cannot train a county model, so a demo run says so and exits. Three of the seven features come from HLS and GRACE-DA. A run over 2022 to 2026 takes about 4 minutes.

### 10 — Score every field

![Notebook 10 — load the champion → score the fields → map the yield and forecast 2026](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-10.png)

- **Every field.** The notebook loads the version that `champion` names. It predicts a yield, with p10 and p90, for 1,364,070 of the 1,365,349 field-seasons of 2022 to 2026. The other 1,279 have none of the seven features and get no prediction. The tables are `field_yield_pred` and `county_yield_pred`.
- **County check.** For 2024 and 2025, the model's own history, the county RMSE against NASS is 8.47 and 6.54 bu/acre. Read both as in-sample. For 2022 and 2023, before the history, it is 18.00 and 12.04.
- **The 2026 forecast.** The notebook refits the model on each history that ends in 2025. The champion's state mean is 206.7 bu/acre, with p10 198.1 and p90 221.8. It is unscored until NASS publishes county yields in February 2027. NASS's own November 2026 forecast for Iowa is 219.0. The champion's p50 is 12.3 below it, and the range is wide because it assumes the counties miss together.
- **2026 fields.** CSB ends at 2025. The 2026 fields are the CSB polys of the latest season with the same parity, 2024, a rotation proxy. 2027 takes 2025 and 2028 takes 2024.
- **Maps.** Three county maps show the NASS yield for 2025, the mean of the field predictions and their difference. A grid shows every season. One PMTiles archive of 82.7 MB holds the fields of 2025, drawn with `show_pmtiles_choropleth`.
- **Field values are not validated.** The model learned from counties, and no public field labels exist. Inside a county, the prediction correlates 0.48 with August NDVI, then 0.19 with the July precipitation anomaly. A field's feature values can fall outside the range of the county features the model saw, so those predictions are extrapolations. Set `FIELD_LABELS_TABLE` in notebook 09 to check against your own field yields.
- **Needs `FULL_AOI = True` and the Earthdata token**, like notebook 09. A full run takes about 12 minutes.

### Seasons

The state run holds 2022 to 2026. Add a season to `SEASONS` and run notebooks 01, 03, 04 and 07 again. Each builds only the new season. 2026 is forecast-only, on the 2024 corn fields.

| Season | Layer rows | Fields | Score rows | Notebook 03, min | Notebook 07, min |
|---|---|---|---|---|---|
| 2022 | 5,101,715,183 | 264,735 | 11,387,921 | 33 | 47 |
| 2023 | 4,742,151,758 | 270,033 | 11,491,593 | 29 + 12 | 46 |
| 2024 | 4,824,346,209 | 271,698 | 11,568,899 | 32 | 55 |
| 2025 | 5,459,419,422 | 287,185 | 12,649,345 | 35 | 54 |
| 2026 | 5,342,774,123 | 271,698 | 11,860,310 | 35 | 51 |

Each added season took about 3 hours and added about 100 GB of Delta. The HLS files total 140 GB over the five seasons.

---

## Files

| File | Purpose | Output tables |
|---|---|---|
| `config_nb.ipynb` | Shared setup. Installs the wheel, registers GeoBrix, holds the USER SETTINGS, the Volume tree, the downloaders and the helpers. Run through `%run ./config_nb`. | none |
| `forecast_nb.ipynb` | Helpers that notebooks 09 and 10 share: the walk-forward splits, the baselines, the models, the history rule and the NASS state forecast reader. Run through `%run ./forecast_nb`. | none |
| `01_download.ipynb` | Stages every dataset, the Sentinel-2 pairs and FTW fields (unless `STAGE_FIELD_DETECTION` is `False`), the gridMET heat files, and with `FULL_AOI` the NASS yields and Census shapes. | `downloads`, `sentinel2_scenes`, `nass_county_yield`, `iowa_counties` |
| `02_fit_resolution.ipynb` | Fits an H3 resolution per dataset. | `dataset_resolutions` |
| `03_datasets_to_h3.ipynb` | Puts each dataset on H3 at its fitted resolution. | `h3_dataset_measures` |
| `04_field_polys.ipynb` | Loads CSB corn polys and fills them with res-13 cells. | `field_polys`, `h3_field_cells` |
| `05_field_measures.ipynb` | Links field cells to dataset cells, then scores them. | `h3_field_cell_links`, `h3_field_measures_perc`, `h3_field_measures_weighted`, `h3_field_measures_blended` |
| `06_centroid.ipynb` | The centroid baseline and the comparison. | `h3_field_measures_centroid` |
| `07_score_on_the_fly.ipynb` | Scores any table of field polys without the field-cell tables, and checks them against notebook 05. | `h3_field_scores_otf` |
| `08_detect_fields.ipynb` | Detects field outlines from Sentinel-2 with the FTW model, matches them with CSB and the published fields, and compares their scores. | `ftw_detections`, `ftw_candidates`, `ftw_duplicates`, `field_polys_ftw`, `field_polys_ftw_published`, `field_match`, `field_set_summary`, `field_match_summary`, `field_score_gaps` |
| `09_train_yield_model.ipynb` | Builds county features, forecasts each season from the seasons before it with four baselines and three models, picks the history length, and registers the best as `crop_yield_model@champion`. | `field_features`, `county_features`, `yield_forecast_skill`, `yield_cv_results`, `yield_cv_results_fields` (only with your field labels) |
| `10_score_fields.ipynb` | Scores every field in every season with the champion, with an interval, checks the county means against NASS, draws the maps and forecasts 2026. | `field_yield_pred`, `county_yield_pred`, `yield_forecast`, a PMTiles archive |
| [`lakeflow/`](lakeflow/README.md) | The Lakeflow bundle: the same flow as a job and a pipeline on Serverless, with a land task, a train task, a score task, a tiles task and a validation notebook. | the tables of notebooks 01, 03, 04, 07, 09 and 10, in its own schema |

---

## Prerequisites

- **Serverless environment 6.** The series runs at the Python level, with no JAR.
- **The `+env6` wheel.** `config_nb` installs the env6 wheel from the v0.6.1 GitHub release, with the `vizx` and `stac` extras (other installs: [Installation](https://databrickslabs.github.io/geobrix/docs/installation)).
- **Unity Catalog.** Set `catalog_name` and `schema_name` in `config_nb`. The defaults are `geospatial_docs` and `h3_pixels_crop_yield`. A Volume named `data` must already exist under the schema. The notebooks create folders in it but not the Volume.
- **An Earthdata Login token.** GRACE-DA and HLS need it. `config_nb` reads it from the Unity Catalog secret named by `EARTHDATA_UC_SECRET`, with `dbutils.secrets.get(catalog, schema, key)`. The default is `geospatial_docs.vapor_eyes.earthdata_token`, the secret the Vapor Eyes series uses. Without it, the other datasets still run. Notebooks 09 and 10 need it, since three of their seven features come from HLS and GRACE-DA.
- **Network access.** All downloaders fetch over HTTPS.
- **`onnxruntime`.** Only notebook 08 needs it. The notebook installs a pinned version.
- **MLflow and scikit-learn.** Notebooks 09 and 10 use both. Serverless environment 6 includes them.

---

## Run order

1. Open `config_nb.ipynb`. Set `catalog_name` and `schema_name`, and check that the Volume exists.
2. Run the notebooks in order: **01 → 02 → 03 → 04 → 05 → 06**. Each starts with `%run ./config_nb`. Notebook 07 needs only the layer of 03 and the `field_polys` table of 04, and replaces 05 for a whole state. For a whole state, run notebook 04 only through its `field_polys` cell (cells 1 to 5, counting every cell from 1). The later cells build `h3_field_cells`, about 1.2 B rows at state scale. Notebook 08 needs the `sentinel2` and `ftw_published` cells of 01 and the `field_polys` table of 04. Run 08 through its match cells, then notebook 07 once for each detected set, then the last cells of 08. Notebook 09 needs `FULL_AOI = True`, the Earthdata token, the scores of 07 and the NASS yields of 01. Notebook 10 needs the model of 09 and the `iowa_counties` table of 01. Both run `%run ./forecast_nb`, and both take the same `SEASONS`. To add a season, add it to `SEASONS` and run 01, 03, 04, 07, 09 and 10 again.

Each notebook is safe to re-run. Set `FORCE_REBUILD = True` after `%run ./config_nb` to rebuild its outputs for the seasons in `SEASONS` only. List every held season, or the others are dropped. The notebooks ship with `INTERACTIVE_PLOTS = False`, so GitHub shows static maps.

The AOI is Story and Boone counties. `SEASONS` defaults to `[2023]`, and any season from 2018 to 2025 works without a new CSB download. `FULL_AOI = True` switches downloads and the dataset layer to all of Iowa.

---

## Data flow

```
Stage IV, normals, gridMET, GRACE-DA, HLS, Sentinel-2, FTW, NASS, Census ──> downloads
                                                │
                              dataset_resolutions (fit a resolution per dataset)
                                                │
                                        h3_dataset_measures
                                                │
CSB ──> field_polys ──> h3_field_cells ─────────┤
                                                ▼
                                        h3_field_cell_links
                                                │
                                        h3_field_measures_perc
                                                │
                                        h3_field_measures_weighted
                                                │
                                        h3_field_measures_blended

source rasters + field_polys ──> h3_field_measures_centroid

field_polys + h3_dataset_measures ──> h3_field_scores_otf   (notebook 07)

sentinel2_scenes ──> ftw_detections ──> field_polys_ftw ──┐
FTW published fields ──> field_polys_ftw_published ────────┼──> field_match   (notebook 08)
field_polys ───────────────────────────────────────────────┘

h3_field_scores_otf + nass_county_yield ──> field_features, county_features ──> yield_forecast_skill, yield_cv_results   (notebook 09)
                                                        │
                                          crop_yield_model@champion (Unity Catalog)
                                                        │
field_features + county_features ──> field_yield_pred, county_yield_pred ──> PMTiles archive   (notebook 10)
                                                        │
                                          yield_forecast (2026, one row per county and history)
```

---

## Serverless notes

- One tile per task. `gbx_rst_retile` keeps each tile small before any raster function runs.
- Parallelism comes from `repartition(N, column)`. The notebooks do not call `spark.conf.set`.
- Tables are written, not cached. Later notebooks read them back.
- Downloads and the CSB extract run on the driver. Workers read the staged files from the Volume.

---

## Gotchas

- **No HLS before 2013.** Landsat HLS starts in April 2013, and Sentinel-2 HLS has full seasons from 2016. CSB windows start earlier.
- **HLS tiles overlap.** A pixel seen in two neighbouring tiles enters a cell twice. The mean barely moves, but `pixel_weight` doubles there.
- **`FULL_AOI` field tables are huge.** All Iowa corn at res 13 is about 1.2 B cells. Use `FULL_AOI` for downloads and the dataset layer, and score a whole state with notebook 07, running notebook 04 only through its `field_polys` cell. Keep the field tables on the demo AOI.
- **The Stage IV 12Z day.** A file dated D is the 24 hours ending 12Z on D. The series counts it for D − 1.
- **A missing Stage IV day.** If the NWS archive lacks a day, the downloader raises. The error names NCAR GDEX d507005, where the archive keeps the day.
- **An older `downloads` table.** A table from before the area and months columns takes the area and months of the first run that reads it. If you changed `FULL_AOI` before then, set `FORCE_REBUILD = True` once.
- **A season with no NASS yield.** NASS publishes a year's county yields in the following February. Notebooks 09 and 10 forecast such a season and never train on it.
- **The normals overlap model years.** The 2006-2020 normals include seasons you may train on. Keep that in mind before a model uses the anomaly.

---

## Functions shown

**GeoBrix**

- RasterX: `gbx_rst_h3_fitresolution`, `gbx_rst_h3_rastertogrid_partial`, `gbx_rst_mapalgebra`, `gbx_rst_retile`, `gbx_rst_clip`, `gbx_rst_avg`, `gbx_rst_sample`, `gbx_rst_fromfile`, `gbx_rst_fromcontent`, `gbx_rst_getsubdataset`
- Readers: `netcdf_gbx`, `gpkg_gbx`, `shapefile_gbx`
- Downloaders: `StageIvDownloader`, `GridmetDownloader`, `NclimgridDownloader`, `GraceDaDownloader`, `HlsDownloader`, `CsbDownloader`, `EarthdataClient`

**Databricks built-ins**

- H3: `h3_pointash3`, `h3_polyfillash3`, `h3_coverash3`, `h3_tessellateaswkb`, `h3_toparent`, `h3_kring`, `h3_boundaryaswkb`, `h3_centeraswkb`, `h3_h3tostring`
- ST: `st_transform`, `st_buffer`, `st_difference`, `st_makevalid`, `st_area`, `st_distance`, `st_boundary`, `st_centroid`, `st_contains`, `st_intersects`, `st_intersection`, `st_geomfromwkb`

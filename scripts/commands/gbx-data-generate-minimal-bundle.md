# Generate Minimal Doc-Test Bundle

Generates a minimal sample-data bundle under `sample-data/Volumes/main/default/test-data/geobrix-examples/` by extracting subsets from the full bundle using bounding boxes around NYC (default: center of Manhattan) and London (default: center of London). Vector data is limited by a configurable row count; raster data is clipped to the bbox (all pixels within bounds). Used so doc tests can pass in CI using the minimal bundle and path token `sample-data/Volumes/main/default/test-data`.

---

## Usage

```bash
bash scripts/commands/gbx-data-generate-minimal-bundle.sh [OPTIONS]
```

## Options

- `--source <dir>` — Full bundle root (default: .../geobrix_samples/geobrix-examples)
- `--out <dir>` — Output root (default: .../test-data/geobrix-examples)
- `--nyc-lon`, `--nyc-lat` — NYC center (default: -73.9857, 40.7484, Manhattan)
- `--london-lon`, `--london-lat` — London center (default: -0.1276, 51.5074)
- `--bbox-size <float>` — Half-width/height of bbox in degrees (default: 0.02)
- `--max-rows <int>` — Max vector features per layer (default: 10)
- `--zarr-only` — Write only the synthetic Zarr ERA5-like cube (needs no source bundle; see below)
- `--forecast-only` — Write only the ECMWF forecast cut, a small real NetCDF (needs no source bundle; see below). Passing it with `--zarr-only` is refused (exit 2)
- `--log <path>` — Write output to log file
- `--help` — Show help

## Zarr ERA5-like cube

Besides the clipped datasets, the bundle holds a small synthetic weather cube, `global/era5-weather/`: `era5_like_v3.zarr` (Zarr v3, sharded) and `era5_like_v2.zarr` (Zarr v2). Two days of hourly `t2m`, `u10`, `v10` and `msl` on a 1 degree global grid, about 7 MB for the pair. It is made from code (`databricks.labs.gbx.sample.zarr_era5`) with a fixed seed, so a run in one environment writes the same bytes. It needs no source bundle, so `--zarr-only` writes just the cube. A normal run writes it after the clipped datasets. Needs `xarray` and `zarr` in the container. Without them a normal run says it skipped the cube and still exits 0 when the clipped datasets were written, and `--zarr-only` exits 1. The cube is gitignored (a fresh clone and CI do not have it). Run this command to create it, then `gbx:data:stage-sample` to put it on a Volume.

## ECMWF forecast cut

The bundle also holds `global/ecmwf-forecast/forecast_cut.nc`, a small real CF NetCDF. It has `t2m`, `u100` and `v100` at nine 3-hourly steps from 2024-11-11 00Z. The cut covers 0 to 10 degrees east and 45 to 55 degrees north. It is cut from the tracked test file `src/test/resources/binary/netcdf-ECMWF/forecast.nc` (ECMWF open forecast data, CC-BY-4.0). The packed integers, scale and offset, and the CF time axis are copied as they are. The file's global attributes carry the source (`ECMWF IFS open data`), the licence (`CC-BY-4.0`), the institution and the cut. It needs no source bundle, so `--forecast-only` writes just that file. A normal run writes it too. Needs `netCDF4` in the container. It is gitignored like the Zarr cube.

## Requires

- Full bundle at default source (run `gbx:data:download` first) or set `--source`
- Docker container `geobrix-dev` (script runs inside container)
- geopandas, GDAL (available in container)

## Path token for doc tests

Use `sample-data/Volumes/main/default/test-data` in place of `/Volumes/main/default/geobrix_samples` so examples work with the minimal bundle.

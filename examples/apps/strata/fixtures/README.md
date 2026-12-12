# Fixtures

What the app develops and tests against with no workspace. Every file here is generated; do not edit one by hand.

| File | Made by | What it is | Status |
|---|---|---|---|
| `vector_basin.pmtiles`, `naip.pmtiles`, `hillshade.pmtiles`, `slope.pmtiles` | `scripts/make_fixtures.py` | Synthetic tiles laid out around the two lease polygons in `config/*_aoi.json` | Follows the config; rerun after a lease moves |
| `tile_ids.json` | `scripts/make_fixtures.py` | Tile ids from the GeoBrix Hilbert kernel, for the TypeScript port | Stable |
| `queries/aoi_wells.json` | `scripts/make_fixtures.py` from `scripts/fixture_wells.json` | The real wells inside each lease, with the operator the data holds (or none) | A snapshot of the dev workspace; some wells have no operator (the regulator's permit data does not name one), and the wells table is refreshed at integration |
| `scripts/fixture_wells.json` | `scripts/fixtures_from_dev.py` | The wells query for both leases, run read-only | A snapshot; **refresh at integration** |
| `engines/screen_aoi.json`, `engines/screen_aoi_escarpment.json` | `scripts/fixtures_from_dev.py` | `screen_aoi(wkt)` for each lease: wells, pipelines, federal land, roads, watersheds, gauges | Real. The six raster rows are a live read of the polygon: **refresh at integration**, when the preset table is rebuilt for the moved lease |
| `queries/aoi_stats_preset.json` | `scripts/make_fixtures.py` | The three raster metrics of each lease, taken from the two reports above | **Refresh at integration** (same rows as the reports) |
| `queries/registry.json`, `queries/monster.json` | `scripts/make_fixtures.py` | The registry and the largest polygon's bands | Registry numbers are the pipeline's; **refresh at integration** |
| `queries/gauges_latest_dots.json`, `latest_readings.json`, `payload_sample.json`, `replay/` | recorded walk of the live app | Telemetry as it landed | Real; follows the replay |
| `../e2e/fixtures/recording/e2e/` | `pnpm e2e:fixture` | The recording the e2e runs play back | Regenerate after any fixture above changes |

To move to a new lease: edit `config/hero_aoi.json`, run `scripts/fixtures_from_dev.py` (SELECTs only, with a CLI profile and a SQL warehouse id you pass), then `scripts/make_fixtures.py`, then `pnpm e2e:fixture`, then update the `view` of the lease steps in `content/acts.yaml` to the new centre and zoom (a test checks they match the polygon). No test holds a coordinate or a count: they read the config and these files.
| `vector_fields.json` | `scripts/make_fixtures.py` | The properties of each vector layer, read from the tile builder (`lakeflow/tiles/_vector.py`) | Follows the tile builder; a test fails if the fixture tiles or a tooltip use a field the real tiles lack |

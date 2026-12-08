# Terrain tiles in MapLibre: client check

This check proves that GeoBrix terrain tiles decode to the right heights in a real client. A headless Chrome loads
MapLibre GL JS, adds a `raster-dem` source over a PMTiles archive, and reads heights with `map.queryTerrainElevation`.

## What it checks

- `build_fixture.py` renders a synthetic DEM (EPSG:3857, heights known at any longitude and latitude) for z 8 to 12.
  It uses the terrain kernel (`pyrx.core.terrain`) and writes one PNG PMTiles archive per encoding.
  No Spark is involved. The archive metadata carries `encoding` (`mapbox` or `terrarium`).
- `expected.json` lists ten test points and the analytic height at each.
- `index.html` loads pinned MapLibre GL JS and PMTiles from a CDN, then writes `window.__result`.
  Each point passes when `|got - expected| <= step + 1.0` m, with `step` 0.1 m (`terrain-rgb`) or 1/256 m (`terrarium`).
  The slope of the DEM stays below about 0.01 m/m, so how a client places a DEM pixel moves a sample by under 1 m.

## Run it

1. Build the fixture (repo Python with the `pyrx` dependencies):
   `.venv-pyrx/bin/python docs/tests/clients/terrain/build_fixture.py`
   This writes `out/*.pmtiles` (git-ignored) and `expected.json`.
2. Serve the folder. PMTiles reads byte ranges, which `python -m http.server` does not support, so use the
   bundled stdlib server: `python3 docs/tests/clients/terrain/serve.py 8765`
3. Open `http://127.0.0.1:8765/index.html?enc=terrain-rgb` (and `?enc=terrarium`) in Chrome.
   Wait for the page title to become `done`, then read `window.__result` (`pass`, `maxAbsDiff`, `points`).
   Add `&ml=5` to use the pinned MapLibre 5 build (default is the pinned 6 build).
   Add `&explicit=0` to leave `encoding` out of the source and rely on the archive metadata alone.
4. Stop the server.

The pages load MapLibre GL JS and PMTiles from `cdn.jsdelivr.net`, so the browser needs internet access.

## Screenshot

`?enc=terrain-rgb&dem=scenic&pitch=45` draws a rugged DEM (also built by `build_fixture.py`) as a hillshade over 3D
terrain. That view is for the documentation image and is not checked for heights.

## Findings worth knowing

- MapLibre does not read `encoding` from the PMTiles metadata. The `raster-dem` source must set it.
  A Terrarium archive loaded without `encoding` decodes as Terrain-RGB and gives heights around 828 000 m.
- `queryTerrainElevation` returns metres times the terrain exaggeration, with no other offset. The page divides by it.
- MapLibre queries at the DEM tile zoom it shows, floor of the map zoom here, not at the archive maximum zoom.
  On a steep DEM, 5.24.1 returned the height of the pixel about one pixel south-east of the point. 6.21.0 matches to within 0.05 m.

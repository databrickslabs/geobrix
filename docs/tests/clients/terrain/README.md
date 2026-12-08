# Terrain tiles in MapLibre: client check

This check proves that GeoBrix terrain tiles decode to the right heights in a real client. A headless Chrome loads
MapLibre GL JS, adds a `raster-dem` source over a PMTiles archive, and reads heights with `map.queryTerrainElevation`.

The browser check is manual: it is not part of CI. The CI guard for where each height lands is the unit test
`python/geobrix/test/pyrx/test_terrain_placement.py`. It renders a steep plane and compares every output pixel with the
analytic height at the pixel centre, on both warp backends.

## What it checks

- `build_fixture.py` renders synthetic DEMs (EPSG:3857, heights known at any longitude and latitude) for z 8 to 12.
  It uses the terrain kernel (`pyrx.core.terrain`) and writes one PNG PMTiles archive per encoding. No Spark is involved.
  The archive metadata carries `encoding` (`mapbox` or `terrarium`).
- `expected.json` lists ten test points and the analytic height of each DEM at each point.
- `index.html` loads pinned MapLibre GL JS and PMTiles from a CDN, then writes `window.__result`.
  Each check passes when every point is within `step + 1.0` m, with `step` 0.1 m (`terrain-rgb`) or 1/256 m (`terrarium`).
  It also fails when MapLibre holds no DEM tiles or any DEM tile is coarser than the map zoom (z11 at map zoom 11.5).
- `dem=check` (the default) is a gentle DEM (slope below 0.01 m/m): the decode check.
- `dem=placement` is a steep plane (0.4 m/m east, 0.25 m/m north). At z11 one DEM pixel is 76.4 m, so a half-pixel
  placement error moves a height by at least 9.6 m. That is 8.7 times the 1.1 m tolerance, and `index.html` fails the
  check if the ratio drops below 3. This check is asserted on MapLibre 6.21.0 only.
  On 5.24.1 it is reported without pass or fail (`result.pass` is `null`).

## Run it

1. Build the fixture (repo Python with the `pyrx` dependencies):
   `.venv-pyrx/bin/python docs/tests/clients/terrain/build_fixture.py`
   This writes `out/*.pmtiles` (git-ignored) and `expected.json`.
2. Serve the folder. PMTiles reads byte ranges, which `python -m http.server` does not support, so use the
   bundled stdlib server: `python3 docs/tests/clients/terrain/serve.py 8765`
3. Open `http://127.0.0.1:8765/index.html?enc=terrain-rgb` in Chrome. Repeat with `enc=terrarium` and `dem=placement`.
   Wait for the page title to become `done`, then read `window.__result` (`pass`, `maxAbsDiff`, `loadedTileZooms`, `points`).
   Add `&ml=5` to use the pinned MapLibre 5 build (default is the pinned 6 build).
   Add `&explicit=0` to leave `encoding` out of the source and rely on the archive metadata alone.
4. Stop the server.

The pages load MapLibre GL JS and PMTiles from `cdn.jsdelivr.net`, so the browser needs internet access.

## Screenshot

`?enc=terrain-rgb&dem=scenic&pitch=45` draws a rugged DEM (also built by `build_fixture.py`) as a hillshade over 3D
terrain. That view is for the documentation image and is not checked for heights.

## Findings worth knowing

- MapLibre does not read `encoding` from the PMTiles metadata (pmtiles 4.5.0 does not forward it). The `raster-dem`
  source must set it. A Terrarium archive loaded without `encoding` decodes as Terrain-RGB and gives heights around 828 000 m.
- `queryTerrainElevation` returns metres times the terrain exaggeration, with no other offset. The page divides by it.
- MapLibre queries at the DEM tile zoom it shows (z11 here, the floor of the map zoom), not at the archive maximum zoom (z12).
- MapLibre 5.24.1 appears to sample about one pixel off: on the steep plane it returns the height of the point one DEM
  pixel east and one pixel south, a constant +11.5 m (0.4 - 0.25 = 0.15 m/m x 76.4 m). The conclusion comes from a fit
  against the decoded tiles, not from the MapLibre source. 6.21.0 matches within 0.17 m.

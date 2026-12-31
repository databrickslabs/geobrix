# Strata app

The presenter app for the Strata showcase: an explainer and a live demo in one. A path of topics, each a sequence of three kinds of step:

- **Architecture**: the whole stage, no map. A diagram opens fully built (its last reveal) and the arrow goes straight on; with **Build diagrams step by step** on, the reveals inside the step count as steps.
- **The scenario** (`architecture-scenario`, the first step of the talk): what the showcase is, one line for each topic (each a link that jumps to the topic's first shown step, tagged Databricks and GeoBrix), and the data in play. The words are the `scenario` block of its explainer; the data line is the `all` row of `scale_summary`, the one the header chip reads, so it moves with the table. Its hood card names the wells, gauges, vector layers and raster kinds of the example, and a test ties each to its fixture.
- **Live map**: the map is on, the explainer shrinks to a caption, and the camera flies to the step's view. The camera keeps its last view across other steps.
- **Live panel**: a data view. It sits over a dimmed map when `over_map` is set.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

This example is part of the [Strata: a spatial showcase on Databricks](https://databrickslabs.github.io/geobrix/docs/notebooks/strata) example.

The app is a showcase of Databricks platform capabilities: Databricks Apps (AppKit), a SQL warehouse, Lakehouse//RT (Public Preview), Lakebase, Genie Agents and Unity Catalog. It reads the tables, tiles and Unity Catalog functions that GeoBrix built in the Strata Lakeflow bundle. Its Genie Agent calls the GeoBrix raster functions through the `raster_values_at_points` Unity Catalog function.

### Compute and products

- Compute: A Databricks App and a SQL warehouse.
- Products: Databricks Apps, Unity Catalog

### How to run

1. Run the Strata Lakeflow bundle so that its tables exist.
2. Copy `databricks.env.example` to `databricks.env` and fill in your values.
3. Build the drawer sources with `pnpm --dir examples/apps/strata install && pnpm --dir examples/apps/strata extract`.
4. Deploy the app with the bundle in `examples/apps/strata`, or let the Lakeflow bundle's `run` target deploy it.
<!-- END GENERATED what-this-shows -->

## Keys

| Key | Does |
|---|---|
| Left, Right | Previous and next step (PageUp and PageDown work for a clicker). A held key fires once. |
| E | Jump between the topic's first architecture step and its first live step |
| U | Open or close "under the hood" |
| T | Show or hide the timer (hidden at first; `?timer=1` starts it shown) |
| R | Switch between live and recorded |

The footer names the step in view by its label and its place in the topic (`3D terrain · 3 of 10`), and its dots are the topic's steps. By default every diagram opens fully built, so each step is one dot and the arrows go from step to step. The ⋯ menu in the header has a **Build diagrams step by step** switch (off by default, kept in the browser across a reload and through Clear cache): on, a step that builds in parts has a smaller dot for each part after the first (click one to jump to that part), the arrows build it a part at a time, and its own dot pulses until it is fully built. The presenter menu (Shift+P) has a Skim switch (kept in the browser across a reload): while it is on, the arrows skip the steps that `content/acts.yaml` marks `skim: true`; a dot click, E and U still reach them.

The URL hash follows the current step as `#<topic>/<step>`, both as the viewer reads them in link form (`#raster/3d-terrain`, `#engines/app-serving`), so a link opens that step. A link to a step the cut hides opens the next shown step, with a note and a **Show it** button; a step name the topic does not have opens the topic's first step and says so.

### Tailor the talk

The ⋯ menu's **Tailor the talk…** shows and hides whole topics and single steps for an audience or a time slot. Hiding is presentation only: the data, the pipelines and what a step does do not change, and every step works on its own. A topic's switch is on, off or mixed (some of its steps hidden); **Only** shows that topic alone; **Show all** brings everything back; the last step left on cannot be switched off. Changes apply at once: the tabs, the footer's dots and positions, the arrows, the timer and the presenter menu's totals follow the cut, and the ⋯ button says how many steps are hidden. A quiet line in the dialog gives the critical path and the full run of what is shown, against the whole talk's.

**Save as preset…** keeps a cut by name (a name in use asks before it is replaced). The cut and the presets stay in the browser across a reload and through Clear cache (as step ids, so a renamed label keeps its cut). **Copy link** copies the page's address with the cut as `?cut=`, the hidden topics and steps by their link names (`?cut=telemetry,raster/micro-relief`). Opening it applies the cut, keeps it as the current one and takes the param out of the address; a name the talk does not have is left out and named in the note, and a link that would hide everything shows the whole talk.

## Content

- `content/acts.yaml`: the running order. Each step has an id, a kind, a title, an explainer key and, by kind, a diagram, a panel or a view.
- `content/explainers.yaml`: the copy. A headline (words in asterisks take the gradient), a lead, and claims. Each claim carries a public source URL and a `reviewed` date.
- A step with `aoi_switch: true` (the raster stats and the engine comparison) shows the two-lease switch, "Lease A: basin floor" and "Lease B: Pecos breaks" (`config/hero_aoi.json`, `config/escarpment_aoi.json`; each is the land task's `HERO_AOI_WKT` or `ESCARPMENT_AOI_WKT`). The map flies to the lease chosen, the engine map shows that lease's wells, and the burst's simulated users click inside it. **Draw an area** (beside the switch, on the raster-stats step and the engine map step) lets the presenter draw their own lease: click corners, double-click or click the first corner to finish, Backspace takes back a corner, Esc cancels, and the arrows do not change steps while drawing. A drawn outline must not cross itself, must be under 100 km², and no side of its box may be over 0.25 degrees (about 25 km: the raster read covers the box); it is checked on the map and again on the server (`validateDrawnAoi`, also for a Lakebase save that is not one of the two leases). Only the current AOI is outlined bright; the other lease and a drawn area that is not current are thin and dim, and the draft is blue. The map frames a drawn area in the room the explainer panel leaves. It becomes the current AOI: the screening report runs `screen_aoi(aoi_wkt)` with no name and reads the rasters live (about 15 s), the burst takes it as `aoi_wkt`, the wells layer follows it, and it can be saved to Lakebase. A drawn area has no recording, so in recorded mode the app says it needs live mode (R) and the leases keep working. The stats are one `SELECT` of the precomputed table `aoi_raster_stats_preset` (`config/queries/aoi_stats_preset.sql`), so they answer at once; the screening report passes the lease's name to `screen_aoi(aoi_wkt, aoi_name)`.
- A step's `drawer` lists repo files to show under the hood. `scripts/extract_sources.mjs` copies the marked lines into `client/src/generated/sources.json`. A missing file or marker fails `pnpm build`. The Apps build runs on compute that has the app folder and nothing above it, so it reads the drawer's code from the shipped `sources.json`, never from repo paths: `gbx:app:deploy` runs `pnpm build` on the developer machine (which extracts), and the bundle syncs the generated file. The build checks `content/acts.yaml` (seconds, minutes, targets, a snippet for every drawer entry) against it, and a missing file stops the build with a message that names `pnpm extract`.

- A step with `lease: hero` or `lease: escarpment` is about that lease: entering it chooses the lease on the switch, and its view frames it. The ground is steep on Lease B (the Pecos breaks), so the terrain, slope and viewshed beats name it; Lease A (the hero) is flat, and the change detection and the operators are on it. A test maps every raster step to its lease and checks the copy.
- A card on the GeoBrix side shows the GeoBrix call it stands for: its step needs a drawer entry with no target (file, start, lang), and the build fails without one. Fact tiles read on their own (`2.0 s preset-lease report`, not `2.0 s report`).

Panels that are not built yet show a small "coming" note in dev builds only.

## Diagrams

`client/src/diagrams/` holds one React SVG component per architecture diagram. A step names its diagram in `acts.yaml`, and `client/src/registry.tsx` maps the name to the component.

- An architecture step scales to fit down to a 1280 px wide window. A narrower window scrolls.
- Diagram text is at least 13 px rendered at 1280 wide and 16 px at 1920 (in between on a line). `diagrams/fitText.ts` lifts every label to that floor when the drawing is shown and, where the larger words no longer fit beside each other or in their card, cuts the least important (a bold name outlasts a plain detail; `data-keep` on a `<text>` keeps it). Mark the words that must never go with `data-keep`; `e2e/diagramText.spec.ts` measures every reveal of every diagram (step by step) and the last reveal of each as it opens by default. The e2e `openApp` helper turns step by step on for a first visit, so the specs that walk the reveals keep doing so; `stepByStep: false` gives the default.
- A diagram draws up to the reveal stage it is given. Anything past that stage is `display: none`, so it animates in when the stage shows. Each step's `reveals` count must match the stages the diagram uses; a test checks that every reveal shows something.
- The SVGs keep their dark-stage colours as attributes. `client/src/styles/diagrams.css` remaps them in the light theme, so a new colour needs a rule there.
- Motion uses the shared classes (`reveal`, `draw`, `pulse`). Reduced motion turns them off and hides the moving dots.
- Logos are the projects' own files, linked to the project sites. See `client/src/diagrams/LOGOS.md` before adding one.
- `open-spatial-types` is the diagram of the `reg-types` step.

## Run

```bash
bash scripts/commands/gbx-app-dev.sh --app strata --client-only   # the shell alone, no workspace
bash scripts/commands/gbx-app-dev.sh --app strata --live --profile <profile>  # the real server against the workspace, read-only (:3102, client :5174)
pnpm dev:fixtures                                                 # a fixture server on 3101: tiles, engines, replay, Lakebase, Genie
```

`pnpm dev:fixtures` serves fakes with set delays. `curl 'localhost:3101/dev/engine?rt=3000&screen=3000&lookup=300'` changes them. `lack=rt:naip,dbsql:change` makes an engine lack a tileset (`lack=none` clears it; empty the server's caches with `POST /api/admin/cache/clear` first), to see the fallback strip. Run the client against it with `PORT=3101 gbx-app-dev.sh --app strata --client-only`. `scripts/make_fixtures.py` rebuilds the fixtures (from `config/*_aoi.json` and `scripts/fixture_wells.json`); `scripts/fixtures_from_dev.py` re-pulls the wells and the screening reports with read-only SELECTs. `fixtures/README.md` says which numbers wait for the integration rerun.

### Three ways to run

The header says which one you are on, in a chip beside "Data in play": the server reports it (`GET /api/mode`). A deployed app shows no chip.

| | Local fixtures | Local live | Deployed |
|---|---|---|---|
| Chip | Local · fixtures | Local · live (dev workspace) | none |
| Start | `pnpm dev:fixtures` (:3101), and the client with `PORT=3101 gbx-app-dev.sh --app strata --client-only` (:5173) | `gbx-app-dev.sh --app strata --live --profile <name>` (server :3102, client :5174) | `gbx:app:deploy` |
| What runs | Fakes with set delays and the committed fixture tiles | The real server on your laptop, with your code and no deploy, against the dev workspace: its warehouses, RT, Lakebase and Volume | The app on Databricks Apps |
| Use it for | Layout, copy and flow work; the fallback and failure beats; no workspace needed | Checking a server or query change against real data and real engines before a deploy | The talk and the in-region timings |
| It cannot show | Real data, real engines or real timings | Grant gaps: it runs as you, not as the app's service principal. In-region timings: every call crosses the laptop's network, about 100 ms each | Your unsaved code |

Local live is read-only unless you add `--allow-writes`. Saving an AOI to Lakebase, the replay into Delta and recordings to the Volume then answer 403 with the reason, and the page shows it as a toast. Reads and the local cache clear are not affected. `--port` and `--client-port` change the ports; they refuse 3000, 3101 and 5173. Fill `databricks.env` (git-ignored) from the dev app's resources; it holds names and ids only, and the CLI profile signs in.

Copy `databricks.env.example` to `databricks.env` for the full run. Fill in `databricks.override.yml` from its example, then deploy:

```bash
gbx:app:deploy --app strata --profile <profile> --target dev   # rehearses, and may write recordings
gbx:app:deploy --app strata --profile <profile> --target run   # the talk: no rehearsal, the volume read only
```

Clear the app's caches (the server's tiles, archive ranges, tables and recordings it holds) without a restart: `gbx:app:clear-cache --app strata --profile <profile> [--target run]`. It sends `POST /api/admin/cache/clear` with the profile's OAuth token and prints what each cache dropped. In the app, the ⋯ menu beside the theme toggle in the header has **Clear cache**: it does the same on the server, then gives every tile and archive URL a new cache epoch (`?ce=`, kept across a reload) so the browser's HTTP cache is skipped, reloads the map's sources, and removes the app's own localStorage keys except the theme and the presenter's settings. A toast says what was cleared.

On the workspace the talk runs from, the Lakeflow bundle's `run` target deploys the app instead: its setup job reads this bundle file, fills the ids it made (the warehouse, Lakebase, the Genie space) and deploys the copy of this folder the bundle uploads. See `examples/notebooks/strata/PRESENTER.md`. Deploy one or the other to a workspace, not both: they manage the same app.

## Configuration

The app's command and environment are in the bundle, `databricks.yml` (`resources.apps.strata.config`), next to the resources they read. There is no `app.yaml`: a bundle config replaces the whole of its env.

- `STRATA_DATA_VOLUME` is the data-volume resource. The catalog, the schema and `<volume>/tiles` follow from its path. `STRATA_CATALOG`, `STRATA_SCHEMA` and `STRATA_TILES_DIR` override them.
- `STRATA_WAREHOUSE_ID` and `STRATA_RT_WAREHOUSE_ID` are the SQL warehouse and the Lakehouse RT (Public Preview) warehouse.
- `STRATA_RT_RECORDING` (bundle variable `rt_recording`) is for a workspace without Lakehouse//RT (Public Preview): the name of a recording made where RT runs. The app answers the RT calls (the lookup burst, the RT tiles, an RT screening read) from it in live mode, and every other call stays live. An RT tile the recording lacks comes from the Volume, marked as a fallback. Empty runs RT live.
- Bundle variables in `databricks.override.yml`: `catalog`, `schema`, `volume`, `warehouse_id`, `rt_warehouse_id`, `genie_space_id`, `lakebase_branch` and `lakebase_database`.
- `STRATA_REPLAY_FILE` names the replay file. By default it is the newest `usgs_*.jsonl` in `<volume>/replay`. `STRATA_ZEROBUS_ENDPOINT` is needed only when the workspace cannot supply it.
- `STRATA_BURST_MAX_USERS` and `STRATA_BURST_MAX_SECONDS` cap the burst (100 and 30 by default).
- `STRATA_LAKEBASE_SCHEMA` (bundle variable `lakebase_schema`, default `public`) is the Postgres schema of `saved_aoi`, `annotation` and the synced tables; every query names it. The Lakeflow bundle's run target keeps them in `strata_lb`.
- `STRATA_LAKEBASE_WELLS_TABLE` and `STRATA_LAKEBASE_WKB_COLUMN` name the synced wells table and its WKB column. `LAKEBASE_ENDPOINT` comes from the `postgres` resource.

The app's service principal needs these grants. The bundle's resources give the first two when it deploys.

- `CAN USE` on both warehouses, and `READ VOLUME` on the data volume.
- `USE CATALOG` and `USE SCHEMA` on the Strata schema, and `SELECT` on its tables, including `telemetry_raw`.
- `MODIFY` on `telemetry_raw`, because the replay signs in as the app's own service principal.
- `EXECUTE` on `aoi_raster_stats`, `screen_aoi`, `assets_near` and `latest_readings`.
- In Lakebase, `USAGE` on the Postgres schema, `SELECT` and `INSERT` on `saved_aoi`, `USAGE` on its id sequence, and `SELECT` on the synced wells table.

## Map and tiles

The Tiles select in the footer switches the map between the Volume archive, DBSQL, Lakehouse RT (Public Preview) and Lakebase.

- **What serves the map is always on screen.** A badge on the map names the engine, its median tile time and how many tiles each source served since the select (or the fallback switch, or the step) last changed. Each tile layer of the legend says what serves it (`Lakehouse RT` (Public Preview), `Volume (fallback)`, `no tiles: missing`); a layer drawn from a query says which (`query: DBSQL`), and the wells and viewshed entries say which part does not follow the select. A click on the badge opens the engine card: the endpoint or object, the identity, the grants, the protocol, the query, a snippet and the live state of the warehouses and the Lakebase compute (`GET /api/engines/connect`, from the app's own configuration; no token, secret or password is ever in it).
- **The Volume stands in, and says so.** An engine that takes over 1.5 s is skipped for 5 s, and a tile it has no row for, or an engine the app is not connected to, is served from the Volume (`x-strata-source: volume;fallback=<timeout|error|missing|unsupported|unconfigured>`). The strip under the badge says it in words ("Fell back to Volume: the tile is not in the engine's table, 38 tiles, naip") and stays 10 s after the last tile that needed it; a later good tile does not clear it. An engine is asked once whether it has a tileset, and a tile it lacks once; the answers are kept for the cache time.
- **The fallback is the presenter's choice, and starts off.** `FALLBACK_DEFAULT_ON` (`client/src/map/engineState.ts`) is `false`: the map shows what the selected engine served, and a tile it cannot give is a gap (the route answers an empty tile or a 408/424 with `x-strata-source: <engine>;failed=<reason>`, sent when the page sends `x-strata-fallback: off`). When tiles of the view are missing, a message on the map says what is wrong with the engine named, per reason ("<engine> is slow here: 3 of 24 tiles took over 1.5 s", "DBSQL has no naip_aoi_s tileset", "Lakebase is unavailable") and offers **Wait for the engine** (the message becomes a chip that follows the tiles, and the slow or failed tilesets are asked for again after the 5 s cool-down and less and less often; a tileset the engine lacks is not asked for again), **Fill the gaps from the Volume (PMTiles)** (the fallback goes on and the strip below says what the Volume stood in for) or **Use another engine**. The footer's *Fallback on/off* switch does the same by hand. While it waits, the chip says what the engine is waiting on, not just that tiles are slow: it asks the app what the engine is doing (`GET /api/engines/state?source=dbsql|rt|lakebase`, one read of the warehouse or the Lakebase compute, kept 5 s, never made in a recording) on the same cadence as the retries, and counts the seconds since the switch. A warehouse that is starting or stopped reads "DBSQL: the warehouse is starting, waiting on its first answer · 42 s (36 tiles waiting)", a Lakebase compute that is waking or idle "Lakebase: the compute is waking up · 12 s (8 tiles waiting)", an engine that is up but has served nothing yet "DBSQL: waiting on the first answer · 18 s (36 tiles)", and one that has served some tiles stays "DBSQL: 12 tiles still slow". When it is up and every tile lands the chip says "DBSQL: ready, all tiles served" for a few seconds. With the Volume standing in (the fallback on) the same words show while the strip says tiles fell back, ending "showing Volume tiles meanwhile". The count is of the view the presenter is in: when the map stops moving, the tiles of a part of it that was left (a pan, a zoom) are no longer waited on, and an engine that has served nothing is never said to be ready. In a recording the chip keeps its plain words. The legend says what served each layer, `no tiles: <reason>` where nothing did.
- **Lakebase serves the tiles, byte for byte.** The tile tables are synced to Postgres by the serving task's `lakebase` step (`tiles_mvt_sync`, `scale_tiles_naip_sync` ..., one for each table of `config/tile_catalog.json` the workspace has; key `(tileset, tile_id)`, and `(tileset, year, tile_id)` for the timelapse) and a tile is a read by key, `WHERE tileset = $1 AND tile_id = ANY($2)`, one statement for the tiles of a view that arrive together. The bytes equal DBSQL's and Lakehouse//RT (Public Preview)'s (`pnpm probe:engines` checks). `STRATA_LAKEBASE_TILES=postgis` makes the wells (from zoom 10) and the HUC-12 watersheds (from zoom 11) of `vector_basin` with PostGIS `ST_AsMVT` instead, from `wells_sync` and `aoi_watersheds_sync` (`STRATA_LAKEBASE_WATERSHEDS_TABLE` names the second); the Volume's tile supplies the other layers. Those tiles are generated, not the stored GeoBrix tiles, so edges and simplification differ.
- An engine tile missing from `strata.tiles` is served from the Volume (`x-strata-source: volume;fallback=missing`). The view reads every tile table, the scale tier's included; `config/tile_catalog.json` lists each tileset and its table, and a test in each of the app and the lakeflow bundle keeps it equal to the code.
- `pnpm probe:engines -- --profile <profile>` asks a deployed app for a few tiles of each tileset from every engine and prints the time, the fallbacks and whether the bytes equal the Volume's (read-only; exit 1 on a fallback or a difference).
- **The page keeps the tiles it read while one serving system reads them.** A step change does not drop them: going back to a step, or on to one that reads the same tileset, asks the server for nothing. They are held in the page's memory by their bytes (200 MB, least recently used out first), never written anywhere (no IndexedDB, Cache API, localStorage or HTTP cache), and keyed by the Tiles source, the fallback setting and the tile. Changing the footer's **Tiles** source or the **Fallback** switch, and **Clear cache**, empty them; the source is then read from itself: the page tells the server (`POST /api/admin/serving/<source>/evict`) to empty its tiles for that source (its tile LRU, and for the Volume the tile bytes of its range cache; the archives' headers and directories stay), and the first tile waits for that. That empties a cache the whole server shares, which is fine for one presenter. The footer's p50 and the badge's are of the tiles the source itself read; a tile held by the page or answered from the server's cache (`x-strata-cache: hit`) is counted and said apart (`p50 9 ms · 40 from cache`), never in the median. The three-engine comparison does not read tiles: its times are taken at the server from the request to the answer, and nothing it measures is cached.
- Tiles, archive headers and resolved layers are cached for 10 minutes, so a rebuilt tileset shows up without a restart. **Clear cache** (see Run) empties them at once. Every server cache registers itself in `server/cache/registry.ts`, and `server/__tests__/cache.clear.test.ts` fails for a file that keeps state and is not listed there (the client has the same in `client/src/cache/`).
- The routes are `/api/tiles/:source/:tileset/:z/:x/:y` and `/api/pmtiles/<tileset>.pmtiles`, which supports range requests.

### Zoom, legend and tooltips

- The zoom readout under the zoom buttons and the level-of-detail legend follow the live camera (`map/liveCamera.ts`, published once a frame from the map's move events), not the step's starting view; the legend highlights the band the map draws from (whole zoom levels: 13.99 is level 13). Moving the map never snaps either back.
- **The legend is a list of switches.** Each step's `story` (`acts.yaml`) names the layers that are its point and `context` the ground they stand on; the legend groups its entries as "The point of this step", "Supporting" (the rest) and "Context". Every entry has a switch (`role="switch"`): a hidden layer is dimmed, struck through and tagged "hidden", the header says "N hidden", and **Show all layers** brings them back. The state is per step: a new step, or Back, shows everything. A hidden layer is asked for no tiles. What the map draws apart from its style layers is switched through `DRAWN_PARTS` (`map/layers.ts`): the wells and the viewshed's pad on the deck, the gauges, the two counties, the older flight under the swipe and the 3D terrain (the switch flattens the ground to 0x, with an ease). With the imagery off the Esri photo goes too and the theme's gray canvas shows. A legend tooltip opens beside the legend, not over its entries.
- A feature on the map has a tooltip on hover (`map/featureCards.ts`: a title and at most three rows from the tile's own fields; a missing value reads "—", a well with no operator on record reads "not on file") and a pinned popup on click, with the under-the-hood marker of its layer where it has an entry. Wells and gauges drawn by deck.gl are picked the same way. A raster layer covers the whole map, so it has no tooltip: a click on it pins a card that says which layer it is and what it shows (for the viewshed, what the pixel under the click says).
- Every control with a `data-tip` (or a `title`, which is taken over) has one tooltip for the whole page (`shell/TipLayer.tsx`): the same words on hover and on keyboard focus, `aria-describedby` on the control while it shows, never in the way of the mouse. The first line is the label, the next lines (up to three) are values.
- `?e2e=1` puts the map on `window.__strataMap` (as the dev server does); the tests read it.
- `STRATA_PMTILES_DIR` serves the vector archive from another folder (a real `vector_basin.pmtiles`) in the dev server, for checks against real tiles. The committed `fixtures/*.pmtiles` are small synthetic copies with the real tiles' field names; never commit the real archive.

### 3D terrain, change, viewshed and contours (the Raster topic)

- **3D terrain** (`ras-terrain`, Lease B): the heights are drawn `TERRAIN_EXAGGERATION` (5) times taller, which the step says and a test keeps equal; it opens at pitch 70 (the ceiling is 75) from over Red Bluff Reservoir, looking east-south-east at the lease with the breaks between. `scripts/measure_terrain.mjs` measures the frame time while tilting and turning and the tiles asked for, against a server with the real tiles and a browser with a GPU. the `terrain` tileset is terrain-RGB (the archive's metadata says `encoding: mapbox`; the server passes it on in `/api/tiles/info`). A `raster-dem` source and `map.setTerrain` lift the ground, the NAIP photo drapes over it, and a small control tilts and turns the map. deck.gl's overlay cannot run on a lifted map, so it is taken off while the terrain is on and a new one put on after. The committed `fixtures/terrain.pmtiles` is a synthetic z8-12 stand-in (**refresh at integration**).

- **Before and after** (`ras-change`, Lease A): the `naip_2012` tileset (the older flight, by the same pyramid as `naip`) is drawn by a **second MapLibre map** that sits over the first, above its picture and below the deck.gl dots. It takes no mouse, follows the first map on every `move` (`jumpTo`), and is cut with CSS `clip-path` at the swipe handle: a slider (drag it, or Tab to it and use the arrow keys, Home and End; the presenter's arrow keys stay the steps' until the handle has the focus). The `change` tileset (MVT, layer `change`, with `id`, `acres`, `is_pad`, `has_well_100m`) is drawn over the newer flight; a pad with no well record within 100 m is gold. The tooltip reads the acres from the tile, and the two flights and the metres to the nearest well from the `change_polygons` table by `id` (the loader fetches those rows with the layer set: `config/queries/change_polygons.sql`). The card shows the three numbers of `change_summary` for `hero`, and states the size they were found in (`SIZE_KEYS.change`, from `scale_stats`). The committed `fixtures/naip_2012.pmtiles` and `fixtures/change.pmtiles` are synthetic (the real ids and acres of `queries/change_polygons.json`, placed around the lease; **refresh at integration**); the queries' fixtures are real reads (`scripts/fixtures_from_dev.py --only raster`).

- **Viewshed** (`ras-viewshed`, Lease B): the `viewshed` tileset is one colour over the ground that can see the proposed pad (clear elsewhere), drawn over shaded relief (`relief`: a hillshade of the terrain-RGB tiles, which cover the whole basin, so no edge of a smaller hillshade window shows). The ring the viewshed was computed in is drawn, and what is beyond it is dimmed; the camera frames the whole ring. The pad is a dot with a card of its own (its id, the ground it stands on, the area it is seen from); the tooltip reads the pixel of the viewshed tile under the cursor (`map/viewshedSample.ts`): on a coloured pixel it says the acres that can see the pad, the height of the structure and the reach, on a clear pixel inside the ring "Not visible from the pad", and outside the ring nothing. All of it is the one row of `viewshed_summary` (`config/queries/viewshed_summary.sql`; the geometry is read as `pad_lon` and `pad_lat`). The card shows the same numbers and the size they were found in (`SIZE_KEYS.viewshed`: the DEM clip and the regions it was cut into). The committed `fixtures/viewshed.pmtiles` is a stand-in made by line of sight over the synthetic DEM (**refresh at integration**).

- **From pixels to the map** (`ras-pipeline`, the last step of the Raster topic, three reveals): five columns for the steps the topic ran (land, operate, products, tiles, serve), with the names the pipeline really uses. A column is a drawer target: its card points at the code that does it (`naip_product_call`, `made_by`, `dem_product_call`, `contours_tiles_call`, `measure`). The words are 14 units or more and are listed in `e2e/diagramText.spec.ts` (`MUST_SHOW`), which fails if one is cut at 1280 or 1920 wide.

- **Contours and elevation bands** (the "Photo, lines and bands" choice of the Heights switch on `ras-terrain`, Lease B): the 3D step's switch shows the photo alone or with the lines and bands over it (the switch's `layer` may name several layers with commas). The `contours` tileset has four tile layers (`contour_50m` and `isoband_200m` over the basin, `contour_10m` and `isoband_50m` over the leases), drawn as two layer defs, `isobands` under the hillshade-lit lines and `contours` over them; the basin's step gives way to the lease's at zoom 12. A tooltip says a line's height, step and whether it is a heavy line (`major`), or a band's two heights. The committed `fixtures/contours.pmtiles` is made by `contourpy` over the synthetic DEM (**refresh at integration**); a test pins the tile fields to the terrain task's.


- **The whole of Loving and Ward, changed** (`ras-scale-change`, after the Lease A swipe): the same change chain over two counties. The headline is the one row of `scale_change_summary` (acres, new pads, pads with no well record within 100 m, the input bytes and the two flights; the wall-clock and compute minutes under it): every number is the table's. The map layer is the `change_aoi_s` tileset (z10-16, 20 MB on the Volume, served whole by the live app); below z10 there are no tiles, so a data layer draws the two counties' outlines and a dot for each polygon (`scale_change_centroids`, `scale_aoi_s_outline`) until the tiles take over. The tooltip is the lease's: acres from the tile, the flights and the nearest well from `scale_change_polygons_meta` by id. `slope_aoi_s` and `terrain_aoi_s` (the slope PNG and the terrain-RGB of the counties) are optional layers of the step: drawn when their archives exist, silently absent until then. The committed `fixtures/change_aoi_s.pmtiles` is a real window cut by the touch rule (`fixtures/README.md`: the frames of the step's view and of both its close views, Loving and then Ward, at the 1280 and 1920 stage sizes), so it follows `content/acts.yaml`, not the densest tile; `fixtures_from_dev.py --only scale-change` reads the summary, the outlines, the centroids and the table rows of the window box the cut writes to `fixtures/change_aoi_s_window.json`.

- **Sample windows.** A recorded run holds a window of some tilesets (every fixture archive but the basin's: the archive's metadata says `strata_window`, and `/api/tiles/info` passes it on as `window`). The window must hold every frame the talk shows: `e2e/tilewindows.spec.ts` goes to the `view` of every map step and to its `zoom_in` (a step may name a closer view in `acts.yaml`), at 1280 and 1920 wide, and fails if the frame runs past the box of any window the map draws from. The windows are sized for that (the escarpment's 0.4 degrees round the lease, and 0.6 for the terrain and the viewshed, whose steps frame a 10 km ring). A map pushed past a window in a recorded run says so in a small note at the top ("Sample window: the recorded tiles cover part of the map"). The e2e recording is 1.07 MB of its 1.25 MB cap (the change table holds both leases' polygons). The kept rehearsal recording, made on the workspace, has the full archives.

### Basemap

Under the data layers the map shows a keyless Esri raster basemap: World Light Gray Base on the light theme, World Dark Gray Base on the dark one. The Basemap select in the footer switches to World Imagery or World Topo; that choice stays when the theme changes, and across a reload (it is kept in the browser's local storage); Gray follows the theme again.

- The browser fetches the tiles straight from `services.arcgisonline.com`; they do not pass through the app server, so recorded mode does not touch them. The gray canvases stop at level 16 and the map stretches that level past it.
- The attribution control shows "Powered by Esri" and the credit the service names. Keep it on screen: the provider's terms ask for it.
- The app sets no Content-Security-Policy of its own, and neither does AppKit. If your workspace or proxy enforces one, allow `https://services.arcgisonline.com` in `img-src` and `connect-src`, and nothing else.
- If the provider cannot be reached (an offline room, a blocked network), the first tile that fails raises one console warning, the map shows the plain stage background, and the data layers keep working. The provider is left alone for 30 s, then the next tile tries again.

**The NAIP timelapse is one tile series.** The Lakeflow job writes the flights of Lease A as `tiles/naip_lease_a/<year>.pmtiles`, with `series.json` as the root. At start the page reads the root once from `/api/pmtiles/naip_lease_a/series.json`. The root lists the flights, and the page draws one true-colour layer for each. Without a root, the page keeps the seven flights it starts with. The tile routes still name a flight `naip_lease_a_<year>`: the server maps that name to the step archive through `config/tile_catalog.json`. That catalog, and the tile types in `server/routes/strata.ts`, still list each year, so a new vintage needs a row and a type there too. An engine reads the flight from the table `scale_tiles_timelapse` by its DATE column `vintage`. The per-year archives from earlier runs stay on the Volume and are not read.

## Telemetry, engines, Lakebase and the agent

- **Replay.** `POST /api/replay/start`, `/stop` and `GET /status` push recorded gauge readings into Delta through Zerobus. One replay runs per process. The dots on the map follow the live readings.
- **Engines.** `POST /api/engines/screen` runs the screening report on a SQL warehouse. `POST /api/engines/burst` sends paced lookups to Lakehouse RT (Public Preview) and reports p50, p95 and queries per second; `aoi_name` (`hero` or `escarpment`) picks the lease the lookups fall in. A report for a drawn area, with no `aoi_name`, reads the rasters live (about 15 s warm, up to a minute cold), and the card says so while it runs.
- **Lakebase.** `POST /api/lakebase/aoi` saves an area of interest, and `POST /api/lakebase/postgis` counts wells in it with PostGIS.
- **Agent.** The Genie Agent dock asks the question in `explainers.yaml` through the AppKit Genie route. It starts with the gauge question where the workspace has gauge readings (`start: [q1, q12, q3]` in `explainers.yaml`: the first chip that shows and has what it reads, so the scale question without readings and the static q3 where the scale tier is not built either); the Genie Agent is a dock in the map, minimized on every map step and open on the Genie step (`agent/GenieDock.tsx`), and an answer goes on the map as it comes: a focus on a layer the step draws, or a layer of its own; the question about one lease is a follow-up button: the new pads since 2012 with no well within 100 m and how far each is from the nearest pipeline (nine on each lease, from the change tables). Above the box a row of question chips asks each of twelve validated questions with one click (their list is `agent-genie.questions` in `explainers.yaml`; the presenter's runbook lists what each shows and how long it takes). A follow-up chip continues the conversation of the question it follows, and the chip for the scale tier shows only where the scale tables are built. The last step of the topic, "Agents and tools", draws what runs here and what Databricks offers around it (MCP servers, your own agents, Unity Gateway); the numbers it states are counted from the GeoBrix manifest and the Genie space when the app is built.
- **How the app serves the map** (`eng-app`, the third step of the Engines topic, four reveals): the browser, the app server (a Databricks App that runs as its own service principal) and the five resources `databricks.yml` grants it; then a Volume tile, which the browser's PMTiles reader turns into a byte range of one file that the server reads through the Files API (`/api/pmtiles/<tileset>.pmtiles`, `server/tiles/rangeCache.ts` keeps the ranges by archive version); then the tile route that reads the warehouse, RT or Lakebase instead and names its source in `x-strata-source`; then the batch (`server/tiles/batcher.ts`), the tiles in view first (`server/tiles/priority.ts`) and the fallback, which is off until the presenter turns it on. The numbers it draws are the server's constants (`appServing.test.tsx`), and the Volume p50 is `fixtures/queries/tile_timings.json`, which `scripts/probe_tiles.ts --write` measures through the deployed app's own tile route (`X-Strata-Ms`, in the workspace's region). The engine map step's warehouse and RT p50s are in the same file: `--source=dbsql` and `--source=rt` read one engine alone with the fallback off, `--warmups=3 --runs=30`.
- **Basin screening** (`eng-screening`, the last step of the Engines topic). The map draws a square for each row of `scale_screening` (one query, `scale_screening_cells`: `i`, `j` and the counts; a cell's id is `c<i>_<j>` and its box is `i` and `j` times `scale_screening_run.cell_deg`) from a GeoJSON source, coloured by `classes_hit` of 8, with a tooltip of the counts. The card over the map reads its headline from `scale_screening_run` (the areas, the input bytes and rows, the seconds: never typed), lists the ten best cells of AOI-S from the table function `scale_screened('aoi_s', 10)` (a click flies the map to the cell), and reads the best cell three ways with `POST /api/screening/read` (`engine` is `dbsql`, `rt` or `lakebase`; `cell_id` must match `c<i>_<j>` and is bound as a parameter, never put in the text): the warehouse and RT read the Delta table, Lakebase its synced copy (`STRATA_LAKEBASE_SCREENING_TABLE`, default `scale_screening_sync`). Each answers with its own time, measured at the app server. The fixtures are real reads (`scripts/fixtures_from_dev.py --only screening`); the dev server fakes the three engines after a delay of their own.
- **Live queries.** `POST /api/live/query/:key` runs the queries that are asked every few seconds. It never caches.

The times shown are measured at the app server, from request to answer. The DBSQL time includes polling and any cold start.

## Under the hood, per component

U opens the drawer at the step as a whole, and so does the "Under the hood" button in the step's heading. Each component that has code behind it also has its own marker (a small `</>` chip) that opens the drawer at that component's entry; the drawer lists the step's components to move between them.

- A drawer entry in `content/acts.yaml` with a `target` and a `label` is one component's. An entry with neither is the step-level view. Several entries may share a target. No entry for a component, no marker.
- The target is an architecture diagram node (the node carries `data-target="<id>"`; the marker sits on its corner and a click on the node opens it too), a map layer (the layer's id, for the layer list at the bottom right) or a panel figure (an AOI statistic: its metric name; a panel figure renders `<HoodMark id="<id>" />`). Markers rest faint on a map or panel step and come up on hover or focus; on a diagram they are always on. SQL snippets are shown as the deployed function reads (`{{...}}` filled with the bundle's default names, `strata` and `strata_gbx`), with a note in the drawer.
- On an explain step the sheet covers the right of the stage, so the drawing moves left (or shrinks, for a wide component) while the sheet is open, and the component it is about stays in view beside it. Long lines of code scroll sideways in their block, under an always-visible bar. At 1920 the sheet is wider, its type steps up, the code takes the room that is left, and a card with no code shows its facts as large tiles.
- Adding an entry for a component that is already tagged is a change to the YAML alone. The code is pulled from the repo at build time (`start`, and `end` if given, are text on a line of the file), so it cannot drift.

## Optional private content

An optional private content file adds a step (`content/private/`, which git ignores). The server serves it only where `STRATA_PRIVATE_CONTENT=1` and the file is there; otherwise the step does not exist.

## Scale

- The top bar has a "Data in play" chip for the topic in view: its total size, rows and files, and a click opens a breakdown by asset class. The Architecture topic has a step with the same table plus the twelve longest single runs, one for each pipeline step (it says how many steps are left out). A cost the billing table could not give reads "not measured", never 0.
- The numbers come from three plain tables that the serving job's `scale_stats` step writes: `scale_stats` (one row per table, volume or tile archive: `act`, `asset_class`, `object`, `kind`, `bytes`, `rows`, `files`, `measured_at`), `scale_summary` (the totals per topic and asset class) and `bigger_runs` (the biggest run of each step: `input_bytes`, `rows`, `seconds`, `dbu`, `cost_usd`, `cost_reason`). The queries are in `config/queries/`; `scripts/make_scale_fixtures.py` writes stand-ins with the same columns, marked **refresh at integration**. A test ties each fixture to the columns its query selects.
- Every performance number states the size of the data it ran over, from those tables and never typed (`client/src/scale/model.ts`, `SIZE_KEYS`): the footer tile time and the tile card ("1 of 316,340 tiles"), the engine latencies, the burst and the lakebase count, and every fact tile that is a time (`size:` on the fact in the YAML; the build fails on a time with no size). Where a table has no row the size reads "size not measured".

## Timing the talk

Each step in `content/acts.yaml` has `seconds`, the honest time to land it (what is said, plus any wait the app makes). A topic's minutes are derived from its steps, so the script does not write them; `pnpm build` and `pnpm check:acts` fail when a step has no seconds or a topic still writes minutes that disagree.

- The **critical path** is every step that is not `skim: true`: the major points, in the time they take. The **full run** adds the skim steps.
- The presenter menu (Shift+P) shows both totals. With the timer on (T, or `?timer=1`) it also shows the time used and the critical-path time left from the step in view, and whether the talk is ahead or behind. The footer keeps only the timer, which counts against the critical path.
- Dwell is kept in live mode only: the app reports the step in view only while live, so a stretch walked in recorded mode is credited to the step shown before it when the presenter goes live again.
- A rehearsal (the dev target, `STRATA_REHEARSAL=1`) keeps one dwell entry per step in its recording: when the step came into view and when it left (`*.d.json`; the app tells the server which step is in view while live). Dwell is never played back.
- `pnpm timing <recording>` prints each step's planned and rehearsed seconds, the difference, and the critical-path and full totals. The recording is a name (looked for in `STRATA_RECORDINGS_DIR`, then `e2e/fixtures/recording`) or a folder. `scripts/fixtures/rehearsal-timing/` is a small example.

## Rehearsal and recorded mode

A rehearsal records every `/api` response with the time it took, so the talk can run without the warehouses.

- The rehearsal is off unless `STRATA_REHEARSAL=1`. The bundle variable `rehearsal` sets it: `"1"` in the `dev` target, `"0"` in `run`.
- Open the presenter menu with Shift+P, or `?presenter=1`. It starts and stops a rehearsal, picks the recording and shows the timer.
- `STRATA_RECORD=1` starts a rehearsal at boot, under `<STRATA_RECORD_NAME>-<date>-<time>`. `STRATA_RECORD_OVERWRITE=1` uses and replaces the exact name.
- Recordings go to `STRATA_RECORDINGS_DIR`, a Volume path (default `<data volume>/recordings`). Each recording is capped at 50 MB. The app writes with the Files API, so it needs `WRITE_VOLUME`. A write that fails shows in the menu as an error.
- Play one back with `?recorded=<name>` or the R key. This needs no switch. Answers come after their recorded time, and a Genie stream plays with its recorded timing.
- The footer shows `recorded`. Volume tiles stay live. An engine tile that was not recorded comes from the Volume and is marked.
- Recorded mode never sends a change. The server answers a 409 to every request that is not a GET or HEAD, unless the recording holds it or it is a read-only POST. The read-only POSTs are the screening, the queries and the PostGIS count. The two other POSTs it lets through are `/api/admin/cache/clear` and `/api/admin/serving/<source>/evict`, which change only the server's memory. A Genie question the recording lacks is refused too, because it would start a conversation.
- The replay, burst and save buttons are off when there is no recording to play.
- That guarantee covers the client this app ships, which sends the recorded header on every call. A request without the header is not recorded mode.

## Tests

```bash
pnpm test --run     # Vitest; runs pnpm extract first, and builds the client to check that the map worker ships
pnpm lint
pnpm typecheck
pnpm exec playwright install chromium   # once
pnpm e2e                                # builds the client, then runs Playwright
```

`pnpm e2e` serves the built client from the fixture server in recorded mode. It needs no workspace.

- It walks every step forward and back at 1280x720 and 1920x1080, in both themes. It checks for no scrollbars and no console errors.
- It runs axe with no serious or critical violations, and checks reduced motion and the theme toggle.
- The basemap provider is never reached: `openApp` answers every request to `arcgisonline.com` with a local tile (or a failure, for the blocked-provider tests), and `pnpm e2e:fixture` makes those requests fail.
- It also walks every map step zooming 13 to 15 (readout and legend band), hovers and clicks one feature of every layer, checks the chrome tooltips on hover and focus, samples pixels along a tile edge of the federal land for a seam (and plants one, so the check is known to see it), and measures the text of every diagram reveal.
- `pnpm e2e:run` skips the build. `pnpm e2e:fixture` rebuilds the recording in `e2e/fixtures/recording/e2e/`, which must stay under 1.25 MB.

## Docs media

The Strata docs pages show this app through captured media and a facts file, never by hand.

- `pnpm docs:facts` writes `docs/src/components/strata/strata-facts.json` from `content/acts.yaml`, the scale and tile-timing fixtures and the drawers' code. `client/src/__tests__/docsFacts.test.ts` fails when the file is stale.
- `pnpm build:client && pnpm docs:media --engine-recording <dir> --engine-recording-name <name>` captures one screenshot per step, a hero, the clips and the diagrams (the overview, the pipeline and the agent wiring, each in both themes) into `docs/static/img/strata` and `docs/static/media/strata`, then writes the facts file. It needs `ffmpeg` with VP9 and `cwebp` (`brew install ffmpeg webp`). `--only shots|clips|diagrams` runs one kind; `--steps <ids>` and `--clips <ids>` take only those screenshots or clips again (step ids from `content/acts.yaml`, clip ids from `scripts/docs_media.mjs`); `--swiftshader` is a slow smoke run on a machine with no GPU.
- Every tab of the docs page leads with a clip, and each clip is on the page once, as a lead or as a card (the card of a lead shows its still). A clip's poster is its step's screenshot; a clip with `poster` in `scripts/docs_media.mjs` (the Agent's, whose step shows another answer) has a picture of its own under `img/strata/posters`.
- Every screen but one plays the committed e2e recording (no workspace). The engine comparison (its screenshot, its poster and its clip) plays a rehearsal recording made on a workspace, because the e2e recording holds only the app's fakes there, and the page must show measured times. Copy that recording to a local, read-only folder (`databricks fs cp -r dbfs:/Volumes/.../recordings/<name> <dir>/<name>`), name it with the two options, and never commit it. Its well operators join the guard.
- The basemap is answered with flat local tiles in every run, so no picture carries a map provider's imagery and the map's credit line is hidden. The readouts that describe the capturing machine (tile times, the fixture and mode chips, the sample-window note, the footer's tile count), the "Data in play" chip of a topic the scale tables did not measure, and the fixture-window outline (a layer born hidden) are not drawn.
- The guard checks the page's DOM text for a host, an id, an email or a well operator, once per screenshot and every 500 ms while a clip records, together with a check that nothing the capture hides is drawn. It does not read text a canvas draws. The map has no MapLibre symbol layer (the capture asserts it); its only canvas text is two deck.gl text layers, `aois-names` (the counties' names) and `lease-labels` (Lease A and Lease B), which carry fixed names and no query result.
- Run `pnpm docs:media` again after a change to what a step shows, a label, the topics, `scripts/docs_media.mjs` or the e2e recording. Run `pnpm docs:facts` after a change to `tile_timings.json`, `scale_summary.json`, `scale_stats.json`, a step's `functions` or a drawer entry.
- `bash scripts/commands/gbx-test-strata-docs.sh` (`gbx:test:strata-docs`) checks the docs pages after a change: the docs node tests (`npm run test:strata` in `docs`), the `docsFacts` and `docsMedia` vitest files, a strict docs build, and `docs/scripts/verify-strata-page.mjs` against that build served on port 3001. `--shots <dir>` saves a screenshot of each tab.
- `client/src/__tests__/docsMedia.test.ts` holds each clip to 1.5 MB, each picture to 250 KB and the whole set to 20 MB, and checks that no file carries metadata. The engine comparison's media are checked against the private recording's well operators at capture time; the test runs without that recording, so it checks them against the committed fixtures only. Without `--engine-recording`, a capture skips the engine comparison and keeps its committed screenshot, poster and clip.

## Slides

`pnpm build:client && pnpm slides` writes 2560x1440 PNGs of the first map step of the Registration topic and each Architecture step to `slides/`, which git ignores. The options are `--theme light`, `--out <folder>`, `--chrome` and `--url <origin>`.

## Notices

The accessibility checks use `@axe-core/playwright` and `axe-core`, which are licensed under the Mozilla Public License 2.0. They are development dependencies installed from npm. They are not copied into this repository or shipped in the app. Playwright is Apache-2.0.

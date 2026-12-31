# Strata: presenter runbook

One page for the person giving the talk. The bring-up itself is in [`lakeflow/README.md`](lakeflow/README.md) ("A workspace from nothing"); the app's keys and modes are in [`../../apps/strata/README.md`](../../apps/strata/README.md). Every command below runs from `examples/notebooks/strata/lakeflow` with the workspace's CLI profile in the git-ignored `databricks.override.yml`.

## Times

From `examples/apps/strata/content/acts.yaml` (each step's `seconds`; the critical path leaves out the `skim: true` steps):

| Topic | Critical path | Full run |
|---|---|---|
| Architecture | 5:25 | 7:30 |
| Registration | 3:40 | 7:25 |
| Raster | 9:15 | 9:55 |
| Telemetry | 3:30 | 3:30 |
| Engines | 8:00 | 8:00 |
| Agent | 2:55 | 2:55 |
| **Total** | **32:45** | **39:15** |

`pnpm --dir examples/apps/strata timing <recording>` sets a rehearsal against these numbers.

## Tailor the talk

For a shorter slot or another audience, hide what you will not show: ⋯ in the header, **Tailor the talk…**, then switch topics and steps off (or **Only** one topic). The timer and the presenter menu pace against what is shown. Save the cut as a preset, or **Copy link** to open the same cut on the presenting machine. Hiding never changes the data or what a step does.

## Before

**The day before** (or after any change to the code or the data):

1. `databricks bundle deploy -t run`, then `databricks bundle run strata_lf_setup -t run`. From nothing it takes about 2.5 hours on Serverless: the downloads (about 30 minutes) and the first build of the COGs (about 75 minutes) come once. A second run reuses the downloads and the COGs and takes about 1.5 to 2 hours; its longest chain is the rasters, the terrain and the serving task. The tasks are listed in `lakeflow/README.md`.
   The Lakebase synced tables and the saved areas go in the schema `strata_lb` of the run catalog, so the presenter needs `CREATE SCHEMA` on that catalog (no new catalog). The reset and the checks only read it or delete rows.
2. Rehearse once on the workspace the talk was developed on (its dev target records), and copy that recording to this workspace (below). Name it in `show_recordings` in the override, and in `rt_recording` where the workspace has no Lakehouse//RT (Public Preview).

**An hour before:**

1. `databricks bundle run strata_lf_preshow -t run`. Every line must read `GREEN`; a `RED` line has a `Fix:` line under it. It also starts the SQL warehouse and reports how long that took (7 seconds from stopped, measured).
2. Open the app. Walk the Registration and Raster topics once, so the tiles of each view are in the browser's cache.

**Fifteen minutes before:**

1. `databricks bundle run strata_lf_reset -t run`: back to the opening state (no saved areas, no sent readings, the replay stopped) in under 2 minutes: the job ran in 31 seconds, start-up included, on 2026-12-13. It also wakes Lakebase and the warehouse. A NOTE line on the replay means the app did not take the job's sign-in: press Stop on the replay panel if a replay is still running.
2. Optional, for a live trend in the Telemetry topic: `databricks bundle deploy -t run --var telemetry_continuous=true` starts the telemetry pipeline continuously. Stop it after the talk (`databricks pipelines stop <id>`): a continuous pipeline bills until it is stopped. The dots light without it.
3. Every engine goes cold after a rest: Lakehouse//RT (Public Preview) stops after 10 idle minutes (`strata-rt`, Small, serverless), the SQL warehouse after its own idle time, and the app itself forgets which engine was warm after 2 minutes. A cold engine costs the first tile read a visible start: measured on 2026-12-14, the first two RT tiles were served from the Volume (the badge says so) and RT served from the seventh second on; with the fallback off, a first read over 1.5 s is a 408 and the "slow" prompt appears on stage. Choose **Wait for the engine** and the chip says what it waits on: "DBSQL: the warehouse is starting, waiting on its first answer · 42 s (36 tiles waiting)" (a Lakebase compute reads "the compute is waking up"), and "DBSQL: ready, all tiles served" when the engine is up and the tiles land. The pre-show check starts both warehouses, reads the tiles of a view on each through the warehouses, and then reads them once more through the app's own route (the `app_dbsql`, `app_rt` and `app_lakebase` lines), with the fallback off, trying again after the app's cool-down until a pass is clean; it then empties the app's caches so the show's first view reads the engine. **Run `databricks bundle run strata_lf_preshow -t run` again if more than 10 minutes pass between the check and the Engines topic.** If an `app_engines` line says the app did not take the job's sign-in, read the engines from your machine instead: `python examples/apps/strata/scripts/probe_engines.py --profile <profile> --only vector_basin,naip,naip_aoi_s --clear-cache`.
4. Open the app at the first step, presenter menu (Shift+P) closed, timer (T) as you like.

## During

| Key | Does |
|---|---|
| Left, Right (PageUp, PageDown) | Previous and next step |
| E | The topic's first architecture step, or its first live step |
| U | Under the hood: the real code of the step |
| T | The timer, against the critical path |
| R | Live or recorded |
| Shift+P | The presenter menu: Skim, the recording, the timer totals |

- **Skim.** With Skim on (Shift+P), the arrows pass the steps marked as quick ones; the critical path is what remains.
- **Live or recorded.** R plays the chosen recording (the newest by default); `?recorded=<name>` opens on one. Recorded answers come after their recorded time; nothing is ever written in recorded mode.
- **Lakehouse//RT (Public Preview).** Where the workspace offers the `REALTIME` type, the run target's override adds the warehouse (`lakeflow/README.md`) and the beat runs live. On a workspace without it, the run target's override sets `rt_recording`: the burst and the RT tiles play from that recording while the rest of the talk stays live. To show RT live instead, open the app on the workspace that has RT for the Engines topic.
- **A Unity Catalog function on Lakehouse//RT.** On What's served (or Serving schema), click `ƒ assets_near`: one drawer, the function's body first (H3 cells, then the exact distance), then the call the app sends to the RT warehouse. It shows that RT runs Unity Catalog functions. The 83 ms is the burst p50 of the live dev run; no p95 is recorded for it.

## Questions for the Agent topic

The Agent step shows a row of question chips over the box: one click puts the question in the box and asks it, in a conversation of its own. The dock starts with Q1 in the box where the workspace has gauge readings. Without readings it starts with Q12 where the scale tier is built, and otherwise with Q3, a question of the static tables that needs no replay. The Genie Agent waits minimized at the bottom of every map step: press `/` on any of them to ask a question there. The box stays editable for a question of your own. Each question was asked of the Strata Genie space on the dev workspace, three times in new conversations, and its answer checked against SQL of its own. The times are what those runs took with the warehouse warm.

- **Layers.** The map opens on a neutral picture of the basin. Genie turns on the layers a question needs. ＋ Layers adds any other, and Genie's answers work with whatever is on the map. The legend marks what Genie added "for Genie's question", and Reset map takes it off. Q1, the default, shows it best: it draws a 2 km circle round the gauge, turns on the gauges, the slope and the new ground, and fits the map to the circle.
- **Start a question, move on, come back.** A question keeps running when you change step. On another map the bar reads "Genie is answering" with the seconds, then "Answer ready · back to Agent". Click it, or step back. The Agent step reopens the dock with the question and the answer, and draws the answer on its map again. Other maps open with their own layers. **Clear**, in the dock's header and on the bar, empties the question and the answer and resets the map; the earlier questions stay. **Reset map** only takes the answer off the map and keeps the conversation.
- Most answers take 10 to 55 seconds. Say what Genie is doing while you wait: it reads the table descriptions, writes the SQL, and runs it on the warehouse; the SQL is in the drawer (U) when the answer lands.
- Q10 takes about 1.5 minutes: two GeoBrix raster reads (`gbx_rst_fromfile` and `gbx_rst_samplepoints`) over about 88,000 active wells, the second at the raster's own pixel size. Ask it early in the step, or narrate the SQL as it runs; do not leave it for the last minute of a slot.
- Q9 takes about 55 seconds, close to a minute: ask it when you have something to say meanwhile.
- Q4 is a follow-up to Q3. Its chip is off until Q3 has been asked, and it continues that conversation, so "the pad farthest from a pipeline" means the one in Q3's ranking.
- **Q1, Q5 and Q8 need the telemetry replay.** They read the gauges' readings, which exist only where the replay has run. Without readings the dock starts with Q12 instead of Q1. Their chips carry a small "live gauges" tag, and where the workspace has no gauge readings the chips are off, with the tip "Needs gauge readings: run the telemetry replay first". In recorded mode the tag shows, and the chips follow the recording's own gauge data. Run the replay (the Telemetry topic) before the Agent topic if you mean to ask them.
- Q12 reads the scale tables: its chip shows only on a workspace that built the scale tier.
- Drag the dock's header to move it, for example to the right edge, so the map has room for an answer. Home or a double-click on the header puts it back.
- In recorded mode a question that is not in the recording is refused with "this question was not sent" and press R to go live; nothing is asked.
- **Suggestions and Genie recommends.** Two ✦ buttons beside the chips list ideas for the map in view. Suggestions ranks three to five validated questions by the layers the step draws, and the bar's ✦ opens it. Genie recommends lists up to three questions the pre-show asked the Genie space and checked, each with the seconds it took. Fresh ideas asks Genie now, counts the wait, and marks what comes back "not checked yet". With nothing checked, Genie recommends shows the Suggestions. The pre-show writes the checked questions to `genie/recommends.json` on the data Volume, and the app keeps them a day: empty the caches in the footer's menu to show a new set at once. Rehearse once so the recording holds them. Off the Genie step the chips and ideas fit the map's layers and leave out what its card shows. **Reset map** takes an answer off the map and returns the camera to the step.
- **This map area.** A typed question goes with the map box in view; checked chips and recorded mode ask across all data.
- **On the map.** An answer goes on the map as it comes, with no click. Where its rows name features of a layer the step draws (Q7 the wells on Basin to pad, Q3 the new pads on Change, Q5 the watersheds on Replay), that layer is focused: its legend row says "focused by Genie Agent (N of M)", and Clear takes it off. Elsewhere the places are a layer of their own, "Genie Agent answer", until its × or a new answer. Nine of the twelve questions draw: Q1 (the circle), Q2 (both leases), Q3 (the pads), Q4 (the 1 km box), Q5 (the watersheds), Q7 (the wells), Q8 (the gauges), Q11 (the rasters' footprints) and Q12 (the cells). Q6, Q9 and Q10 stay a table: counts by owner, a ranking by a name that is not a place, and a refusal; the dock says why. The map reads the answer's own columns (coordinates, a shape, a box, a cell id, or an id Strata knows: a new pad, a HUC-12, a gauge, a lease), so a question you type draws only if its answer carries one of those. The dock keeps the five earlier answers; a click shows one again without asking. Recorded answers draw the same way, with no second call.

- **Q1, 2 km circle at a gauge** (needs the telemetry replay), 10-20 s: Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is.
  Shows: A circle drawn around the lowest falling gauge, and the slope, height and disturbed ground within it, read from a table worked out once with the GeoBrix raster functions (aoi_raster_stats over each gauge's circle), so no raster is read while you ask.
- **Q2, Lease A against Lease B**, 11-13 s: Compare Lease A and Lease B side by side: elevation range, mean slope and disturbed acres.
  Shows: The two leases' raster results, held in a table already, so no raster is read while you ask.
- **Q3, New ground, no well yet**, 18-21 s: Where has new ground been cleared since 2012 with no well on it yet? Rank the patches by distance to the nearest pipeline.
  Shows: The change detection as a table, with every patch of new ground that has no well, ranked by distance from its centre to the nearest pipeline.
- **Q4, Follow-up: farthest pad** (follow-up of Q3), 45-80 s: Take the pad farthest from a pipeline, draw a 1 km box around it, and tell me how steep and how disturbed the ground is there.
  Shows: Continues the answer to the question before it (ask that one first, in the same conversation), then one aoi_raster_stats call over the 1 km box.
- **Q5, Steep wells, falling gauges** (needs the telemetry replay), 9-12 s: Which watersheds have wells on slopes over 10% and a stream gauge that is falling?
  Shows: The steep_wells_by_watershed function, which joins well slopes to the watersheds that have a falling gauge.
- **Q6, Trust land against federal**, 30-50 s: How many active wells sit on Texas University Lands or New Mexico State Trust land, and how does that compare with federal land?
  Shows: Active wells on state trust and university land set against federal land, from the public land layer, answered by state and owner class.
- **Q7, Near a pipeline, far from roads**, 38-46 s: Which active wells are within 500 m of a pipeline but more than 3 km from any road?
  Shows: A distance filter on two layers, written so that the warehouse prunes by a degree buffer before it measures.
- **Q8, Falling gauges** (needs the telemetry replay), 9-10 s: Which stream gauges are falling right now? Give their latest reading and the HUC-12 watershed each one is in.
  Shows: The latest reading of each gauge and the watershed it sits in, the quickest answer of the set.
- **Q9, Public land by pipelines**, about 55 s: Which public landowner holds the most acres within 1 km of a pipeline, and how many active wells are on that land?
  Shows: A union of pipeline buffers intersected with the public land layer, by owner, and the wells on the winner's land.
- **Q10, Ten highest wells**, about 1.5 min: What are the ten highest active wells by ground elevation, and which watershed is each in?
  Shows: Two GeoBrix raster UC functions over every active well, gbx_rst_fromfile and gbx_rst_samplepoints, then a second read at the raster's own pixel size for the shortlist.
- **Q11, Raster files we hold**, 18-20 s: Which raster files do we have, what does each one cover, and at what pixel size and CRS?
  Shows: The registry of raster files, with each file's kind, footprint, pixel size and CRS.
- **Q12, Best cells in Loving and Ward** (scale tier only), 20-23 s: Across Loving and Ward counties, which lease-sized cells hit the most asset classes?
  Shows: The scale tier. The scale_screened function ranks lease-sized cells by how many asset classes each one holds.

## Recovery

| What happens | Do |
|---|---|
| A panel waits past its time | R, and carry on from the recording; R again to go live |
| The SQL warehouse is cold or gone | R for the rest of the topic. Afterwards `strata_lf_preshow` names the fix |
| The app does not load | `databricks apps start strata`; meanwhile present the architecture steps, which need no data |
| The replay does not start | `strata_lf_reset` stops a stuck replay; or R for the Telemetry topic |
| A saved area from a rehearsal is on the map | `strata_lf_reset` |
| Genie is slow | R: the recording plays the answer at its recorded pace |

## Recordings

A recording is a folder of JSON files in `<volume>/recordings/<name>`. A job runs inside one workspace and cannot read another's Volume, so a recording made on another workspace is copied from the presenter's machine:

```bash
databricks fs cp -r dbfs:/Volumes/<dev catalog>/strata/data/recordings/<name> ./<name> -p <dev profile>
databricks fs cp -r ./<name> dbfs:/Volumes/<run catalog>/strata/data/recordings/<name> -p <run profile>
```

The pre-show check looks for every recording in `show_recordings` and `rt_recording`.

## The scale tier on a workspace that did not build it

The scale tier (Loving and Ward counties, 100 GB of imagery) takes hours and a few hundred dollars, so it is built once, on one workspace, and its finished pieces are copied to the workspace the talk runs on. The steps that read it (the basin screening, the change over the two counties, the timelapse, the AOI-S imagery and terrain) need the six small tables, the screening function and the tile archives. One script, run from your machine, copies them and checks each against the source:

```bash
cd examples/notebooks/strata/lakeflow
uv run --no-project --with databricks-sdk --with pyarrow --with requests --with "psycopg[binary]" --with pyyaml \
  python setup/scale_copy.py --from-profile <source profile> --from-schema <source catalog>.strata --from-warehouse <source warehouse id> \
  --to-profile <run profile> --to-schema <run catalog>.strata --to-warehouse <run warehouse id> --to-volume <run catalog>.strata.data \
  --from-volume <source catalog>.strata.data --steps export,load,function,check,archives,sync \
  --lakebase-project strata --lakebase-catalog <run catalog> --lakebase-schema strata_lb
```

- The tables (`scale_aoi`, `scale_change_summary`, `scale_change_polygons`, `scale_screening`, `scale_screening_aoi`, `scale_screening_run`) are read from the source warehouse (geometry as WKB), staged as Parquet in `<volume>/scale_copy/` and made again on the target, and `scale_screened(aoi, n)` is created from the screening task's own text. Row counts and a checksum of every row are compared on both sides; a difference fails the run and names the table.
- `--tables stats` copies the four tables of Data in play (`scale_stats`, `scale_summary`, `bigger_runs`, `scale_cost`), so the figures are the scale tier's own. A table the copy made carries the property `strata.scale_copy_from`, and the `scale_stats` task of the job skips such a table with a printed reason, so a measurement of the run workspace never replaces them. Name a table the run workspace made itself in `--replace` to let the copy take its place. The hover reads `measured_at` of `scale_summary`, the time of the scale run.
- `--tables tiles` copies the scale tier's five tile tables (`scale_tiles_naip`, `_mvt`, `_png`, `_terrain`, `_timelapse`, 2.6 GB for the first) with their clustering and tile properties, a checksum that includes the tile bytes, and the step `view` rebuilds the view `tiles` over every tile table the workspace has. The SQL warehouse, Lakehouse//RT (Public Preview) and Lakebase then serve the scale tilesets as well as the Volume. Name tables (`--tables scale_tiles_naip,scale_tiles_mvt`) to copy some.
- `archives` copies the PMTiles of every scale tileset (`naip_aoi_s`, `change_aoi_s`, `slope_aoi_s`, `terrain_aoi_s`, and the tile series folder `naip_lease_a/` with its steps and `series.json`), with size and sha256 compared on both sides. Name the series, or any flight of it, in `--archive-names`.
- The script never replaces a table it did not make. Run it again after the source changes.

Without `--tables tiles` the tile tables have no scale tileset, so the SQL warehouse and Lakehouse//RT (Public Preview) cannot serve those layers: the map's badge reads Volume for them, and the tiles come from the archive.

## Private content

An optional private content file (`examples/apps/strata/content/private/roadmap.yaml`, which git ignores) is shown only where the override of the run target turns it on and uploads it:

```yaml
targets:
  run:
    sync:
      include:
        # the committed run target's entry, repeated so the list is whole however the two files merge
        - ../../../apps/strata/client/src/generated/sources.json
        - ../../../apps/strata/content/private/roadmap.yaml
    variables:
      private_content: "1"
```

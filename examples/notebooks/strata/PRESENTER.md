# Strata: presenter runbook

One page for the person giving the talk. The bring-up itself is in [`lakeflow/README.md`](lakeflow/README.md) ("A workspace from nothing"); the app's keys and modes are in [`../../apps/strata/README.md`](../../apps/strata/README.md). Every command below runs from `examples/notebooks/strata/lakeflow` with the workspace's CLI profile in the git-ignored `databricks.override.yml`.

## Times

From `examples/apps/strata/content/acts.yaml` (each step's `seconds`; the critical path leaves out the `skim: true` steps):

| Topic | Critical path | Full run |
|---|---|---|
| Architecture | 5:25 | 7:30 |
| Registration | 3:40 | 6:55 |
| Raster | 9:15 | 9:55 |
| Telemetry | 3:30 | 3:30 |
| Engines | 8:00 | 8:00 |
| Agent | 1:45 | 1:45 |
| **Total** | **31:35** | **37:35** |

`pnpm --dir examples/apps/strata timing <recording>` sets a rehearsal against these numbers.

## Tailor the talk

For a shorter slot or another audience, hide what you will not show: ⋯ in the header, **Tailor the talk…**, then switch topics and steps off (or **Only** one topic). The timer and the presenter menu pace against what is shown. Save the cut as a preset, or **Copy link** to open the same cut on the presenting machine. Hiding never changes the data or what a step does.

## Before

**The day before** (or after any change to the code or the data):

1. `databricks bundle deploy -t run`, then `databricks bundle run strata_lf_setup -t run`. From nothing it takes about 2.5 hours on Serverless: the downloads (about 30 minutes) and the first build of the COGs (about 75 minutes) come once. A second run reuses the downloads and the COGs and takes about 1.5 to 2 hours; its longest chain is the rasters, the terrain and the serving task. The tasks are listed in `lakeflow/README.md`.
   The Lakebase synced tables and the saved areas go in the schema `strata_lb` of the run catalog, so the presenter needs `CREATE SCHEMA` on that catalog (no new catalog). The reset and the checks only read it or delete rows.
2. Rehearse once on the workspace the talk was developed on (its dev target records), and copy that recording to this workspace (below). Name it in `show_recordings` in the override, and in `rt_recording` where the workspace has no Lakehouse//RT.

**An hour before:**

1. `databricks bundle run strata_lf_preshow -t run`. Every line must read `GREEN`; a `RED` line has a `Fix:` line under it. It also starts the SQL warehouse and reports how long that took (7 seconds from stopped, measured).
2. Open the app. Walk the Registration and Raster topics once, so the tiles of each view are in the browser's cache.

**Fifteen minutes before:**

1. `databricks bundle run strata_lf_reset -t run`: back to the opening state (no saved areas, no sent readings, the replay stopped) in under 2 minutes: the job ran in 31 seconds, start-up included, on 2026-12-13. It also wakes Lakebase and the warehouse. A NOTE line on the replay means the app did not take the job's sign-in: press Stop on the replay panel if a replay is still running.
2. Optional, for a live trend in the Telemetry topic: `databricks bundle deploy -t run --var telemetry_continuous=true` starts the telemetry pipeline continuously. Stop it after the talk (`databricks pipelines stop <id>`): a continuous pipeline bills until it is stopped. The dots light without it.
3. Every engine goes cold after a rest: Lakehouse//RT stops after 10 idle minutes (`strata-rt`, Small, serverless), the SQL warehouse after its own idle time, and the app itself forgets which engine was warm after 2 minutes. A cold engine costs the first tile read a visible start: measured on 2026-12-14, the first two RT tiles were served from the Volume (the badge says so) and RT served from the seventh second on; with the fallback off, a first read over 1.5 s is a 408 and the "slow" prompt appears on stage. The pre-show check starts both warehouses, reads the tiles of a view on each through the warehouses, and then reads them once more through the app's own route (the `app_dbsql`, `app_rt` and `app_lakebase` lines), with the fallback off, trying again after the app's cool-down until a pass is clean; it then empties the app's caches so the show's first view reads the engine. **Run `databricks bundle run strata_lf_preshow -t run` again if more than 10 minutes pass between the check and the Engines topic.** If an `app_engines` line says the app did not take the job's sign-in, read the engines from your machine instead: `python examples/apps/strata/scripts/probe_engines.py --profile <profile> --only vector_basin,naip,naip_aoi_s --clear-cache`.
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
- **Lakehouse//RT.** Where the workspace offers the `REALTIME` type, the run target's override adds the warehouse (`lakeflow/README.md`) and the beat runs live. On a workspace without it, the run target's override sets `rt_recording`: the burst and the RT tiles play from that recording while the rest of the talk stays live. To show RT live instead, open the app on the workspace that has RT for the Engines topic.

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
- `--tables tiles` copies the scale tier's five tile tables (`scale_tiles_naip`, `_mvt`, `_png`, `_terrain`, `_timelapse`, 2.6 GB for the first) with their clustering and tile properties, a checksum that includes the tile bytes, and the step `view` rebuilds the view `tiles` over every tile table the workspace has. The SQL warehouse, Lakehouse//RT and Lakebase then serve the scale tilesets as well as the Volume. Name tables (`--tables scale_tiles_naip,scale_tiles_mvt`) to copy some.
- `archives` copies the PMTiles of every scale tileset (`naip_aoi_s`, `change_aoi_s`, `slope_aoi_s`, `terrain_aoi_s`, the seven `naip_lease_a_<year>`), with size and sha256 compared on both sides.
- The script never replaces a table it did not make. Run it again after the source changes.

Without `--tables tiles` the tile tables have no scale tileset, so the SQL warehouse and Lakehouse//RT cannot serve those layers: the map's badge reads Volume for them, and the tiles come from the archive.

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

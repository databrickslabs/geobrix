# Strata: presenter runbook

One page for the person giving the talk. The bring-up itself is in [`lakeflow/README.md`](lakeflow/README.md) ("A workspace from nothing"); the app's keys and modes are in [`../../apps/strata/README.md`](../../apps/strata/README.md). Every command below runs from `examples/notebooks/strata/lakeflow` with the workspace's CLI profile in the git-ignored `databricks.override.yml`.

## Times

From `examples/apps/strata/content/acts.yaml` (each step's `seconds`; the critical path leaves out the `skim: true` steps):

| Act | Critical path | Full run |
|---|---|---|
| Architecture | 4.7 min | 5.4 min |
| Basin | 1.2 min | 1.2 min |
| Registration | 3.7 min | 6.9 min |
| Raster | 7.8 min | 9.2 min |
| Telemetry | 3.5 min | 3.5 min |
| Three engines | 5.5 min | 5.5 min |
| Agent | 1.8 min | 2.2 min |
| **Total** | **28.2 min (1,690 s)** | **34.1 min (2,045 s)** |

`pnpm --dir examples/apps/strata timing <recording>` sets a rehearsal against these numbers.

## Before

**The day before** (or after any change to the code or the data):

1. `databricks bundle deploy -t run`, then `databricks bundle run strata_lf_setup -t run`. From nothing it takes about 2.5 hours on Serverless: the downloads (about 30 minutes) and the first build of the COGs (about 75 minutes) come once. A second run reuses the downloads and the COGs and takes about 1.5 to 2 hours; its longest chain is the rasters, the terrain and the serving task. The tasks are listed in `lakeflow/README.md`.
   On a new workspace the first run also makes the Lakebase catalog over the project, which needs `CREATE CATALOG` on the metastore: ask a metastore admin for it first. Later runs, the reset and the checks only read the catalog.
2. Rehearse once on the workspace the talk was developed on (its dev target records), and copy that recording to this workspace (below). Name it in `show_recordings` in the override, and in `rt_recording` where the workspace has no Lakehouse//RT.

**An hour before:**

1. `databricks bundle run strata_lf_preshow -t run`. Every line must read `GREEN`; a `RED` line has a `Fix:` line under it. It also starts the SQL warehouse and reports how long that took (7 seconds from stopped, measured).
2. Open the app. Walk the basin and the raster acts once, so the tiles of each view are in the browser's cache.

**Fifteen minutes before:**

1. `databricks bundle run strata_lf_reset -t run`: back to the opening state (no saved areas, no sent readings, the replay stopped) in under 2 minutes: the job ran in 31 seconds, start-up included, on 2026-12-13. It also wakes Lakebase and the warehouse. A NOTE line on the replay means the app did not take the job's sign-in: press Stop on the replay panel if a replay is still running.
2. Optional, for a live trend in the telemetry act: `databricks bundle deploy -t run --var telemetry_continuous=true` starts the telemetry pipeline continuously. Stop it after the talk (`databricks pipelines stop <id>`): a continuous pipeline bills until it is stopped. The dots light without it.
3. Open the app at the first step, presenter menu (Shift+P) closed, timer (T) as you like.

## During

| Key | Does |
|---|---|
| Left, Right (PageUp, PageDown) | Previous and next step |
| E | The act's first architecture step, or its first live step |
| U | Under the hood: the real code of the step |
| T | The timer, against the critical path |
| R | Live or recorded |
| Shift+P | The presenter menu: Skim, the recording, the timer totals |

- **Skim.** With Skim on (Shift+P), the arrows pass the steps marked as quick ones; the critical path is what remains.
- **Live or recorded.** R plays the chosen recording (the newest by default); `?recorded=<name>` opens on one. Recorded answers come after their recorded time; nothing is ever written in recorded mode.
- **Lakehouse//RT.** On a workspace without the `REALTIME` warehouse type, the run target's override sets `rt_recording`: the burst and the RT tiles play from that recording while the rest of the talk stays live. To show RT live instead, open the app on the workspace that has RT for the engines act.

## Recovery

| What happens | Do |
|---|---|
| A panel waits past its time | R, and carry on from the recording; R again to go live |
| The SQL warehouse is cold or gone | R for the rest of the act. Afterwards `strata_lf_preshow` names the fix |
| The app does not load | `databricks apps start strata`; meanwhile present the architecture steps, which need no data |
| The replay does not start | `strata_lf_reset` stops a stuck replay; or R for the telemetry act |
| A saved area from a rehearsal is on the map | `strata_lf_reset` |
| Genie is slow | R: the recording plays the answer at its recorded pace |

## Recordings

A recording is a folder of JSON files in `<volume>/recordings/<name>`. A job runs inside one workspace and cannot read another's Volume, so a recording made on another workspace is copied from the presenter's machine:

```bash
databricks fs cp -r dbfs:/Volumes/<dev catalog>/strata/data/recordings/<name> ./<name> -p <dev profile>
databricks fs cp -r ./<name> dbfs:/Volumes/<run catalog>/strata/data/recordings/<name> -p <run profile>
```

The pre-show check looks for every recording in `show_recordings` and `rt_recording`.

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

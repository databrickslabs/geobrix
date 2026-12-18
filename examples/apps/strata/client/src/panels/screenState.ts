// What the screening card shows while the report runs. A preset area reads its raster numbers from a table and answers in
// about 2 s. A drawn area has no name, so the report reads the rasters live: about 15 s warm, 30 to 60 s on a first run.
// The panel must say so, not sit frozen.
import type { AoiName } from "../aoi";

export interface ScreenRunState {
  /** Whether the report reads the rasters live (a drawn area). */
  live: boolean;
  /** The label on the button while it runs. */
  button: string;
  /** The line under the button while it runs. */
  message: string;
}

/** The warm time of a live raster read, in seconds. */
export const LIVE_READ_S = 15;

/** The state of a running report: `aoiName` is the preset, or null for a drawn area. `elapsedS` is the time since it started. */
export function screenRunState(aoiName: AoiName | null, elapsedS: number): ScreenRunState {
  if (aoiName !== null) return { live: false, button: "Running the report…", message: "Reading the saved raster numbers for this area." };
  const s = Math.max(0, Math.floor(elapsedS));
  const message =
    s < LIVE_READ_S
      ? `Reading the rasters live for a drawn area: about ${LIVE_READ_S} s. ${s} s so far.`
      : `Still reading the rasters live: ${s} s so far. A first run can take up to a minute.`;
  return { live: true, button: `Reading the rasters live… ${s} s`, message };
}

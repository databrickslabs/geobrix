// A recorded run holds a sample window of some tilesets, not the whole archive. The planned views are inside the windows (a test keeps them so); a map pushed
// past one shows a small note, so its edge reads as the sample's and not as missing data.
import type { TilesetInfo } from "../shared";

export const WINDOW_NOTE = "Sample window: the recorded tiles cover part of the map";

/** The box [west, south, east, north] a map of this size shows at a centre and a zoom (a 512 px tile world, Web Mercator, no tilt). */
export function frameOf(center: [number, number], zoom: number, width: number, height: number): [number, number, number, number] {
  const ppd = (512 * 2 ** zoom) / 360;
  const dlon = width / ppd / 2;
  const dlat = (height / ppd / 2) * Math.cos((center[1] * Math.PI) / 180);
  return [center[0] - dlon, center[1] - dlat, center[0] + dlon, center[1] + dlat];
}

/** Whether the frame runs past the box of a sample window that is asked for at this zoom: a tileset that is a whole archive, or not asked for yet, never does. */
export function pastWindow(frame: [number, number, number, number], zoom: number, info: Pick<TilesetInfo, "window" | "minzoom" | "bounds"> | undefined): boolean {
  if (!info?.window || zoom < info.minzoom) return false;
  const [w, s, e, n] = info.bounds;
  return frame[0] < w || frame[1] < s || frame[2] > e || frame[3] > n;
}

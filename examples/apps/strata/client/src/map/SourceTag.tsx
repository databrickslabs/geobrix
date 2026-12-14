import { useSyncExternalStore } from "react";
import type { TileSource } from "../shell/Footer";
import { servedBy } from "./servedBy";
import { telemetry } from "./telemetry";

/** The word on a legend chip that says what serves the layer. */
export function SourceTag({ id, source }: { id: string; source: TileSource }) {
  useSyncExternalStore(telemetry.subscribe, telemetry.getVersion, telemetry.getVersion);
  const s = servedBy(id, source, telemetry);
  if (!s) return null;
  return (
    <span className="lg-note lg-source" data-state={s.state} data-source-of={id} data-tip={s.tip}>
      {s.text}
    </span>
  );
}

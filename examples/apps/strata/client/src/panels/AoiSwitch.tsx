import { useSyncExternalStore } from "react";
import { AOI_NAMES, AOIS, aoiChoice } from "../aoi";

/** The two preset leases as a pair of buttons: the choice is shared by the stats step and the engine step, and the map flies to it. */
export function AoiSwitch({ className }: { className?: string }) {
  const chosen = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  return (
    <div className={`aoi-switch${className ? ` ${className}` : ""}`} role="group" aria-label="Area of interest">
      {AOI_NAMES.map((n) => (
        <button key={n} type="button" className="aoi-opt" data-aoi={n} aria-pressed={chosen === n} onClick={() => aoiChoice.set(n)}>
          {AOIS[n].label}
        </button>
      ))}
    </div>
  );
}

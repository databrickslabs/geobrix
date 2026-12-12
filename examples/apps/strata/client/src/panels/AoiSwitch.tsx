import { useEffect, useSyncExternalStore } from "react";
import { AOI_NAMES, AOIS, aoiChoice, chooseLease, drawnAoi } from "../aoi";
import { showKm2 } from "../draw/machine";
import { drawSession } from "../draw/session";
import { recording } from "../recording";

export const DRAWN_NEEDS_LIVE = "A drawn area needs live mode. Press R to go live, or pick a lease.";
/** The short form, for the cards that cannot run for a drawn area: the switch above them says the rest. */
export const DRAWN_NEEDS_LIVE_SHORT = "A drawn area needs live mode.";

/** Whether the drawn area is the current AOI while the app is in recorded mode: it has no recording, so nothing can answer it. */
export function useDrawnNeedsLive(): boolean {
  const d = useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get);
  const rec = useSyncExternalStore(recording.subscribe, recording.get);
  return d.active && rec.mode === "recorded";
}

/**
 * The area of interest: the two preset leases as a pair of buttons, a third for the area drawn on the map, and the draw tool.
 * The choice is shared by the stats step, the map and the engine step, and the map flies to it. The tool draws on the map, so
 * it is offered only where the map is in view (`canDraw`); elsewhere a drawn area can be picked or cleared.
 */
export function AoiSwitch({ className, canDraw = true }: { className?: string; canDraw?: boolean }) {
  const chosen = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const { drawn, active } = useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get);
  const draft = useSyncExternalStore(drawSession.subscribe, drawSession.get);
  const needsLive = useDrawnNeedsLive();
  const drawing = draft.status === "drawing";

  // Leaving the step (the map goes out of view) ends a drawing that is not finished.
  useEffect(() => () => drawSession.dispatch({ type: "cancel" }), []);

  let note: string | null = null;
  if (drawing || draft.message) note = draft.message;
  else if (needsLive) note = DRAWN_NEEDS_LIVE;
  else if (drawn && active) note = `Drawn area: ${showKm2(drawn.areaKm2)}.`;
  else if (!drawn && !canDraw) note = "To draw your own area, use the next step: the map.";

  return (
    <div className={`aoi-pick${className ? ` ${className}` : ""}`}>
      <div className="aoi-switch" role="group" aria-label="Area of interest">
        {AOI_NAMES.map((n) => (
          <button key={n} type="button" className="aoi-opt" data-aoi={n} data-tip={`${AOIS[n].label}\nThe map and every number follow this lease`} aria-pressed={!active && chosen === n} onClick={() => {
              drawSession.dispatch({ type: "dismiss" });
              chooseLease(n);
            }}>
            {AOIS[n].label}
          </button>
        ))}
      </div>
      {(canDraw || drawn) && (
        <div className="aoi-draw" role="group" aria-label="Drawn area">
          {drawn && (
            <button type="button" className="aoi-opt aoi-opt-drawn" data-aoi="drawn" data-tip={"Drawn area\nYour outline is the AOI"} aria-pressed={active} onClick={() => drawnAoi.use()}>
              Drawn area
            </button>
          )}
          {canDraw && (
            <button
              type="button"
              className="btn aoi-tool"
              data-tip={"Draw an area\nClick corners, double-click to finish"}
              data-draw=""
              aria-pressed={drawing}
              onClick={() => drawSession.dispatch({ type: drawing ? "cancel" : "start" })}
            >
              {drawing ? "Cancel drawing" : "Draw an area"}
            </button>
          )}
          {drawn && (
            <button type="button" className="btn aoi-tool" data-clear="" aria-label="Clear the drawn area" onClick={() => {
                drawSession.dispatch({ type: "dismiss" });
                drawnAoi.clear();
              }}>
              Clear
            </button>
          )}
        </div>
      )}
      {note && (
        <p className={`aoi-note${!drawing && draft.message ? " is-error" : ""}`} role="status">
          {note}
        </p>
      )}
    </div>
  );
}

/** The switch and the draw tool over the engine map. */
export function AoiOverlay() {
  return (
    <aside className="card aoi-overlay" aria-label="Area of interest">
      <AoiSwitch />
    </aside>
  );
}

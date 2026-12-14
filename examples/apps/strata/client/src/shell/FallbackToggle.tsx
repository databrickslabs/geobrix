import { fallbackSetting, useFallback } from "../map/engineState";
import { telemetry } from "../map/telemetry";

/** The switch beside the Tiles select: with it on a tile an engine cannot give comes from the Volume; off, the gap shows. */
export function FallbackToggle() {
  const on = useFallback();
  return (
    <button
      type="button"
      className="chip fallback-toggle"
      role="switch"
      aria-checked={on}
      data-tip={`Fallback ${on ? "on" : "off"}\nOn: a tile the engine cannot give comes from the Volume, and the badge says so.\nOff: the map shows only what the engine served.`}
      onClick={(e) => {
        fallbackSetting.set(!on);
        // The counts are of one setting: a new one starts them again.
        telemetry.resetCounts();
        e.currentTarget.blur();
      }}
    >
      Fallback {on ? "on" : "off"}
    </button>
  );
}

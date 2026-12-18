// The switch beside Ask, and the tag a checked question carries: what a question is asked about, the map area in view or all data.
import type { AskScope } from "./genieDockStore";

/** What the tag on a checked question says on hover: it is not changed by the map area. */
export const ALL_DATA_TIP = "Checked across all data; asks the same way.";
/** Why the switch is off in recorded mode. */
export const RECORDED_SCOPE_TIP = "Recorded answers are matched on the question; asks across all data";

/** The small tag on a checked question while the switch is on: it is sent as it was checked, across all data. */
export function AllDataTag() {
  return <span className="agent-q-scope">all data</span>;
}

export interface ScopeSwitchProps {
  scope: AskScope;
  /** Recorded mode: every question is asked across all data, and the switch is held there. */
  recorded: boolean;
  onChange: (scope: AskScope) => void;
}

/** Two buttons, This map area (on by default) and All data: a pressed one is the choice. Plain buttons, so the keyboard reaches both with Tab and Space or Enter. */
export function ScopeSwitch({ scope, recorded, onChange }: ScopeSwitchProps) {
  const now: AskScope = recorded ? "all" : scope;
  const tip = recorded ? `Recorded mode\n${RECORDED_SCOPE_TIP}` : "This map area or all data\nA typed question is asked for the map in view; checked questions always go across all data";
  return (
    <div className="agent-scope" role="group" aria-label="What the question is asked about" data-scope={now} data-tip={tip}>
      <button type="button" className="agent-scope-btn" aria-pressed={now === "here"} disabled={recorded} onClick={() => onChange("here")}>
        This map area
      </button>
      <button type="button" className="agent-scope-btn" aria-pressed={now === "all"} disabled={recorded} onClick={() => onChange("all")}>
        All data
      </button>
    </div>
  );
}

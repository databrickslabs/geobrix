import { labelOf, type Act } from "./types";
import { DataChip } from "../scale/ScaleViews";
import { CacheMenu } from "./CacheMenu";
import { hashFor } from "./hash";
import { ModeChip } from "./ModeChip";
import { type TailorProps } from "./TailorDialog";
import { type Theme } from "./Theme";

interface Props {
  acts: Act[];
  active: string;
  theme: Theme;
  onToggleTheme: () => void;
  /** The presenter setting "Build diagrams step by step" (see CacheMenu). */
  stepByStep?: boolean;
  onStepByStep?: (on: boolean) => void;
  /** The cut of the talk for the Tailor dialog in the ⋯ menu. */
  tailor?: TailorProps;
}

export function ActTabs({ acts, active, theme, onToggleTheme, stepByStep, onStepByStep, tailor }: Props) {
  return (
    <header className="chrome">
      <div className="chrome-row wrap">
        <a className="brand" href={hashFor(acts[0], 0)} data-tip={"Strata\nBack to the first step"}>
          <span className="brand-mark">&#9670;</span> Strata
        </a>
        <nav className="tabs" aria-label="Topics">
          <ul>
            {acts.map((a) => (
              <li key={a.id}>
                <a href={hashFor(a, 0)} aria-current={a.id === active ? "page" : undefined} data-tip={`${a.title}\n${labelOf(a.steps[0])}${a.steps.length > 1 ? ` to ${labelOf(a.steps[a.steps.length - 1])}` : ""}`}>
                  {a.title}
                </a>
              </li>
            ))}
          </ul>
        </nav>
        <DataChip act={active} />
        <ModeChip />
        <button type="button" className="theme-toggle" data-tip={"Light or dark\nThe map and the sheet follow"} onClick={onToggleTheme} aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} theme`}>
          {theme === "dark" ? "Light" : "Dark"}
        </button>
        <CacheMenu stepByStep={stepByStep} onStepByStep={onStepByStep} tailor={tailor} />
      </div>
    </header>
  );
}

import type { Act } from "./types";
import { DataChip } from "../scale/ScaleViews";
import { CacheMenu } from "./CacheMenu";
import { hashFor } from "./hash";
import { ModeChip } from "./ModeChip";
import { type Theme } from "./Theme";

interface Props {
  acts: Act[];
  active: string;
  theme: Theme;
  onToggleTheme: () => void;
  /** The presenter setting "Build diagrams step by step" (see CacheMenu). */
  stepByStep?: boolean;
  onStepByStep?: (on: boolean) => void;
}

export function ActTabs({ acts, active, theme, onToggleTheme, stepByStep, onStepByStep }: Props) {
  return (
    <header className="chrome">
      <div className="chrome-row wrap">
        <a className="brand" href={hashFor(acts[0], 0)} data-tip={"Strata\nBack to the first step"}>
          <span className="brand-mark">&#9670;</span> Strata
        </a>
        <nav className="tabs" aria-label="Acts">
          <ul>
            {acts.map((a) => (
              <li key={a.id}>
                <a href={hashFor(a, 0)} aria-current={a.id === active ? "page" : undefined} data-tip={`${a.title}\n${a.steps.length} ${a.steps.length === 1 ? "step" : "steps"}`}>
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
        <CacheMenu stepByStep={stepByStep} onStepByStep={onStepByStep} />
      </div>
    </header>
  );
}

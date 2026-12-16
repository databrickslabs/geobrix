import { useContext, useRef, useState, type KeyboardEvent } from "react";
import { ShownCtx } from "../context";
import { acts, datasetCards } from "../data";
import { hashFor } from "../shell/hash";
import { crsLabel, type SourceCard } from "../shell/sourceCards";
import { labelOf } from "../shell/types";

/** The card's tooltip: its name, then the service, what it is used for and its terms (the tip layer shows a label and three values). */
export function tipFor(c: SourceCard): string {
  return `${c.name}\n${c.publisher}, via ${c.via}\n${c.use}\n${c.licence}`;
}

/** The steps a card feeds that the talk shows (a step the cut hides is not offered), each as the address it opens at. */
function stepLinks(c: SourceCard, shown: typeof acts) {
  const out: { id: string; href: string; label: string }[] = [];
  for (const id of c.steps) {
    const act = acts.find((a) => a.steps.some((s) => s.id === id));
    if (!act || !shown.find((a) => a.id === act.id)?.steps.some((s) => s.id === id)) continue;
    const i = act.steps.findIndex((s) => s.id === id);
    out.push({ id, href: hashFor(act, i), label: labelOf(act.steps[i]) });
  }
  return out;
}

function Card({ k, c, shown }: { k: string; c: SourceCard; shown: typeof acts }) {
  const steps = stepLinks(c, shown);
  return (
    <li className="card src-card" data-source={k} data-tip={tipFor(c)}>
      <div className="src-top">
        <h3 className="src-name">{c.name}</h3>
        <a className="src-ext" href={c.link} target="_blank" rel="noopener noreferrer" aria-label={`${c.name}: the publisher's page (opens in a new tab)`}>
          <svg viewBox="0 0 12 12" width="12" height="12" aria-hidden="true" focusable="false">
            <path d="M4.5 2H2v8h8V7.5M7 2h3v3M10 2 5.5 6.5" fill="none" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </a>
      </div>
      <p className="src-meta">
        {c.publisher}, via {c.via}
      </p>
      <p className="src-use">{c.use}</p>
      <p className="src-chips">
        <span className="src-chip">{c.format}</span>
        <span className="src-chip">{crsLabel(c.crs)}</span>
      </p>
      <p className="src-licence">{c.licence}</p>
      {steps.length > 0 && (
        <p className="src-steps">
          <span className="visually-hidden">Feeds: </span>
          {steps.map((s) => (
            <a key={s.id} href={s.href}>
              {s.label}
            </a>
          ))}
        </p>
      )}
    </li>
  );
}

/** The key of the tab a key press moves to (WAI-ARIA tabs: arrows wrap round, Home and End go to the ends), or null for a key the tabs leave alone. */
export function tabAfter(key: string, at: number, count: number): number | null {
  if (key === "ArrowRight") return (at + 1) % count;
  if (key === "ArrowLeft") return (at - 1 + count) % count;
  if (key === "Home") return 0;
  if (key === "End") return count - 1;
  return null;
}

/**
 * The decoder ring of the talk: a tab for each group of datasets, and under the one chosen a card for each dataset, saying who publishes it, where Strata
 * reads it from, what it is used for, the format and CRS it arrives in, its terms, and the steps it feeds. The words are content/sources.yaml; a test keeps
 * it equal to what the land task stages. The tabs are WAI-ARIA tabs: the arrow keys move between them while one has the focus (the page's own arrows
 * step the talk everywhere else, see keyAction).
 */
export function Sources() {
  const shown = useContext(ShownCtx) ?? acts;
  const groups = datasetCards.groups.map((g) => ({ ...g, keys: Object.keys(datasetCards.sources).filter((k) => datasetCards.sources[k].group === g.id) })).filter((g) => g.keys.length > 0);
  const [at, setAt] = useState(0);
  const tabs = useRef<(HTMLButtonElement | null)[]>([]);
  const g = groups[at];
  const onKeyDown = (e: KeyboardEvent) => {
    const to = tabAfter(e.key, at, groups.length);
    if (to === null) return;
    e.preventDefault();
    setAt(to);
    tabs.current[to]?.focus();
  };
  return (
    <div className="sources">
      <div className="ec-tabs src-tabs" role="tablist" aria-label="Kinds of source" onKeyDown={onKeyDown}>
        {groups.map((x, i) => (
          <button
            key={x.id}
            ref={(el) => {
              tabs.current[i] = el;
            }}
            type="button"
            role="tab"
            id={`src-tab-${x.id}`}
            className="chip src-tab"
            aria-selected={i === at}
            aria-controls={`src-panel-${x.id}`}
            tabIndex={i === at ? 0 : -1}
            onClick={() => setAt(i)}
          >
            {x.name}
            <span className="src-count">{x.keys.length}</span>
          </button>
        ))}
      </div>
      <div className="src-panel" role="tabpanel" id={`src-panel-${g.id}`} aria-labelledby={`src-tab-${g.id}`} data-group={g.id}>
        <ul className="src-cards" role="list">
          {g.keys.map((k) => (
            <Card key={k} k={k} c={datasetCards.sources[k]} shown={shown} />
          ))}
        </ul>
      </div>
    </div>
  );
}

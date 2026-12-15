import { acts, explainers } from "../data";
import { useScale } from "../scale/context";
import { fmtCount, fmtTotals, totalsFor } from "../scale/model";
import { SIDES } from "../shell/hoodCard";

/** The first step of the talk: what the showcase is, what it shows act by act, and how much data is in play. The words are in explainers.yaml; the numbers are the scale tables'. */
export function Scenario() {
  const m = useScale();
  const sc = explainers["architecture-scenario"]?.scenario;
  if (!sc) return null;
  const all = m.summary.find((s) => s.act === "all" && s.assetClass === "all");
  const t = fmtTotals(totalsFor(m, "all"));
  const titleOf = (id: string) => acts.find((a) => a.id === id)?.title ?? id;
  return (
    <div className="scenario" data-state={m.ready ? "ready" : "loading"}>
      <section className="card scn-example" aria-label="The example">
        <p className="kicker-sm">The example</p>
        <p className="scn-lead">{sc.example}</p>
        <p className="scn-areas">{sc.areas}</p>
        <p className="scn-pattern">{sc.pattern}</p>
      </section>
      <section className="card scn-shows" aria-label="What we will show">
        <p className="kicker-sm">What we will show</p>
        <ol className="scn-list">
          {sc.shows.map((s) => (
            <li key={s.act}>
              <a className="scn-row" href={`#${s.act}/0`} data-act={s.act}>
                <span className="scn-act">{titleOf(s.act)}</span>
                <span className="scn-text">{s.text}</span>
                <span className="scn-tags">
                  {s.sides.map((side) => (
                    <span key={side} className="scn-tag" data-side={side}>
                      <i aria-hidden="true" />
                      {SIDES[side]}
                    </span>
                  ))}
                </span>
              </a>
            </li>
          ))}
        </ol>
      </section>
      <p className="scn-data" data-scn-data aria-label="The data in play">
        <span className="scn-data-label">The data in play</span>
        {all ? (
          <>
            <b data-total="size">{t.size}</b>
            <span data-total="rows">{t.rows}</span>
            {all.tiles ? <span data-total="tiles">{fmtCount(all.tiles)} tiles</span> : null}
            {all.pixels ? <span data-total="pixels">{fmtCount(all.pixels)} px</span> : null}
          </>
        ) : (
          <span>size not measured</span>
        )}
      </p>
    </div>
  );
}

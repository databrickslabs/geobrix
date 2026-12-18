import { useContext, useLayoutEffect, useRef, useState, type CSSProperties } from "react";
import { ShownCtx } from "../context";
import { acts, explainers } from "../data";
import { useScale } from "../scale/context";
import { fmtCount, fmtTotals, totalsFor } from "../scale/model";
import { hashFor } from "../shell/hash";
import { HoodIcon } from "../shell/HoodIcon";
import { SIDES, type IconName } from "../shell/hoodCard";

/** The small picture of each act, from the set the under-the-hood cards use. */
const ACT_ICON: Record<string, IconName> = { architecture: "layers", registration: "table", raster: "image", telemetry: "stream", engines: "engines", agent: "chat" };

/** A figure such as `76.1 M rows`: its number, its decimals and the rest of the words. */
const FIGURE = /^(\d[\d,]*)(\.\d+)?(.*)$/s;

/**
 * A figure that counts up to its value once as it appears (a text such as `76.1 M rows`; one that holds no number is shown as it is). At rest, and under
 * reduced motion at once, it is exactly the text it was given. The width of the finished text is held while it counts, so nothing beside it moves.
 */
export function Figure({ text, tag: Tag, total, delay }: { text: string; tag: "b" | "span"; total: string; delay: number }) {
  const ref = useRef<HTMLElement>(null);
  const played = useRef(false);
  const [shown, setShown] = useState(text);
  useLayoutEffect(() => {
    const el = ref.current;
    const m = FIGURE.exec(text);
    if (!el) return;
    if (played.current || !m || window.matchMedia?.("(prefers-reduced-motion: reduce)").matches) {
      setShown(text);
      return;
    }
    const decimals = m[2] ? m[2].length - 1 : 0;
    const target = Number(`${m[1].replace(/,/g, "")}${m[2] ?? ""}`);
    el.style.minWidth = `${el.getBoundingClientRect().width}px`;
    const t0 = performance.now() + delay;
    let raf = 0;
    const tick = (now: number) => {
      const k = Math.min(1, Math.max(0, (now - t0) / 1100));
      const v = target * (1 - Math.pow(1 - k, 4));
      setShown(`${v.toLocaleString("en-US", { minimumFractionDigits: decimals, maximumFractionDigits: decimals, useGrouping: m[1].includes(",") })}${m[3]}`);
      if (k < 1) raf = requestAnimationFrame(tick);
      else {
        played.current = true;
        setShown(text);
        el.style.minWidth = "";
      }
    };
    setShown(`${(0).toFixed(decimals)}${m[3]}`);
    raf = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(raf);
  }, [text, delay]);
  return (
    <Tag ref={ref as never} className="scn-fig" data-total={total}>
      {shown}
    </Tag>
  );
}

/** The first step of the talk: what the showcase is, what it shows topic by topic (the topics the cut shows), and how much data is in play. The words are in explainers.yaml; the numbers are the scale tables'. */
export function Scenario() {
  const m = useScale();
  const shown = useContext(ShownCtx) ?? acts;
  const sc = explainers["architecture-scenario"]?.scenario;
  if (!sc) return null;
  const all = m.summary.find((s) => s.act === "all" && s.assetClass === "all");
  const t = fmtTotals(totalsFor(m, "all"));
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
          {sc.shows
            .map((s) => ({ s, topic: shown.find((a) => a.id === s.act) }))
            .filter((x) => x.topic)
            .map(({ s, topic }, i) => (
              <li key={s.act} style={{ "--i": i } as CSSProperties}>
                <a className="scn-row" href={hashFor(topic!, 0)} data-act={s.act}>
                  <span className="scn-act">
                    <span className="scn-ico">{ACT_ICON[s.act] ? <HoodIcon name={ACT_ICON[s.act]} size={18} /> : null}</span>
                    {topic!.title}
                  </span>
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
            <Figure tag="b" total="size" text={t.size} delay={0} />
            <Figure tag="span" total="rows" text={t.rows} delay={140} />
            {all.tiles ? <Figure tag="span" total="tiles" text={`${fmtCount(all.tiles)} tiles`} delay={280} /> : null}
            {all.pixels ? <Figure tag="span" total="pixels" text={`${fmtCount(all.pixels)} px`} delay={420} /> : null}
          </>
        ) : (
          <span>size not measured</span>
        )}
      </p>
    </div>
  );
}

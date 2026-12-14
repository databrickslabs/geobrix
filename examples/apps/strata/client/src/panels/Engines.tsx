import { useEffect, useState, useSyncExternalStore } from "react";
import { api as defaultApi, type Api, type BurstResult } from "../api";
import { AOIS, aoiChoice, currentDrawn, drawnAoi } from "../aoi";
import { showKm2 } from "../draw/machine";
import { AoiSwitch, DRAWN_NEEDS_LIVE_SHORT, useDrawnNeedsLive } from "./AoiSwitch";
import { useRecordedGuard } from "./recordedGuard";
import { explainers } from "../data";
import { useNow } from "../map/useGauges";
import type { PanelProps } from "../registry";
import { Size } from "../scale/ScaleViews";
import { useSize } from "../scale/context";
import { HoodMark } from "../shell/hood";
import { setLiveNote } from "../shell/liveNotes";
import { fmtInt, fmtNum } from "./format";
import { screenRunState } from "./screenState";
import { SaveAoi } from "./SaveAoi";
import { BAR_MAX_MS, BAR_MIN_MS, barWidth, engineResults, formatMs } from "./results";

const ENGINE_LABELS = { dbsql: "SQL warehouse", rt: "Lakehouse//RT", lakebase: "Lakebase" } as const;
type EngineId = keyof typeof ENGINE_LABELS;

/** A whole number as it is, anything else to one decimal. */
const fmtMetric = (v: number): string => (Number.isInteger(v) ? fmtInt(v) : fmtNum(v, 1));

/** What the report card shows: the count of wells, the share of public and trust land, the roads and the watersheds, which every area has. The state split is left to the report: a zero there reads as a measurement of Texas against New Mexico. */
const SHOWN_METRICS = ["wells_total", "public_land_pct", "roads_km", "watersheds_hu12"];
export function shownMetrics<T extends { metric: string }>(rows: T[]): T[] {
  const picked = SHOWN_METRICS.flatMap((k) => rows.filter((r) => r.metric === k));
  const rest = rows.filter((r) => !SHOWN_METRICS.includes(r.metric) && !/^wells_(tx|nm)$/.test(r.metric));
  return [...picked, ...rest].slice(0, 4);
}

/** The label of a metric on the card: the words of the metric, or the plain name of the share of land. */
export const metricLabel = (metric: string): string => (metric === "public_land_pct" ? "public and trust land" : metric.replace(/_/g, " "));

/**
 * The class split of the share of public land, from the report's detail text ("Federal 43.30%, NM State Trust 6.33%, TX PSF (GLO) 0.00%; minerals only
 * (surface sold, not in this share) TX PSF 0.00%"): the classes that hold any of the area, and the minerals under sold surface when there are some.
 */
export function landSplit(detail: string): string {
  const [surface = "", minerals = ""] = detail.split(";");
  const part = (t: string) => {
    const m = /^(.+?)\s+(\d+(?:\.\d+)?)%$/.exec(t.trim());
    return m && Number(m[2]) >= 0.05 ? `${m[1]} ${fmtNum(Number(m[2]), 1)}%` : null;
  };
  const classes = surface.split(", ").flatMap((t) => part(t) ?? []);
  const under = /\)\s*(.+)$/.exec(minerals.trim());
  const m = under ? part(under[1]) : null;
  return [...classes, ...(m ? [`minerals under sold surface: ${m}`] : [])].join(" · ");
}

/** A value on the card: a share with its percent sign, a count as a number, nothing as "none". */
export const fmtLine = (m: { metric: string; value: number; unit?: string }): string => (m.unit === "pct" ? `${fmtNum(m.value, 1)}%` : fmtShown(m.value));

/** A value of nothing is said as nothing: an area with no pipeline has "none", not a 0 that reads as a measurement. */
export const fmtShown = (v: number): string => (v === 0 ? "none" : fmtMetric(v));

const why = (id: EngineId): string => explainers["eng-compare"]?.why?.[id] ?? "";

/** What each time is, for the drawer: the same words as the notes on the cards. */
export const HOW_MEASURED = [
  "Every time is measured at the app server, from the request to the answer. Drawing the result on screen is not included.",
  "SQL warehouse: the report is polled until it is done, so the time includes the polling (gaps of 25 to 200 ms) and any cold start of the warehouse. Run it twice: the second run is the warm one.",
  "Lakehouse//RT: one call per lookup. The burst has each user click once a second, so it shows latency under a steady load, not a limit. p50 and p95 are of the lookups that answered.",
  "Lakebase: the PostGIS count query only, not the connection and not the save.",
].join("\n");

/** More than this share of failed lookups is worth a warning beside the percentiles. */
const WARN_ERROR_SHARE = 0.05;

export function burstFailed(r: Pick<BurstResult, "requests" | "errors">): boolean {
  return r.requests > 0 && r.errors === r.requests;
}

/** The three latencies on one log axis, so a 10 ms lookup and a 2 s report both show. */
export function LatencyBars() {
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get);
  const rtFailed = r.rt ? burstFailed(r.rt) : false;
  const screeningSize = useSize("screening");
  const wellsSize = useSize("wells");
  const bars: { id: EngineId; label: string; ms: number | null; detail: string; p95?: number | null; failed?: boolean }[] = [
    { id: "dbsql", label: "Full screening report", ms: r.dbsql?.ms ?? null, detail: r.dbsql ? `${r.dbsql.rows.length} metrics · ${screeningSize}` : "" },
    { id: "rt", label: "Click lookup, p50 under load", ms: rtFailed ? null : (r.rt?.p50 ?? null), detail: r.rt && !rtFailed ? `p95 ${formatMs(r.rt.p95 ?? 0)} · ${r.rt.qps} queries/s · ${wellsSize}` : "", p95: rtFailed ? null : r.rt?.p95, failed: rtFailed },
    { id: "lakebase", label: "PostGIS count", ms: r.lakebase?.ms ?? null, detail: r.lakebase ? `${fmtInt(r.lakebase.count)} wells inside · ${wellsSize}` : "" },
  ];
  const ticks = [1, 10, 100, 1000, 10_000];
  return (
    <figure className="latency card" aria-label="Latency of the three engines">
      <figcaption className="kicker-sm">Server-side query time, one log axis</figcaption>
      <ul className="bars">
        {bars.map((b) => (
          <li key={b.id} className={`bar-row bar-${b.id}`} data-ms={b.ms ?? ""}>
            <span className="bar-engine">{ENGINE_LABELS[b.id]}</span>
            <span className="bar-value">{b.failed ? "all failed" : b.ms === null ? "not run yet" : formatMs(b.ms)}</span>
            <span className="bar-track">
              {b.ms !== null && <span className="bar-fill" style={{ width: `${barWidth(b.ms)}%` }} />}
              {b.p95 != null && b.ms !== null && <span className="bar-p95" style={{ left: `${barWidth(b.p95)}%` }} title={`p95 ${formatMs(b.p95)}`} />}
            </span>
            <span className="bar-detail">{b.detail ? `${b.label} · ${b.detail}` : b.label}</span>
          </li>
        ))}
      </ul>
      <div className="bar-axis" aria-hidden="true">
        {ticks.map((t) => (
          <span key={t} style={{ left: `${barWidth(t)}%` }}>
            {t >= 1000 ? `${t / 1000} s` : `${t} ms`}
          </span>
        ))}
      </div>
      <span className="visually-hidden">Axis from {BAR_MIN_MS} ms to {BAR_MAX_MS / 1000} s, logarithmic.</span>
      <p className="engine-note">Measured at the app server, from request to answer. The screen drawing the result is not included.</p>
    </figure>
  );
}

function ScreenCard({ api, drawnWkt }: { api: Api; drawnWkt?: string }) {
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get).dbsql;
  const aoi = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const current = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const area = drawnWkt ?? current?.wkt;
  const needsLive = useDrawnNeedsLive();
  const [startedAt, setStartedAt] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);
  const now = useNow(250);
  const busy = startedAt !== null;
  async function run() {
    setStartedAt(Date.now());
    setError(null);
    try {
      // A preset area goes by name, so its raster metrics are read from a table. A drawn area goes as WKT alone and the
      // report reads the rasters live.
      const out = area === undefined ? await api.engines.screen(AOIS[aoi].wkt, aoi) : await api.engines.screen(area);
      engineResults.set("dbsql", area === undefined ? { ...out, at: Date.now(), aoi } : { ...out, at: Date.now(), drawn: true });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setStartedAt(null);
    }
  }
  const state = screenRunState(area === undefined ? aoi : null, startedAt === null ? 0 : (now - startedAt) / 1000);
  return (
    <section className="card engine-card engine-dbsql hood-host" aria-label="SQL warehouse">
      <HoodMark id="dbsql" />
      <div className="engine-info">
        <p className="kicker-sm">{ENGINE_LABELS.dbsql}</p>
        <h2 className="engine-title">Full screening report</h2>
        <p className="engine-why">{why("dbsql")}</p>
      </div>
      <div className="engine-act">
        <button type="button" className="btn btn-primary" disabled={busy || needsLive} onClick={() => void run()}>
          {busy ? state.button : "Run the report"}
        </button>
        {busy && state.live && <progress className="burst-progress" aria-label="Reading the rasters" />}
        <p className="engine-note" role={busy ? "status" : undefined}>
          {busy ? state.message : needsLive ? DRAWN_NEEDS_LIVE_SHORT : "Includes polling and any warehouse cold start: run it twice."}
        </p>
      </div>
      <div className="engine-out">
        {r && (
          <>
            <p className="engine-big">
              {formatMs(r.ms)}
              <span>
                for {r.rows.length} metrics{r.aoi ? ` · ${AOIS[r.aoi].label}` : r.drawn ? " · Drawn area" : ""} · <Size k="screening" />
              </span>
            </p>
            <ul className="metric-list">
              {shownMetrics(r.rows).map((m) => (
                <li key={m.metric}>
                  <span>{metricLabel(m.metric)}</span>
                  <b>{fmtLine(m)}</b>
                  {m.metric === "public_land_pct" && landSplit(m.detail) && <small className="metric-detail">{landSplit(m.detail)}</small>}
                </li>
              ))}
            </ul>
          </>
        )}
        {error && (
          <p className="engine-error" role="alert">
            {error}
          </p>
        )}
      </div>
    </section>
  );
}

function BurstCard({ api }: { api: Api }) {
  const guard = useRecordedGuard();
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get).rt;
  const aoi = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const drawn = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const needsLive = useDrawnNeedsLive();
  const [users, setUsers] = useState(50);
  const [seconds, setSeconds] = useState(10);
  const [startedAt, setStartedAt] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);
  const now = useNow(250);
  const busy = startedAt !== null;
  async function run() {
    setStartedAt(Date.now());
    setError(null);
    try {
      // The simulated users click inside the lease chosen on the switch, or inside the area drawn.
      const out = await api.engines.burst(users, seconds, drawn ? { wkt: drawn.wkt } : aoi);
      engineResults.set("rt", drawn ? { ...out, at: Date.now(), drawn: true } : { ...out, at: Date.now(), aoi });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setStartedAt(null);
    }
  }
  const elapsed = startedAt === null ? 0 : Math.min(seconds, Math.max(0, (now - startedAt) / 1000));
  const failed = r ? burstFailed(r) : false;
  const manyErrors = r ? r.errors / Math.max(1, r.requests) > WARN_ERROR_SHARE : false;
  return (
    <section className="card engine-card engine-rt hood-host" aria-label="Lakehouse//RT">
      <HoodMark id="rt" />
      <div className="engine-info">
        <p className="kicker-sm">{ENGINE_LABELS.rt} · Preview</p>
        <h2 className="engine-title">Click lookups under load</h2>
        <p className="engine-why">{why("rt")}</p>
      </div>
      <div className="engine-act">
        <div className="field-row">
          <label className="field">
            <span className="field-label">Users</span>
            <input type="number" min={1} max={100} value={users} disabled={busy} onChange={(e) => setUsers(Math.max(1, Math.min(100, Math.round(Number(e.target.value)) || 1)))} />
          </label>
          <label className="field">
            <span className="field-label">Seconds</span>
            <input type="number" min={1} max={30} value={seconds} disabled={busy} onChange={(e) => setSeconds(Math.max(1, Math.min(30, Math.round(Number(e.target.value)) || 1)))} />
          </label>
        </div>
        <button type="button" className="btn btn-primary" disabled={busy || guard.disabled || needsLive} title={guard.title} onClick={() => void run()}>
          {busy ? `${users} users clicking… ${elapsed.toFixed(0)} of ${seconds} s` : "Start the burst"}
        </button>
        {busy && <progress className="burst-progress" max={seconds} value={elapsed} aria-label="Burst progress" />}
        <p className="engine-note">{needsLive ? DRAWN_NEEDS_LIVE_SHORT : `Each user clicks once a second, inside ${drawn ? "the drawn area" : AOIS[aoi].label}.`}</p>
      </div>
      <div className="engine-out">
        {r && !busy && (
          <>
            {failed ? (
              <p className="engine-big engine-big-bad">
                No successful queries
                <span>all {r.requests} lookups failed</span>
              </p>
            ) : (
              <p className="engine-big">
                {formatMs(r.p50 ?? 0)}
                <span>
                  p50 · p95 {formatMs(r.p95 ?? 0)} · {r.qps} queries/s · <Size k="wells" />
                </span>
              </p>
            )}
            <p className={manyErrors && !failed ? "engine-warn" : "engine-note"} role="status">
              {r.requests} lookups from {r.users} users over {r.seconds} s, {r.errors} failed{manyErrors && !failed ? ": the percentiles cover the rest" : ""}.
            </p>
          </>
        )}
        {error && (
          <p className="engine-error" role="alert">
            {error}
          </p>
        )}
      </div>
    </section>
  );
}

function LakebaseCard({ api }: { api: Api }) {
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get).lakebase;
  const aoi = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const drawn = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const needsLive = useDrawnNeedsLive();
  return (
    <section className="card engine-card engine-lakebase hood-host" aria-label="Lakebase">
      <HoodMark id="lakebase" />
      <div className="engine-info">
        <p className="kicker-sm">{ENGINE_LABELS.lakebase}</p>
        <h2 className="engine-title">Save the AOI, then ask PostGIS</h2>
        <p className="engine-why">{why("lakebase")}</p>
      </div>
      {drawn ? (
        <SaveAoi key={drawn.wkt} wkt={drawn.wkt} defaultName={`Drawn AOI, ${showKm2(drawn.areaKm2)}`} api={api} className="engine-act" blocked={needsLive ? DRAWN_NEEDS_LIVE_SHORT : undefined} />
      ) : (
        <SaveAoi key={aoi} wkt={AOIS[aoi].wkt} defaultName={AOIS[aoi].label} api={api} className="engine-act" />
      )}
      <div className="engine-out">
        {r && (
          <p className="engine-big">
            {formatMs(r.ms)}
            <span>
              {fmtInt(r.count)} wells inside AOI #{r.aoiId} · <Size k="wells" />
            </span>
          </p>
        )}
      </div>
    </section>
  );
}

/** Act 4: the same AOI on three engines, in two columns: one row per engine, and the three latencies on one axis. */
export function Engines({ api = defaultApi, drawnWkt }: PanelProps & { api?: Api; drawnWkt?: string }) {
  useEffect(() => {
    setLiveNote("eng-compare", "how-measured", { title: "How the times are measured", code: HOW_MEASURED, lang: "text" });
  }, []);
  return (
    <div className="engines">
      <div className="engine-list">
        <AoiSwitch className="engine-aoi" canDraw={false} />
        <ScreenCard api={api} drawnWkt={drawnWkt} />
        <BurstCard api={api} />
        <LakebaseCard api={api} />
      </div>
      <LatencyBars />
    </div>
  );
}

import { useState, useSyncExternalStore } from "react";
import { api as defaultApi, type Api } from "../api";
import { explainers } from "../data";
import { HERO_AOI_WKT } from "../map/loader";
import type { PanelProps } from "../registry";
import { useNow } from "../map/useGauges";
import { fmtInt, fmtNum } from "./format";
import { SaveAoi } from "./SaveAoi";
import { BAR_MAX_MS, BAR_MIN_MS, barWidth, engineResults, formatMs } from "./results";

const ENGINE_LABELS = { dbsql: "SQL warehouse", rt: "Lakehouse//RT", lakebase: "Lakebase" } as const;
type EngineId = keyof typeof ENGINE_LABELS;

/** A whole number as it is, anything else to one decimal. */
const fmtMetric = (v: number): string => (Number.isInteger(v) ? fmtInt(v) : fmtNum(v, 1));

const why = (id: EngineId): string => explainers["eng-compare"]?.why?.[id] ?? "";

/** The three latencies on one log axis, so a 10 ms lookup and a 2 s report both show. */
export function LatencyBars() {
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get);
  const bars: { id: EngineId; label: string; ms: number | null; detail: string; p95?: number }[] = [
    { id: "dbsql", label: "Full screening report", ms: r.dbsql?.ms ?? null, detail: r.dbsql ? `${r.dbsql.rows.length} metrics` : "" },
    { id: "rt", label: "Click lookup, p50 under load", ms: r.rt?.p50 ?? null, detail: r.rt ? `p95 ${formatMs(r.rt.p95)} · ${r.rt.qps} queries/s` : "", p95: r.rt?.p95 },
    { id: "lakebase", label: "PostGIS count", ms: r.lakebase?.ms ?? null, detail: r.lakebase ? `${fmtInt(r.lakebase.count)} wells` : "" },
  ];
  const ticks = [1, 10, 100, 1000, 10_000];
  return (
    <figure className="latency card" aria-label="Latency of the three engines">
      <figcaption className="kicker-sm">Latency, one log axis</figcaption>
      <ul className="bars">
        {bars.map((b) => (
          <li key={b.id} className={`bar-row bar-${b.id}`} data-ms={b.ms ?? ""}>
            <span className="bar-engine">{ENGINE_LABELS[b.id]}</span>
            <span className="bar-track">
              {b.ms !== null && <span className="bar-fill" style={{ width: `${barWidth(b.ms)}%` }} />}
              {b.p95 !== undefined && b.ms !== null && <span className="bar-p95" style={{ left: `${barWidth(b.p95)}%` }} title={`p95 ${formatMs(b.p95)}`} />}
            </span>
            <span className="bar-value">{b.ms === null ? "not run yet" : formatMs(b.ms)}</span>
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
    </figure>
  );
}

function ScreenCard({ api }: { api: Api }) {
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get).dbsql;
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  async function run() {
    setBusy(true);
    setError(null);
    try {
      const out = await api.engines.screen(HERO_AOI_WKT);
      engineResults.set("dbsql", { ...out, at: Date.now() });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }
  return (
    <section className="card engine-card engine-dbsql" aria-label="SQL warehouse">
      <p className="kicker-sm">{ENGINE_LABELS.dbsql}</p>
      <h2 className="engine-title">Full screening report</h2>
      <p className="engine-why">{why("dbsql")}</p>
      <button type="button" className="btn btn-primary" disabled={busy} onClick={() => void run()}>
        {busy ? "Running the report…" : "Run the report"}
      </button>
      {r && (
        <>
          <p className="engine-big">
            {formatMs(r.ms)}
            <span>for {r.rows.length} metrics</span>
          </p>
          <ul className="metric-list">
            {r.rows.slice(0, 5).map((m) => (
              <li key={m.metric}>
                <span>{m.metric.replace(/_/g, " ")}</span>
                <b>{fmtMetric(m.value)}</b>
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
    </section>
  );
}

function BurstCard({ api }: { api: Api }) {
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get).rt;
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
      const out = await api.engines.burst(users, seconds);
      engineResults.set("rt", { ...out, at: Date.now() });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setStartedAt(null);
    }
  }
  const elapsed = startedAt === null ? 0 : Math.min(seconds, Math.max(0, (now - startedAt) / 1000));
  return (
    <section className="card engine-card engine-rt" aria-label="Lakehouse//RT">
      <p className="kicker-sm">{ENGINE_LABELS.rt} · Beta</p>
      <h2 className="engine-title">Click lookups under load</h2>
      <p className="engine-why">{why("rt")}</p>
      <div className="field-row">
        <label className="field">
          <span className="field-label">Users</span>
          <input type="number" min={1} max={100} value={users} disabled={busy} onChange={(e) => setUsers(Math.max(1, Math.min(100, Number(e.target.value) || 1)))} />
        </label>
        <label className="field">
          <span className="field-label">Seconds</span>
          <input type="number" min={1} max={30} value={seconds} disabled={busy} onChange={(e) => setSeconds(Math.max(1, Math.min(30, Number(e.target.value) || 1)))} />
        </label>
      </div>
      <button type="button" className="btn btn-primary" disabled={busy} onClick={() => void run()}>
        {busy ? `${users} users clicking… ${elapsed.toFixed(0)} of ${seconds} s` : "Start the burst"}
      </button>
      {busy && <progress className="burst-progress" max={seconds} value={elapsed} aria-label="Burst progress" />}
      {r && !busy && (
        <>
          <p className="engine-big">
            {formatMs(r.p50)}
            <span>
              p50 · p95 {formatMs(r.p95)} · {r.qps} queries/s
            </span>
          </p>
          <p className="engine-note" role="status">
            {r.requests} lookups from {r.users} users over {r.seconds} s, {r.errors} failed{r.capped ? " (the request was capped)" : ""}.
          </p>
        </>
      )}
      {error && (
        <p className="engine-error" role="alert">
          {error}
        </p>
      )}
    </section>
  );
}

function LakebaseCard({ api }: { api: Api }) {
  const r = useSyncExternalStore(engineResults.subscribe, engineResults.get).lakebase;
  return (
    <section className="card engine-card engine-lakebase" aria-label="Lakebase">
      <p className="kicker-sm">{ENGINE_LABELS.lakebase}</p>
      <h2 className="engine-title">Save the AOI, then ask PostGIS</h2>
      <p className="engine-why">{why("lakebase")}</p>
      <SaveAoi wkt={HERO_AOI_WKT} api={api} />
      {r && (
        <p className="engine-big">
          {formatMs(r.ms)}
          <span>
            {fmtInt(r.count)} wells inside AOI #{r.aoiId}
          </span>
        </p>
      )}
    </section>
  );
}

/** Act 4: the same AOI on three engines, side by side, and the three latencies on one axis. */
export function Engines({ api = defaultApi }: PanelProps & { api?: Api }) {
  return (
    <div className="engines">
      <LatencyBars />
      <div className="engine-grid">
        <ScreenCard api={api} />
        <BurstCard api={api} />
        <LakebaseCard api={api} />
      </div>
    </div>
  );
}

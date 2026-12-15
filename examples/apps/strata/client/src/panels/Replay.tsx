import { useCallback, useEffect, useState } from "react";
import { api as defaultApi, type Api, type ReplayStatus } from "../api";
import { useStrata } from "../context";
import { useRecordedGuard } from "./recordedGuard";
import { formatAge, freshnessSeconds } from "../map/liveGauges";
import { useNow } from "../map/useGauges";
import { startPolling } from "../queries/poll";

export interface ReplayControl {
  status: ReplayStatus | null;
  busy: boolean;
  error: string | null;
  start: () => Promise<void>;
  stop: () => Promise<void>;
}

/** The replay on the server: its status once a second while the card is on screen, and the two buttons. */
export function useReplay(api: Api = defaultApi, intervalMs = 1000): ReplayControl {
  const [status, setStatus] = useState<ReplayStatus | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(
    () =>
      startPolling(async (signal) => {
        try {
          const s = await api.replay.status(signal);
          if (!signal.aborted) {
            setStatus(s);
            setError(null);
          }
        } catch (e) {
          if (!signal.aborted) setError(e instanceof Error ? e.message : String(e));
        }
      }, intervalMs),
    [api, intervalMs],
  );

  const run = useCallback(async (call: () => Promise<ReplayStatus>) => {
    setBusy(true);
    try {
      setStatus(await call());
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }, []);

  return {
    status,
    busy,
    error,
    start: () => run(() => api.replay.start()),
    stop: () => run(() => api.replay.stop()),
  };
}

export function replayLabel(s: ReplayStatus | null): string {
  if (!s) return "checking";
  if (s.available === false) return "not set up";
  if (s.starting) return "opening the stream";
  if (s.running) return "running";
  if (s.finished) return "finished";
  return "stopped";
}

/** The replay over the map: start it, watch the dots pulse, and read how fresh the table is. */
export function ReplayCard({ api = defaultApi }: { api?: Api }) {
  const { gauges } = useStrata();
  const { status, busy, error, start, stop } = useReplay(api);
  const guard = useRecordedGuard();
  const now = useNow();
  const running = !!status && (status.running || status.starting);
  const unavailable = status?.available === false;
  const age = freshnessSeconds(gauges.frame, now);
  return (
    <aside className="card replay-card" aria-label="Zerobus replay" data-state={replayLabel(status).replace(/ /g, "-")}>
      <p className="kicker-sm">Zerobus replay</p>
      <div className="replay-row">
        <span className={`chip replay-chip${running ? " is-running" : ""}`}>{replayLabel(status)}</span>
        {status && !unavailable && (
          <span className="replay-count">
            {status.finished && !status.error ? `${status.sent} readings sent and acknowledged` : `${status.sent} of ${status.total || "–"} readings queued`}
          </span>
        )}
      </div>
      <button type="button" className="btn btn-primary" disabled={busy || unavailable || !status || guard.disabled} title={guard.title} onClick={() => void (running ? stop() : start())}>
        {running ? "Stop the replay" : "Start the replay"}
      </button>
      <p className="complex-big replay-fresh" aria-live="off">
        {formatAge(age)}
        <span>since the newest reading</span>
      </p>
      {gauges.frame.changed > 0 && <p className="replay-note">{gauges.frame.changed} gauge{gauges.frame.changed === 1 ? "" : "s"} changed in the last poll</p>}
      {unavailable && <p className="replay-note" role="status">The replay is not set up here: {status?.reason}</p>}
      {(error || status?.error) && (
        <p className="replay-error" role="alert">
          {error ?? status?.error}
        </p>
      )}
      {gauges.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
    </aside>
  );
}

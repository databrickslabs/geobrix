import { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { BLOCKED_EVENT } from "../readOnly";

export interface ModeInfo {
  mode: "deployed" | "local-live" | "local-fixtures";
  readOnly: boolean;
}

export async function fetchMode(): Promise<ModeInfo | null> {
  try {
    const res = await fetch("/api/mode");
    if (!res.ok) return null;
    const j = (await res.json()) as Partial<ModeInfo>;
    return j.mode === "deployed" || j.mode === "local-live" || j.mode === "local-fixtures" ? { mode: j.mode, readOnly: j.readOnly === true } : null;
  } catch {
    return null;
  }
}

/** What the chip says for a level: nothing on a deployed app. A local live run that may write says so. */
export function modeLabel(m: ModeInfo | null): string | null {
  if (!m || m.mode === "deployed") return null;
  if (m.mode === "local-fixtures") return "Local · fixtures";
  return `Local · live (dev workspace)${m.readOnly ? "" : " · writes on"}`;
}

const TIPS = {
  "local-fixtures": "Local fixtures\nFakes and committed tiles: no workspace is called",
  "local-live": "Local live\nThis laptop's server, your identity, the dev workspace",
} as const;

/** Beside "Data in play": which level this is, from the server (`/api/mode`), and the toast for a write a read-only run refused. */
export function ModeChip({ read = fetchMode, toastMs = 8000 }: { read?: () => Promise<ModeInfo | null>; toastMs?: number }) {
  const [info, setInfo] = useState<ModeInfo | null>(null);
  const [toast, setToast] = useState<string | null>(null);
  const timer = useRef(0);
  useEffect(() => {
    let alive = true;
    read().then((m) => alive && setInfo(m), () => undefined);
    return () => {
      alive = false;
    };
  }, [read]);
  useEffect(() => {
    const on = (e: Event) => {
      setToast(String((e as CustomEvent<string>).detail));
      window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => setToast(null), toastMs);
    };
    window.addEventListener(BLOCKED_EVENT, on);
    return () => {
      window.removeEventListener(BLOCKED_EVENT, on);
      window.clearTimeout(timer.current);
    };
  }, [toastMs]);
  const label = modeLabel(info);
  return (
    <>
      {label && info && info.mode !== "deployed" && (
        <span className="mode-chip" data-mode={info.mode} data-readonly={info.readOnly ? "1" : "0"} data-tip={TIPS[info.mode]}>
          {label.split(" · ")[0]}
          <span className="mode-rest"> · {label.split(" · ").slice(1).join(" · ")}</span>
        </span>
      )}
      {toast &&
        createPortal(
          <div className="cache-toast-host" role="status" aria-live="polite">
            <div className="cache-toast" data-kind="failed">
              <span className="cache-toast-text">{toast}</span>
              <button type="button" className="hl-close" aria-label="Dismiss" onClick={() => setToast(null)}>
                &times;
              </button>
            </div>
          </div>,
          document.body,
        )}
    </>
  );
}

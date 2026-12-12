import { useState } from "react";
import { api as defaultApi, type Api } from "../api";
import { useRecordedGuard } from "./recordedGuard";
import { engineResults } from "./results";

/** The Lakebase half of Act 4: save the AOI with a note as a row, then ask PostGIS how many wells fall inside it. */
export function SaveAoi({ wkt, defaultName = "Hero AOI", api = defaultApi, className, blocked }: { wkt: string; defaultName?: string; api?: Api; className?: string; blocked?: string }) {
  const guard = useRecordedGuard();
  const [name, setName] = useState(defaultName);
  const [note, setNote] = useState("Pad 3, north of the ridge");
  const [saved, setSaved] = useState<{ id: number; name: string } | null>(null);
  const [busy, setBusy] = useState<"save" | "count" | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function save() {
    setBusy("save");
    setError(null);
    try {
      const { id } = await api.lakebase.save(name, note, wkt);
      setSaved({ id, name });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(null);
    }
  }

  async function count() {
    if (!saved) return;
    setBusy("count");
    setError(null);
    try {
      const r = await api.lakebase.postgis(saved.id);
      engineResults.set("lakebase", { aoiId: saved.id, name: saved.name, count: r.count, ms: r.ms, at: Date.now() });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(null);
    }
  }

  return (
    <div className={`save-aoi${className ? ` ${className}` : ""}`}>
      <div className="field-row">
        <label className="field">
          <span className="field-label">Name</span>
          <input type="text" value={name} maxLength={120} onChange={(e) => setName(e.target.value)} />
        </label>
        <label className="field">
          <span className="field-label">Note</span>
          <input type="text" value={note} maxLength={500} onChange={(e) => setNote(e.target.value)} />
        </label>
      </div>
      <div className="btn-row">
        <button type="button" className="btn" disabled={busy !== null || !name.trim() || guard.disabled || !!blocked} title={blocked ?? guard.title} onClick={() => void save()}>
          {busy === "save" ? "Saving…" : "Save the AOI"}
        </button>
        <button type="button" className="btn btn-primary" disabled={busy !== null || !saved} onClick={() => void count()}>
          {busy === "count" ? "Asking PostGIS…" : "Count wells with PostGIS"}
        </button>
      </div>
      {saved && (
        <p className="engine-note" role="status">
          Saved as AOI #{saved.id}.
        </p>
      )}
      {error && (
        <p className="engine-error" role="alert">
          {error}
        </p>
      )}
    </div>
  );
}

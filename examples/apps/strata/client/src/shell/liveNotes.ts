// What a step produced while it ran, for "under the hood": the SQL Genie wrote for the question that was asked.
// The drawer shows these beside the source it pulled from the repo.
import { useSyncExternalStore } from "react";

export interface LiveNote {
  title: string;
  code: string;
  lang: string;
}

/** The notes of the Genie Agent (the SQL of its last answer): they belong to every step where its dock is, not to one step. */
export const GENIE_NOTES = "genie-agent";

const notes = new Map<string, LiveNote>();
const listeners = new Set<() => void>();
let version = 0;
const snapshots = new Map<string, { version: number; list: LiveNote[] }>();

const keyOf = (stepId: string, key: string) => `${stepId}\u0000${key}`;

/** Sets (or, with null, clears) a note of a step. */
export function setLiveNote(stepId: string, key: string, note: LiveNote | null): void {
  if (note) notes.set(keyOf(stepId, key), note);
  else notes.delete(keyOf(stepId, key));
  version++;
  listeners.forEach((l) => l());
}

/** The notes of a step, in the order they were first set. The same array is returned until a note changes. */
export function notesFor(stepId: string): LiveNote[] {
  const held = snapshots.get(stepId);
  if (held && held.version === version) return held.list;
  const prefix = `${stepId}\u0000`;
  const list = [...notes.entries()].filter(([k]) => k.startsWith(prefix)).map(([, v]) => v);
  snapshots.set(stepId, { version, list });
  return list;
}

const subscribe = (fn: () => void) => {
  listeners.add(fn);
  return () => listeners.delete(fn);
};

export function useLiveNotes(stepId: string): LiveNote[] {
  return useSyncExternalStore(subscribe, () => notesFor(stepId));
}

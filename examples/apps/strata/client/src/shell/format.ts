export function formatClock(totalSeconds: number): string {
  const s = Math.max(0, Math.floor(totalSeconds));
  const mm = Math.floor(s / 60);
  return `${String(mm).padStart(2, "0")}:${String(s % 60).padStart(2, "0")}`;
}

// The timer is for the presenter: hidden unless the URL asks for it (T toggles it afterwards).
export function timerFromSearch(search: string): boolean {
  return new URLSearchParams(search).get("timer") === "1";
}

/** The number of an act as the tabs read: the first tab is Act 1. */
export const actNumberOf = (acts: readonly { id: string }[], actId: string): number => acts.findIndex((a) => a.id === actId) + 1;

export function announcement(actNumber: number, stepIdx: number, title: string): string {
  return `Act ${actNumber}, step ${stepIdx + 1}: ${title}`;
}

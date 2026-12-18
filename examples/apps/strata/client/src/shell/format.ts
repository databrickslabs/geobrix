export function formatClock(totalSeconds: number): string {
  const s = Math.max(0, Math.floor(totalSeconds));
  const mm = Math.floor(s / 60);
  return `${String(mm).padStart(2, "0")}:${String(s % 60).padStart(2, "0")}`;
}

// The timer is for the presenter: hidden unless the URL asks for it (T toggles it afterwards).
export function timerFromSearch(search: string): boolean {
  return new URLSearchParams(search).get("timer") === "1";
}

/** What a screen reader hears as a step comes into view: the topic, the step's label and its heading. */
export function announcement(topic: string, label: string, title: string): string {
  return `${topic} · ${label}: ${title}`;
}

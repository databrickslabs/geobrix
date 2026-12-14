// A write the server refused because this is a read-only local live run (see server/mode.ts): the page shows what it said as a toast.
export const BLOCKED_EVENT = "strata:blocked";

export function announceBlocked(message: string): void {
  if (typeof window !== "undefined") window.dispatchEvent(new CustomEvent<string>(BLOCKED_EVENT, { detail: message }));
}

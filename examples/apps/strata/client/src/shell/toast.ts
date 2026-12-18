// The one toast of the page, beside the theme toggle's menu: what Clear cache did, and what a link says as it opens (a cut from the link, a hidden
// step). A store, so App and the menu share it; CacheMenu draws it on the page body. A newer toast replaces the one showing.
export interface Toast {
  text: string;
  failed?: boolean;
  /** A button in the toast ("Show it", "Show all"): it runs once and the toast goes. */
  action?: { label: string; run: () => void };
}

export const TOAST_MS = 8000;

let current: Toast | null = null;
let timer: ReturnType<typeof setTimeout> | undefined;
const listeners = new Set<() => void>();
const emit = () => {
  for (const cb of listeners) cb();
};

export const toasts = {
  get: (): Toast | null => current,
  subscribe(cb: () => void): () => void {
    listeners.add(cb);
    return () => {
      listeners.delete(cb);
    };
  },
  show(t: Toast, ms: number = TOAST_MS): void {
    current = t;
    clearTimeout(timer);
    timer = setTimeout(() => {
      current = null;
      emit();
    }, ms);
    emit();
  },
  clear(): void {
    clearTimeout(timer);
    timer = undefined;
    if (current === null) return;
    current = null;
    emit();
  },
};

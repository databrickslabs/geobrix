export type Theme = "dark" | "light";

export const THEME_KEY = "strata-theme";

interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

export function readTheme(storage?: StorageLike): Theme {
  try {
    const saved = (storage ?? window.localStorage).getItem(THEME_KEY);
    if (saved === "light" || saved === "dark") return saved;
  } catch (_e) {
    // Storage is blocked: keep the dark default.
  }
  return "dark";
}

export function applyTheme(theme: Theme, root: { setAttribute(k: string, v: string): void } = document.documentElement, storage?: StorageLike): void {
  root.setAttribute("data-theme", theme);
  try {
    (storage ?? window.localStorage).setItem(THEME_KEY, theme);
  } catch (_e) {
    // Storage is blocked: the theme lasts for this page only.
  }
}

export function otherTheme(theme: Theme): Theme {
  return theme === "dark" ? "light" : "dark";
}

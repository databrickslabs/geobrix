import type { IconName } from "./hoodCard";

// Small line pictures for the under-the-hood entries, drawn on a 24 px grid in the current colour.
const PATHS: Record<IconName, string> = {
  file: "M7 3h7l4 4v14H7z M14 3v4h4 M10 12h5 M10 16h5",
  table: "M4 5h16v14H4z M4 10h16 M4 15h16 M10 5v14",
  fanout: "M3 12h5 M8 12l8-6 M8 12h8 M8 12l8 6 M17 6h4 M17 12h4 M17 18h4",
  function: "M9 4c-3 0-3 2-3 4s-1 3-3 4c2 1 3 2 3 4s0 4 3 4 M15 4c3 0 3 2 3 4s1 3 3 4c-2 1-3 2-3 4s0 4-3 4",
  image: "M4 5h16v14H4z M4 16l5-5 4 4 3-3 4 4 M15 9.5h.01",
  mountain: "M2 19l7-12 4 7 3-4 6 9z",
  slope: "M3 19h18 M3 19L19 7 M10 19a7 7 0 0 0-2.4-5.3",
  sigma: "M18 5H6l7 7-7 7h12",
  bolt: "M13 3L5 14h6l-1 7 8-11h-6z",
  database: "M5 6c0-1.7 3.1-3 7-3s7 1.3 7 3-3.1 3-7 3-7-1.3-7-3z M5 6v12c0 1.7 3.1 3 7 3s7-1.3 7-3V6 M5 12c0 1.7 3.1 3 7 3s7-1.3 7-3",
  report: "M5 3h14v18H5z M9 17v-4 M12 17V8 M15 17v-6",
  layers: "M12 3l9 5-9 5-9-5z M3 13l9 5 9-5",
  stream: "M3 8c3 0 3 4 6 4s3-4 6-4 3 4 6 4 M3 16c3 0 3 4 6 4s3-4 6-4",
  chat: "M4 5h16v11H9l-5 4z M8 9h8 M8 12h5",
  polygon: "M12 3l8 6-3 11H7L4 9z",
  engines: "M4 4h7v7H4z M13 4h7v7h-7z M8.5 13h7v7h-7z",
};

/** A decorative picture: the headline beside it says what it is. */
export function HoodIcon({ name, size = 28 }: { name: IconName; size?: number }) {
  return (
    <svg className="hood-icon" viewBox="0 0 24 24" width={size} height={size} aria-hidden="true" focusable="false">
      <path d={PATHS[name]} fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

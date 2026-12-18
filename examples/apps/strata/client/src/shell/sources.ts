import type { DrawerSource } from "./types";

export interface SourceEntry {
  file: string;
  lang: string;
  code: string;
  /** The code highlighted at build time (highlight.js), as safe HTML: spans of hljs classes over escaped text. */
  html?: string;
  missing?: boolean;
  /** A SQL template shown as the deployed function reads, with the bundle's default names. */
  rendered?: boolean;
  /** The functions the code calls, derived from it at build time (scripts/extract_sources.mjs). */
  functions?: string[];
}

/** A function named in the drawer: which side of the line it is on and the docs page it links to. */
export interface FnChip {
  name: string;
  side: "geobrix" | "databricks";
  href: string;
}

export function sourceKey(d: Pick<DrawerSource, "file" | "start" | "end">): string {
  return `${d.file}::${d.start}::${d.end ?? ""}`;
}

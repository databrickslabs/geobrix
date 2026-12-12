import type { DrawerSource } from "./types";

export interface SourceEntry {
  file: string;
  lang: string;
  code: string;
  missing?: boolean;
  /** A SQL template shown as the deployed function reads, with the bundle's default names. */
  rendered?: boolean;
}

export function sourceKey(d: Pick<DrawerSource, "file" | "start" | "end">): string {
  return `${d.file}::${d.start}::${d.end ?? ""}`;
}

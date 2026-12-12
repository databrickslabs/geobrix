import type { DrawerSource } from "./types";

export interface SourceEntry {
  file: string;
  lang: string;
  code: string;
  missing?: boolean;
}

export function sourceKey(d: Pick<DrawerSource, "file" | "start" | "end">): string {
  return `${d.file}::${d.start}::${d.end ?? ""}`;
}

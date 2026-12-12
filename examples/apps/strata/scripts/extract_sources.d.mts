export interface DrawerRef {
  file: string;
  start: string;
  end?: string;
  lang: string;
}
export interface SourceEntry {
  file: string;
  lang: string;
  code: string;
  missing?: boolean;
  rendered?: boolean;
}
export function sourceKey(d: DrawerRef): string;
export function extractSnippet(text: string, start: string, end?: string, file?: string): string;
export function extractAll(
  acts: { id: string; steps: { id: string; kind: string; drawer?: DrawerRef[] }[] }[],
  opts: { root: string; readFile?: (path: string) => string; strict?: boolean },
): Record<string, SourceEntry>;
export const SQL_TOKENS: Record<string, string>;
export function renderSql(code: string, file?: string): string;

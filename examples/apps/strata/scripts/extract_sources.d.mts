export interface DrawerRef {
  file: string;
  start: string;
  end?: string;
  inclusive?: boolean;
  lang: string;
}
export interface SourceEntry {
  file: string;
  lang: string;
  code: string;
  missing?: boolean;
  rendered?: boolean;
  html?: string;
  /** The functions the shown code calls (with fnIndex). */
  functions?: string[];
}
export interface FnIndex {
  geobrix: Map<string, { href: string; anchor: string; file: string }>;
  product: Map<string, { href: string }>;
}
export function sourceKey(d: DrawerRef): string;
export function extractSnippet(text: string, start: string, end?: string, file?: string, inclusive?: boolean): string;
export function extractAll(
  acts: { id: string; steps: { id: string; kind: string; drawer?: DrawerRef[] }[] }[],
  opts: { root: string; readFile?: (path: string) => string; strict?: boolean; highlight?: (code: string, lang: string) => string | undefined; fnIndex?: FnIndex },
): Record<string, SourceEntry>;
export function loadFunctionIndex(o: { repoRoot: string; appDir: string }): FnIndex;
export function breadthOf(o: { repoRoot: string; readFile?: (path: string) => string }): { uc_functions: number; uc_raster: number; strata_functions: number; gbx_attached: number };
export function chipOf(name: string, index: FnIndex): { name: string; side: "geobrix" | "databricks"; href: string } | null;
export function functionsIn(code: string, lang: string, index: FnIndex): string[];
export const SQL_TOKENS: Record<string, string>;
export function renderSql(code: string, file?: string): string;
export function loadHighlighter(): Promise<(code: string, lang: string) => string | undefined>;

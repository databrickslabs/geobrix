// What the formats drawing shows of the registry, read from the recorded registry itself (fixtures/queries/registry.json) so no layer name,
// format, CRS or count is typed here: registryRows.test.ts holds the choice of layers and the scale below to that file.
import registry from "../../../fixtures/queries/registry.json";

export interface RegistryAsset {
  layer: string;
  format: string;
  source_crs: string;
  rows: number;
}

/** The layers the drawing shows, in the order of its file list, with the name the drawing gives each. */
export const SHOWN: { layer: string; label: string }[] = [
  { layer: "watersheds", label: "Watersheds" },
  { layer: "federal_land", label: "Federal land" },
  { layer: "wells_nm", label: "Wells, NM" },
  { layer: "wells_tx", label: "Wells, TX" },
  { layer: "pipelines", label: "Pipelines" },
  { layer: "roads", label: "Roads" },
];

/** Every asset the registry holds. */
export const ASSETS = registry as RegistryAsset[];

/** The shown layers, each as the registry holds it. A layer the registry lacks is an error, not a blank row. */
export function shownAssets(assets: RegistryAsset[] = ASSETS): (RegistryAsset & { label: string })[] {
  return SHOWN.map(({ layer, label }) => {
    const a = assets.find((x) => x.layer === layer);
    if (!a) throw new Error(`registry has no layer ${layer}`);
    return { ...a, label };
  });
}

/** Length of a bar for `rows`, 0 to `max` units, on a log scale from 1 row: a row count spans 65 to 142,721 here, so a linear bar would hide the small layers. */
export function logBar(rows: number, top: number, max: number): number {
  return rows <= 1 ? 0 : (max * Math.log10(rows)) / Math.log10(top);
}

/** A row count in at most four characters: 65, 994, 1.1k, 70k, 143k. */
export function compact(n: number): string {
  if (n < 1000) return String(n);
  if (n < 10_000) return `${(n / 1000).toFixed(1)}k`;
  return `${Math.round(n / 1000)}k`;
}

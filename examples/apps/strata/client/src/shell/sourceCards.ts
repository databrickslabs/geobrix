// The cards of the Sources step: where each dataset of the talk comes from (content/sources.yaml). Pure helpers; the panel and the registry read them.
import { datasetCards } from "../data";

/** One dataset: its plain name, who publishes it, the service Strata reads, what it is used for, its format and CRS as published, and its terms. */
export interface SourceCard {
  name: string;
  publisher: string;
  via: string;
  use: string;
  format: string;
  crs: string;
  licence: string;
  link: string;
  group: string;
  /** The steps it feeds (ids of acts.yaml). */
  steps: string[];
  /** The names the registry table calls it by (`assets.layer`), for a source the registry lists. */
  layers?: string[];
}

export interface SourceGroup {
  id: string;
  name: string;
}

export interface SourceCards {
  groups: SourceGroup[];
  sources: Record<string, SourceCard>;
}

/** A CRS as people say it: a custom WKT by its name, a table (which has none) as such, and a layer served in its own CRS as that. */
export function crsLabel(crs: string): string {
  if (crs === "none") return "no CRS";
  if (crs === "as served") return "CRS as served";
  return crs.replace(/^WKT:/, "");
}

/** The card of a registry layer (`assets.layer`), with its key; undefined for a layer no card names. */
export function cardForLayer(layer: string): { key: string; card: SourceCard } | undefined {
  for (const [key, card] of Object.entries(datasetCards.sources)) if ((card.layers ?? []).includes(layer)) return { key, card };
  return undefined;
}

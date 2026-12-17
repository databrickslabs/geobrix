// Two small stores between the dock and the map. `layerNeeds`: the Genie Agent asks for the layers a question names (when Ask is pressed) and an answer carries (when it comes);
// the map stage, which owns the legend's state, turns them on. `mapLayers`: the layers added with + Layers on the step in view, which the page reads to know what is on the map
// (the gauges are read only where they are drawn).

export interface LayerNeed {
  /** A new request has a new number. */
  n: number;
  /** The subjects a question names (keys of the subjects' word table). */
  tags: string[];
  /** Layers of the catalog an answer needs (the layer its ids belong to). */
  layers: string[];
}

class LayerNeedStore {
  private value: LayerNeed = { n: 0, tags: [], layers: [] };
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): LayerNeed => this.value;

  request(need: { tags?: readonly string[]; layers?: readonly string[] }): void {
    const tags = [...(need.tags ?? [])];
    const layers = [...(need.layers ?? [])];
    if (tags.length === 0 && layers.length === 0) return;
    this.value = { n: this.value.n + 1, tags, layers };
    this.listeners.forEach((l) => l());
  }
}

export const layerNeeds = new LayerNeedStore();

class MapLayersStore {
  private value: readonly string[] = [];
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): readonly string[] => this.value;

  set(added: readonly string[]): void {
    if (added.length === this.value.length && added.every((l, i) => l === this.value[i])) return;
    this.value = added;
    this.listeners.forEach((l) => l());
  }
}

export const mapLayers = new MapLayersStore();

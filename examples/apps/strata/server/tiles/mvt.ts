// Mapbox vector tiles are a protobuf message whose only repeated field is the layer (field 3), so two tiles that hold different layers
// are one tile when their bytes are put end to end. Reading the layer names needs no schema: a layer's first field is its name.

function varint(b: Uint8Array, at: number): { value: number; next: number } {
  let value = 0;
  let shift = 0;
  let i = at;
  for (;;) {
    if (i >= b.length) throw new Error("vector tile is cut short");
    const byte = b[i++];
    value += (byte & 0x7f) * 2 ** shift;
    if ((byte & 0x80) === 0) return { value, next: i };
    shift += 7;
    if (shift > 35) throw new Error("vector tile has a length that is too long");
  }
}

interface LayerSpan {
  name: string;
  start: number;
  end: number;
}

/** The layers of a tile, each with its name and where its bytes are. A field that is not a layer is skipped. */
export function layerSpans(tile: Uint8Array): LayerSpan[] {
  const out: LayerSpan[] = [];
  let i = 0;
  while (i < tile.length) {
    const key = varint(tile, i);
    const field = Math.floor(key.value / 8);
    const wire = key.value & 7;
    if (wire === 2) {
      const len = varint(tile, key.next);
      const end = len.next + len.value;
      if (end > tile.length) throw new Error("vector tile is cut short");
      if (field === 3) {
        // a layer's name is its field 1
        let j = len.next;
        let name = "";
        while (j < end) {
          const k = varint(tile, j);
          if ((k.value & 7) === 2) {
            const l = varint(tile, k.next);
            if (k.value >> 3 === 1) name = new TextDecoder().decode(tile.subarray(l.next, l.next + l.value));
            j = l.next + l.value;
          } else if ((k.value & 7) === 0) j = varint(tile, k.next).next;
          else if ((k.value & 7) === 5) j = k.next + 4;
          else if ((k.value & 7) === 1) j = k.next + 8;
          else throw new Error("vector tile has a field it cannot read");
        }
        out.push({ name, start: i, end });
      }
      i = end;
    } else if (wire === 0) i = varint(tile, key.next).next;
    else if (wire === 5) i = key.next + 4;
    else if (wire === 1) i = key.next + 8;
    else throw new Error("vector tile has a field it cannot read");
  }
  return out;
}

export function layerNames(tile: Uint8Array): string[] {
  return layerSpans(tile).map((l) => l.name);
}

/** The tile without the named layers. */
export function dropLayers(tile: Uint8Array, names: readonly string[]): Uint8Array {
  const gone = new Set(names);
  const parts = layerSpans(tile).filter((l) => !gone.has(l.name));
  return concat(parts.map((l) => tile.subarray(l.start, l.end)));
}

export function concat(parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let at = 0;
  for (const p of parts) {
    out.set(p, at);
    at += p.length;
  }
  return out;
}

/** The tile of `base` with the layers of `over` in place of any layer of the same name: what a source that makes some layers adds to the rest of a tile. */
export function overlayLayers(base: Uint8Array | null, over: Uint8Array): Uint8Array {
  const names = layerNames(over);
  return concat(base ? [dropLayers(base, names), over] : [over]);
}

/** The tile with only the named layers. */
export function keepLayers(tile: Uint8Array, names: readonly string[]): Uint8Array {
  const keep = new Set(names);
  return concat(layerSpans(tile).filter((l) => keep.has(l.name)).map((l) => tile.subarray(l.start, l.end)));
}

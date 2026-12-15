// The map's tile log, kept in the page: every tile a source asks for, when (in the order it asks), and when it landed, against what the map covered at that
// moment and at the end. The end-to-end check of the order tiles are read in and the audit script (scripts/tile_audit.ts) read the same log.
//
// `TILE_LOG` is a script for the page, run before the app (`context.addInitScript(TILE_LOG)`); `window.__tl` is the log. A tile is classified (against the camera of the moment it was
// asked for, and `finalClasses()` against the camera now):
//   view        a tile the map covers at its zoom (MapLibre's own covering tiles, so a tilted view is right too)
//   ring        a tile next to one of those at the same zoom
//   other-zoom  every other tile: a parent or child kept as a stand-in, the ancestors of the terrain
//   hidden      a tile of a source none of whose layers is drawn
export const TILE_LOG = `(() => {
  performance.setResourceTimingBufferSize(20000);
  const tl = { tiles: {}, lastChange: performance.now(), t0: null };
  window.__tl = tl;
  const shown = (m, id) => {
    const layers = m.getStyle().layers.filter((l) => l.source === id);
    return layers.some((l) => (l.layout?.visibility ?? "visible") !== "none" && (l.type !== "raster" || m.getPaintProperty(l.id, "raster-opacity") !== 0));
  };
  // What the map itself wants of a source in the view it has now: its covering tiles (right for a tilted view too, where the far tiles are of a lower zoom).
  const sigOf = (m) => \`\${m.getCenter().lng},\${m.getCenter().lat},\${m.getZoom()},\${m.getPitch()},\${m.getBearing()},\${m.getCanvas().width}\`;
  const cache = new Map();
  const wanted = (m, id) => {
    const sig = \`\${sigOf(m)}|\${id}\`;
    let w = cache.get(sig);
    if (!w) {
      if (cache.size > 200) cache.clear();
      const src = m.getSource(id);
      const set = new Set();
      for (const t of m.coveringTiles({ tileSize: src.tileSize ?? 512, minzoom: src.minzoom, maxzoom: src.maxzoom, roundZoom: src.roundZoom })) set.add(\`\${t.canonical.z}/\${t.canonical.x}/\${t.canonical.y}\`);
      w = set;
      cache.set(sig, w);
    }
    return w;
  };
  const classIn = (m, id, z, x, y) => {
    if (!shown(m, id)) return "hidden";
    const w = wanted(m, id);
    if (w.has(\`\${z}/\${x}/\${y}\`)) return "view";
    for (let dx = -1; dx <= 1; dx++) for (let dy = -1; dy <= 1; dy++) if (w.has(\`\${z}/\${x + dx}/\${y + dy}\`)) return "ring";
    return "other-zoom";
  };
  tl.finalClasses = () => {
    const m = window.__strataMap;
    const out = {};
    for (const [k, t] of Object.entries(tl.tiles)) out[k] = m.getSource(t.id) ? classIn(m, t.id, t.z, t.x, t.y) : "(source gone)";
    return out;
  };
  const keyOf = (e) => \`\${e.sourceId}|\${e.tile.tileID.canonical.z}/\${e.tile.tileID.canonical.x}/\${e.tile.tileID.canonical.y}\`;
  let hooked = null;
  // The map's own events: a tile is "started" the moment the map asks its source for it, in the order it asks, and "done" when it has loaded.
  const hook = (m) => {
    m.on("dataloading", (e) => {
      if (!e.tile || e.dataType !== "source" || e.sourceId === "basemap") return;
      // the sources that are read over the network: not a source of GeoJSON the map draws from memory
      if (!["vector", "raster", "raster-dem"].includes(m.getSource(e.sourceId)?.type)) return;
      const c = e.tile.tileID.canonical;
      tl.tiles[keyOf(e)] = { id: e.sourceId, z: c.z, x: c.x, y: c.y, s: performance.now(), e: null, cls: classIn(m, e.sourceId, c.z, c.x, c.y), zoom: m.getZoom(), pitch: m.getPitch() };
      tl.lastChange = performance.now();
    });
    const done = (e) => {
      if (!e.tile || e.sourceId === "basemap") return;
      const r = tl.tiles[keyOf(e)];
      if (r && r.e === null) {
        r.e = performance.now();
        tl.lastChange = r.e;
      }
    };
    m.on("data", done);
    m.on("error", done);
  };
  setInterval(() => {
    const m = window.__strataMap;
    if (m && m !== hooked) {
      hooked = m;
      hook(m);
    }
  }, 5);
  // the tiles the map still waits for, now
  tl.pending = () => {
    const m = window.__strataMap;
    const caches = m?.style?.tileManagers ?? m?.style?.sourceCaches ?? {};
    let n = 0;
    for (const [id, sc] of Object.entries(caches)) {
      if (id === "basemap" || !sc._inViewTiles) continue;
      for (const t of Object.values(sc._inViewTiles._tiles)) if (!["loaded", "errored"].includes(t.state)) n++;
    }
    return n;
  };
})();`;

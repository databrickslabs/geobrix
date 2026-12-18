import React from 'react';
import facts from './strata-facts.json';
import styles from './strata.module.css';

/** The serving engines' measured tile reads, from the app's own probe (fixtures/queries/tile_timings.json). */
export default function EngineTimings() {
  const rows = facts.engines;
  if (rows.length === 0) throw new Error('Strata: the facts file has no measured engine');
  const { tileset, zoom } = rows[0];
  return (
    <figure className={styles.figure} data-strata-engines>
      <table>
        <thead><tr><th>Read from</th><th>p50</th><th>p95</th><th>Tiles timed</th></tr></thead>
        <tbody>
          {rows.map((e) => (
            <tr key={e.source}>
              <td>{e.name}{e.preview ? ` (${e.preview})` : ''}</td>
              <td>{e.p50}</td>
              <td>{e.p95}</td>
              <td>{e.tiles.toLocaleString('en-US')}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <figcaption>
        The deployed app's own time to read one tile of the <code>{tileset}</code> tile set at zoom {zoom}, inside the workspace's region.
        Each engine is read with the fallback off, so a slow engine shows its own time, and warm-up reads that wake a cold engine are not counted.
        Tiles timed are the tiles the app read fresh, not from its tile cache; each engine run stopped at a fixed count, and the Volume run kept more.
        Measured {facts.enginesMeasured}.
      </figcaption>
    </figure>
  );
}

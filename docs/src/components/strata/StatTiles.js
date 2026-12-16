import React from 'react';
import facts from './strata-facts.json';
import { spellScale } from './lookup.mjs';
import styles from './strata.module.css';

const WORDS = ['No', 'One', 'Two', 'Three', 'Four', 'Five', 'Six', 'Seven', 'Eight'];

/** The numbers under the hero, every one read from strata-facts.json (the app's own fixtures). */
export default function StatTiles() {
  const { totals, telemetry, talk, engines } = facts;
  return (
    <ul className={styles.tiles} data-strata-tiles aria-label="Strata in numbers">
      <li className={styles.tile} data-strata-tile="data">
        <span className={styles.value}>{totals.size}</span>
        <span className={styles.label}>Data in play: {spellScale(totals.rows)}, {spellScale(totals.files)}</span>
      </li>
      <li className={styles.tile} data-strata-tile="telemetry">
        <span className={styles.value}>{spellScale(telemetry.rows)}</span>
        <span className={styles.label}>Gauge readings landed by Zerobus</span>
      </li>
      <li className={styles.tile} data-strata-tile="talk">
        <span className={styles.value}>{talk.topics} topics</span>
        <span className={styles.label}>{talk.steps} steps: {talk.critical} on the critical path, {talk.full} in full</span>
      </li>
      <li className={`${styles.tile} ${styles.tileWide}`} data-strata-tile="engines">
        <span className={styles.label}>{WORDS[engines.length]} ways to serve the map: the median (p50) time to read one tile, inside the workspace's region</span>
        <ul className={styles.engines}>
          {engines.map((e) => (
            <li key={e.source}>
              <span className={styles.value}>{e.p50}</span> {e.name}
              {e.preview ? <>{' '}<span className={styles.preview}>{e.preview}</span></> : null}
            </li>
          ))}
        </ul>
      </li>
    </ul>
  );
}

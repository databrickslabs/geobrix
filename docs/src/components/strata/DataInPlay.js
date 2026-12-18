import React from 'react';
import facts from './strata-facts.json';
import { spellScale } from './lookup.mjs';
import styles from './strata.module.css';

/** The data in play by asset class, from the scale tables the pipeline measures (scale_summary). */
export default function DataInPlay() {
  const { totals, dataInPlay } = facts;
  return (
    <figure className={styles.figure} data-strata-data>
      <table>
        <thead><tr><th>Asset class</th><th>Size</th><th>Data</th><th>Files</th></tr></thead>
        <tbody>
          {dataInPlay.map((r) => (
            <tr key={r.assetClass}><td>{r.label}</td><td>{r.size}</td><td>{spellScale(r.count)}</td><td>{spellScale(r.files)}</td></tr>
          ))}
          <tr><th scope="row">All</th><td>{totals.size}</td><td>{spellScale(totals.rows)}</td><td>{spellScale(totals.files)}</td></tr>
        </tbody>
      </table>
      <figcaption>Measured by the bundle's scale step on {totals.measured}.</figcaption>
    </figure>
  );
}

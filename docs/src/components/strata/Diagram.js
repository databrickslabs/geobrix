import React from 'react';
import ThemedImage from '@theme/ThemedImage';
import useBaseUrl from '@docusaurus/useBaseUrl';
import facts from './strata-facts.json';
import { diagramOf } from './lookup.mjs';
import styles from './strata.module.css';

/** A diagram exported from the app's own SVG, in the docs theme's colours. */
export default function Diagram({ name }) {
  const d = diagramOf(facts, name);
  const light = useBaseUrl(d.light);
  const dark = useBaseUrl(d.dark);
  return (
    <figure className={styles.figure} data-strata-diagram={name}>
      <ThemedImage className={styles.diagram} alt={d.alt} sources={{ light, dark }} />
    </figure>
  );
}

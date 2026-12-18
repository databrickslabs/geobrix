import React from 'react';
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import facts from './strata-facts.json';
import styles from './strata.module.css';

/** The opening view of the app, the page's pitch (children), and the two ways on: deploy it, or read the source. */
export default function StrataHero({ children }) {
  const src = useBaseUrl(facts.hero.image);
  return (
    <section className={styles.hero} data-strata-hero>
      <img className={styles.media} src={src} alt={facts.hero.alt} width={facts.hero.width} height={facts.hero.height} />
      <div className={styles.pitch}>{children}</div>
      <p className={styles.actions}>
        <Link className="button button--primary" to="/docs/examples/strata-app#deploy-it">Deploy it</Link>
        <Link className="button button--secondary" href="https://github.com/databrickslabs/geobrix/tree/main/examples/notebooks/strata">View on GitHub</Link>
      </p>
    </section>
  );
}

import React from 'react';
import Link from '@docusaurus/Link';
import facts from './strata-facts.json';
import { topicOf } from './lookup.mjs';
import styles from './strata.module.css';

const join = (xs, render) => xs.map((x, i) => <React.Fragment key={x.name}>{i ? ', ' : ''}{render(x)}</React.Fragment>);

/** The GeoBrix and product calls of a topic, as the app's drawer derives them, each linked to its page. */
export default function TopicCalls({ topic }) {
  const t = topicOf(facts, topic);
  const gbx = t.calls.filter((c) => c.side === 'geobrix');
  const product = t.calls.filter((c) => c.side === 'databricks');
  return (
    <div className={styles.calls} data-strata-calls={topic}>
      {gbx.length > 0 && <p><strong>GeoBrix:</strong> {join(gbx, (c) => <Link to={c.to}><code>{c.name}</code></Link>)}</p>}
      {product.length > 0 && <p><strong>Databricks SQL and Lakebase:</strong> {join(product, (c) => <a href={c.href}><code>{c.name}</code></a>)}</p>}
    </div>
  );
}

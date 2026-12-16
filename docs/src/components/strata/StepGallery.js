import React from 'react';
import useBaseUrl from '@docusaurus/useBaseUrl';
import facts from './strata-facts.json';
import { checkCards, clipOf, stepOf, topicOf } from './lookup.mjs';
import LoopVideo from './LoopVideo';
import styles from './strata.module.css';

/** One card per step label of a topic, in the app's order; the build fails on a missing, extra or misordered card. */
export function StepGallery({ topic, children }) {
  topicOf(facts, topic);
  const cards = React.Children.toArray(children).filter(React.isValidElement);
  checkCards(facts, topic, cards.map((c) => c.props.label));
  return (
    <ul className={styles.gallery} data-strata-gallery={topic}>
      {cards.map((c) => React.cloneElement(c, { topic, key: c.props.label }))}
    </ul>
  );
}

/**
 * A step: its screenshot (or its clip, when one is named), its label, and one sentence (children). `noImage` makes it a text card, for a
 * step whose picture the tab already shows at full width; the card is still one per label.
 */
export function StepCard({ topic, label, clip, noImage = false, children }) {
  const s = stepOf(facts, topic, label);
  const src = useBaseUrl(s.image);
  if (clip) {
    const c = clipOf(facts, clip);
    if (c.topic !== topic || c.label !== label) throw new Error(`Strata: clip "${clip}" is of ${c.topic} · ${c.label}, not ${topic} · ${label}`);
  }
  return (
    <li className={styles.card} data-strata-card={s.label}>
      {noImage ? null : clip ? <LoopVideo clip={clip} /> : <img src={src} alt={s.alt} width={s.width} height={s.height} loading="lazy" />}
      <p className={styles.cardLabel}>{s.label}</p>
      <div className={styles.cardText}>{children}</div>
    </li>
  );
}

/** One step's screenshot at full width, as a tab's lead visual when no clip tells the topic better. */
export function StepShot({ topic, label }) {
  const s = stepOf(facts, topic, label);
  const src = useBaseUrl(s.image);
  return (
    <figure className={styles.figure} data-strata-shot={s.label}>
      <img className={styles.media} src={src} alt={s.alt} width={s.width} height={s.height} loading="lazy" />
    </figure>
  );
}

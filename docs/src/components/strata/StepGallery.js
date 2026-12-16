import React from 'react';
import useBaseUrl, { useBaseUrlUtils } from '@docusaurus/useBaseUrl';
import facts from './strata-facts.json';
import { checkCards, clipOf, stepOf, topicOf } from './lookup.mjs';
import LoopVideo from './LoopVideo';
import { ZoomProvider, ZoomTrigger } from './Zoom';
import styles from './strata.module.css';

/** One card per step label of a topic, in the app's order; the build fails on a missing, extra or misordered card. */
export function StepGallery({ topic, children }) {
  topicOf(facts, topic);
  const { withBaseUrl } = useBaseUrlUtils();
  const cards = React.Children.toArray(children).filter(React.isValidElement);
  checkCards(facts, topic, cards.map((c) => c.props.label));
  // What the lightbox shows for each card: the card's own file, so a zoom adds no asset.
  const items = cards.map((c) => {
    const s = stepOf(facts, topic, c.props.label);
    if (!c.props.clip) return { label: s.label, alt: s.alt, width: s.width, height: s.height, src: withBaseUrl(s.image), clip: false };
    const v = clipOf(facts, c.props.clip);
    return { label: s.label, alt: v.alt, width: v.width, height: v.height, src: withBaseUrl(v.src), poster: withBaseUrl(v.poster), clip: true };
  });
  return (
    <ZoomProvider items={items}>
      <ul className={styles.gallery} data-strata-gallery={topic}>
        {cards.map((c) => React.cloneElement(c, { topic, key: c.props.label }))}
      </ul>
    </ZoomProvider>
  );
}

/**
 * A step: its screenshot (or its clip, when one is named), its label, and one sentence (children). Every card shows its own picture, even
 * when the tab's lead visual repeats it. The picture is a button: hover or focus previews it, a click opens it in the lightbox.
 */
export function StepCard({ topic, label, clip, children }) {
  const s = stepOf(facts, topic, label);
  const src = useBaseUrl(s.image);
  if (clip) {
    const c = clipOf(facts, clip);
    if (c.topic !== topic || c.label !== label) throw new Error(`Strata: clip "${clip}" is of ${c.topic} · ${c.label}, not ${topic} · ${label}`);
  }
  return (
    <li className={styles.card} data-strata-card={s.label}>
      <ZoomTrigger label={s.label}>
        {clip ? <LoopVideo clip={clip} /> : <img src={src} alt={s.alt} width={s.width} height={s.height} loading="lazy" />}
      </ZoomTrigger>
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

import React, { useEffect, useRef, useState } from 'react';
import useBaseUrl from '@docusaurus/useBaseUrl';
import facts from './strata-facts.json';
import { clipOf } from './lookup.mjs';
import styles from './strata.module.css';

/**
 * A muted, looping clip that plays while it is in view and pauses when it leaves, so the clips of hidden tabs cost nothing. With
 * prefers-reduced-motion it is the poster image only.
 */
export default function LoopVideo({ clip }) {
  const c = clipOf(facts, clip);
  const src = useBaseUrl(c.src);
  const poster = useBaseUrl(c.poster);
  const ref = useRef(null);
  const [still, setStill] = useState(false);
  useEffect(() => {
    const mq = window.matchMedia('(prefers-reduced-motion: reduce)');
    const apply = () => setStill(mq.matches);
    apply();
    mq.addEventListener('change', apply);
    return () => mq.removeEventListener('change', apply);
  }, []);
  useEffect(() => {
    const v = ref.current;
    if (!v || still) return undefined;
    v.muted = true;
    const io = new IntersectionObserver(([e]) => {
      if (e.isIntersecting) v.play().catch(() => {});
      else v.pause();
    }, { threshold: 0.25 });
    io.observe(v);
    return () => io.disconnect();
  }, [still]);
  return (
    <div data-strata-clip={c.id}>
      {still ? (
        <img className={styles.media} src={poster} alt={c.alt} width={c.width} height={c.height} loading="lazy" />
      ) : (
        <video ref={ref} className={styles.media} muted loop playsInline preload="none" poster={poster} aria-label={c.alt} width={c.width} height={c.height}>
          <source src={src} type="video/webm" />
        </video>
      )}
    </div>
  );
}

import React, { createContext, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import styles from './strata.module.css';
import { lightboxFit, previewPlace, previewSize, stepIndex, worthPreview } from './zoomGeometry.mjs';

const ZoomContext = createContext(null);

/** How long a pointer rests on a picture before its preview opens, so a sweep of the mouse across the grid opens none. */
const HOVER_DELAY_MS = 120;

function useReducedMotion() {
  const [still, setStill] = useState(false);
  useEffect(() => {
    const mq = window.matchMedia('(prefers-reduced-motion: reduce)');
    const apply = () => setStill(mq.matches);
    apply();
    mq.addEventListener('change', apply);
    return () => mq.removeEventListener('change', apply);
  }, []);
  return still;
}

/** One picture or clip at a given box. A clip plays muted and looping; with reduced motion it is its poster only, as on the cards. */
function ZoomMedia({ item, still, alt, style }) {
  const ref = useRef(null);
  useEffect(() => {
    const v = ref.current;
    if (!v || !v.play) return;
    v.muted = true;
    v.play().catch(() => {});
  }, [item]);
  if (item.clip && !still) {
    return (
      <video key={item.src} ref={ref} className={styles.zoomMedia} style={style} muted loop autoPlay playsInline poster={item.poster} aria-label={alt ? item.alt : undefined} aria-hidden={alt ? undefined : true} width={item.width} height={item.height}>
        <source src={item.src} type="video/webm" />
      </video>
    );
  }
  return <img key={item.src} className={styles.zoomMedia} style={style} src={item.clip ? item.poster : item.src} alt={alt ? item.alt : ''} width={item.width} height={item.height} />;
}

/** The hover and focus preview: the card's picture at half the content width, over the card, outside the grid so nothing reflows. */
function Preview({ item, el, still, onDismiss }) {
  const [tick, setTick] = useState(0);
  const box = useMemo(() => {
    const media = el.querySelector('img, video');
    if (!media) return null;
    const a = media.getBoundingClientRect();
    if (a.bottom < 0 || a.top > window.innerHeight) return null;
    const column = el.closest('.container') || el.closest('ul');
    const viewport = { width: document.documentElement.clientWidth, height: window.innerHeight };
    const size = previewSize({ contentWidth: column.getBoundingClientRect().width, aspect: item.width / item.height, viewport });
    if (!worthPreview({ previewWidth: size.width, anchorWidth: a.width })) return null;
    return { ...previewPlace({ anchor: a, size, viewport }), ...size, from: a.width / size.width };
  }, [el, item, tick]);
  useEffect(() => {
    // The preview follows its card when the page scrolls or resizes, and goes when the card leaves the viewport.
    let frame = 0;
    const follow = () => { cancelAnimationFrame(frame); frame = requestAnimationFrame(() => setTick((n) => n + 1)); };
    const key = (e) => e.key === 'Escape' && onDismiss();
    window.addEventListener('scroll', follow, { passive: true, capture: true });
    window.addEventListener('resize', follow);
    document.addEventListener('keydown', key);
    return () => {
      cancelAnimationFrame(frame);
      window.removeEventListener('scroll', follow, { capture: true });
      window.removeEventListener('resize', follow);
      document.removeEventListener('keydown', key);
    };
  }, [onDismiss]);
  if (!box) return null;
  const style = { left: box.left, top: box.top, width: box.width, height: box.height, '--strata-zoom-from': box.from };
  return createPortal(
    <div className={styles.zoomPreview} data-strata-preview style={style} aria-hidden="true">
      <ZoomMedia item={item} still={still} alt={false} />
    </div>,
    document.body,
  );
}

/** The click-open lightbox: the media at its own size, never larger, within the viewport; a modal dialog captioned with the card's label. */
function Lightbox({ items, index, still, onClose, onStep }) {
  const item = items[index];
  const dialog = useRef(null);
  const stage = useRef(null);
  const [fit, setFit] = useState(null);
  const capId = 'strata-lightbox-caption';

  // The page behind is inert and does not scroll while the dialog is open; both are undone on close.
  useLayoutEffect(() => {
    const root = document.getElementById('__docusaurus');
    const gutter = window.innerWidth - document.documentElement.clientWidth;
    const { overflow, paddingRight } = document.body.style;
    root?.setAttribute('inert', '');
    document.body.style.overflow = 'hidden';
    if (gutter > 0) document.body.style.paddingRight = `${gutter}px`;
    dialog.current.querySelector('[data-strata-lightbox-close]').focus();
    return () => {
      root?.removeAttribute('inert');
      document.body.style.overflow = overflow;
      document.body.style.paddingRight = paddingRight;
    };
  }, []);

  useLayoutEffect(() => {
    const measure = () => {
      const r = stage.current.getBoundingClientRect();
      setFit(lightboxFit({ natural: { width: item.width, height: item.height }, stage: { width: r.width, height: r.height } }));
    };
    measure();
    const ro = new ResizeObserver(measure);
    ro.observe(stage.current);
    return () => ro.disconnect();
  }, [item]);

  useEffect(() => {
    const onKey = (e) => {
      if (e.key === 'Escape') { e.preventDefault(); onClose(); return; }
      if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
        const next = stepIndex(index, e.key === 'ArrowRight' ? 1 : -1, items.length);
        if (next !== null) { e.preventDefault(); onStep(next); }
        return;
      }
      if (e.key !== 'Tab') return;
      const focusable = [...dialog.current.querySelectorAll('button')];
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      const active = document.activeElement;
      if (!dialog.current.contains(active)) { e.preventDefault(); first.focus(); }
      else if (e.shiftKey && active === first) { e.preventDefault(); last.focus(); }
      else if (!e.shiftKey && active === last) { e.preventDefault(); first.focus(); }
    };
    document.addEventListener('keydown', onKey);
    return () => document.removeEventListener('keydown', onKey);
  }, [index, items.length, onClose, onStep]);

  const backdrop = (e) => e.target === e.currentTarget && onClose();
  const style = fit ? { width: fit.width, height: fit.height } : { visibility: 'hidden' };
  const ends = { prev: stepIndex(index, -1, items.length) === null, next: stepIndex(index, 1, items.length) === null };
  return createPortal(
    <div ref={dialog} className={styles.lightbox} data-strata-lightbox role="dialog" aria-modal="true" aria-labelledby={capId} tabIndex={-1} onClick={backdrop}>
      <button type="button" className={`${styles.lightboxButton} ${styles.lightboxClose}`} data-strata-lightbox-close aria-label="Close" onClick={onClose}>
        <svg viewBox="0 0 24 24" width="22" height="22" aria-hidden="true" focusable="false"><path d="M5 5l14 14M19 5L5 19" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" /></svg>
      </button>
      <div ref={stage} className={styles.lightboxStage} data-strata-lightbox-stage onClick={backdrop}>
        <ZoomMedia item={item} still={still} alt style={style} />
      </div>
      <div className={styles.lightboxBar} onClick={backdrop}>
        <button type="button" className={styles.lightboxButton} aria-label="Previous" aria-disabled={ends.prev} onClick={() => !ends.prev && onStep(index - 1)}>
          <svg viewBox="0 0 24 24" width="22" height="22" aria-hidden="true" focusable="false"><path d="M15 5l-7 7 7 7" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" /></svg>
        </button>
        <p className={styles.lightboxCaption}>
          <span id={capId} data-strata-lightbox-caption>{item.label}</span>
          <span className={styles.lightboxCount}> {index + 1} of {items.length}</span>
        </p>
        <button type="button" className={styles.lightboxButton} aria-label="Next" aria-disabled={ends.next} onClick={() => !ends.next && onStep(index + 1)}>
          <svg viewBox="0 0 24 24" width="22" height="22" aria-hidden="true" focusable="false"><path d="M9 5l7 7-7 7" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" /></svg>
        </button>
      </div>
    </div>,
    document.body,
  );
}

/**
 * Holds one gallery's zoom: which card's preview shows, which card the lightbox is on, and the buttons that open them. The lightbox
 * steps through `items`, the gallery's cards in order.
 */
export function ZoomProvider({ items, children }) {
  const still = useReducedMotion();
  const triggers = useRef(new Map());
  const timer = useRef(null);
  const refocusing = useRef(false);
  const returnTo = useRef(null);
  const [preview, setPreview] = useState(null);
  const [openAt, setOpenAt] = useState(null);

  const cancel = useCallback(() => { clearTimeout(timer.current); timer.current = null; }, []);
  const hide = useCallback(() => { cancel(); setPreview(null); }, [cancel]);
  const show = useCallback((label, delay) => {
    cancel();
    const go = () => { const el = triggers.current.get(label); if (el) setPreview({ label, el }); };
    if (delay) timer.current = setTimeout(go, delay);
    else go();
  }, [cancel]);
  const open = useCallback((label) => {
    hide();
    returnTo.current = label;
    setOpenAt(items.findIndex((i) => i.label === label));
  }, [hide, items]);
  const step = useCallback((i) => { returnTo.current = items[i].label; setOpenAt(i); }, [items]);
  const close = useCallback(() => setOpenAt(null), []);
  const register = useCallback((label, el) => { if (el) triggers.current.set(label, el); else triggers.current.delete(label); }, []);

  // When the lightbox closes, focus goes back to the card it was on, without reopening that card's preview.
  useLayoutEffect(() => {
    if (openAt !== null || returnTo.current === null) return;
    const el = triggers.current.get(returnTo.current);
    returnTo.current = null;
    if (!el) return;
    refocusing.current = true;
    el.focus();
    refocusing.current = false;
  }, [openAt]);
  useEffect(() => cancel, [cancel]);

  const api = useMemo(() => ({ show, hide, open, register, refocusing }), [show, hide, open, register]);
  const previewItem = preview && items.find((i) => i.label === preview.label);
  return (
    <ZoomContext.Provider value={api}>
      {children}
      {previewItem && openAt === null ? <Preview item={previewItem} el={preview.el} still={still} onDismiss={hide} /> : null}
      {openAt !== null ? <Lightbox items={items} index={openAt} still={still} onClose={close} onStep={step} /> : null}
    </ZoomContext.Provider>
  );
}

/** A card's picture or clip as a button: hover or keyboard focus previews it, a click or tap opens it in the lightbox. */
export function ZoomTrigger({ label, children }) {
  const z = useContext(ZoomContext);
  const ref = useRef(null);
  useEffect(() => {
    if (!z) return undefined;
    z.register(label, ref.current);
    return () => z.register(label, null);
  }, [z, label]);
  if (!z) return children;
  return (
    <button
      ref={ref}
      type="button"
      className={styles.zoom}
      data-strata-zoom
      aria-label={`Enlarge ${label}`}
      aria-haspopup="dialog"
      onPointerEnter={(e) => e.pointerType !== 'touch' && z.show(label, HOVER_DELAY_MS)}
      onPointerLeave={z.hide}
      onFocus={(e) => !z.refocusing.current && e.currentTarget.matches(':focus-visible') && z.show(label, 0)}
      onBlur={z.hide}
      onClick={() => z.open(label)}
    >
      {children}
    </button>
  );
}

import {sidebarScrollTarget} from './sidebarPlacement.mjs';

/**
 * Keep the left docs sidebar on the page you are reading.
 *
 * The sidebar is a long list that scrolls on its own (the `nav.menu` inside `.theme-doc-sidebar-container`), and it stays
 * mounted while you move between pages. Docusaurus opens the active page's category but never scrolls the list, so a link
 * to a page far down (or back up) left its entry out of sight. After each route change this module waits for the new page's
 * entry to settle (a collapsed category opens with a short animation), and, only if the entry is outside the sidebar's
 * visible area, scrolls the sidebar (never the window) to put it about a third of the way down. Motion is smooth unless
 * the reader prefers reduced motion. The mobile drawer needs nothing: it opens on the active entry's category and has
 * no scroll container of its own to keep in step.
 *
 * It runs on the first load as well: Docusaurus does not scroll the list for a page opened directly.
 */

const NAV = '.theme-doc-sidebar-container nav.menu';
// the page's own entry; the category links above it are also marked active, so aria-current picks the leaf
const ACTIVE = '.theme-doc-sidebar-container a.menu__link--active[aria-current="page"]';
const SETTLE_FRAMES = 6; // the entry must hold still this many frames (~100 ms) before it is measured
const GIVE_UP_MS = 1500;

let run = 0; // a newer route change cancels an older wait

function samePath(href, pathname) {
  if (!href) return false;
  const norm = (p) => (p.length > 1 ? p.replace(/\/+$/, '') : p);
  try {
    return norm(new URL(href, window.location.origin).pathname) === norm(pathname);
  } catch (e) {
    return false;
  }
}

function follow(nav, active) {
  const a = active.getBoundingClientRect();
  const n = nav.getBoundingClientRect();
  const target = sidebarScrollTarget({
    item: {top: a.top, bottom: a.bottom},
    box: {top: n.top, bottom: n.bottom},
    scrollTop: nav.scrollTop,
    scrollHeight: nav.scrollHeight,
    clientHeight: nav.clientHeight,
  });
  if (target === null) return;
  const reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  // scrolls the sidebar's own box; scrollIntoView would move the window as well
  nav.scrollTo({top: target, behavior: reduced ? 'auto' : 'smooth'});
}

function waitAndFollow(pathname) {
  const mine = ++run;
  const started = Date.now();
  let lastTop = null;
  let still = 0;
  const tick = () => {
    if (mine !== run) return;
    const nav = document.querySelector(NAV);
    const active = document.querySelector(ACTIVE);
    const ready = nav && active && samePath(active.getAttribute('href'), pathname);
    if (ready) {
      const top = Math.round(active.getBoundingClientRect().top);
      still = top === lastTop ? still + 1 : 0;
      lastTop = top;
      if (still >= SETTLE_FRAMES) {
        follow(nav, active);
        return;
      }
    }
    if (Date.now() - started < GIVE_UP_MS) window.requestAnimationFrame(tick);
    else if (ready) follow(nav, active);
  };
  // after the paint: the new page and its sidebar state are rendered by then
  window.requestAnimationFrame(() => window.requestAnimationFrame(tick));
}

export function onRouteDidUpdate({location, previousLocation}) {
  if (typeof window === 'undefined') return;
  // a hash change on the same page leaves the sidebar's entry where it was
  if (previousLocation && previousLocation.pathname === location.pathname) return;
  waitAndFollow(location.pathname);
}

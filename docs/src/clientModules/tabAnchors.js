/**
 * Make anchors inside an inactive tab reachable.
 *
 * Docusaurus renders the content of an inactive <TabItem> with the `hidden` attribute, while the right-hand table of
 * contents lists every heading on the page. A click on a heading of another tab (or a direct link to one) asks the
 * browser to scroll to an element that is not displayed, so nothing happens. This module:
 *
 * - on a click of a same-page `#anchor` link whose target sits in a hidden tab panel, selects that tab (and the tabs of
 *   any enclosing panels), then scrolls to the target. A tab with `queryString` updates `?<key>=` as it would on a
 *   tab click, so the URL stays shareable.
 * - on a load or a route change with such a hash, does the same (the hash wins over the `?<key>=` tab choice).
 * - marks the table-of-contents entries of inactive tabs (`gbx-toc-other-tab`, title "Opens the <label> tab"), and
 *   refreshes the marks after every tab change.
 *
 * It relies only on the ARIA roles Docusaurus renders: a `.tabs-container` holding `[role="tablist"] > [role="tab"]`
 * and, in the same order, `[role="tabpanel"]` elements.
 */

const OTHER_TAB_CLASS = 'gbx-toc-other-tab';

function panelsAndTabs(container) {
  const tablist = container.querySelector(':scope > [role="tablist"]');
  if (!tablist) return null;
  const tabs = Array.from(tablist.querySelectorAll(':scope > [role="tab"]'));
  const panels = Array.from(container.querySelectorAll('[role="tabpanel"]')).filter(
    (p) => p.closest('.tabs-container') === container,
  );
  return {tabs, panels};
}

/** The hidden tab panels around `el`, outermost first. */
function hiddenPanelsAround(el) {
  const chain = [];
  let panel = el.closest('[role="tabpanel"]');
  while (panel) {
    if (panel.hasAttribute('hidden')) chain.push(panel);
    const parent = panel.parentElement;
    panel = parent ? parent.closest('[role="tabpanel"]') : null;
  }
  return chain.reverse();
}

function tabFor(panel) {
  const container = panel.closest('.tabs-container');
  if (!container) return null;
  const pt = panelsAndTabs(container);
  if (!pt) return null;
  const i = pt.panels.indexOf(panel);
  return i >= 0 ? pt.tabs[i] || null : null;
}

function targetOf(hash) {
  if (!hash || hash.length < 2) return null;
  try {
    return document.getElementById(decodeURIComponent(hash.slice(1)));
  } catch (e) {
    return null;
  }
}

/** Select every tab that hides `el`; true when anything was selected. */
function reveal(el) {
  const hidden = hiddenPanelsAround(el);
  if (!hidden.length) return false;
  hidden.forEach((panel) => {
    const tab = tabFor(panel);
    if (tab) tab.click();
  });
  return true;
}

function scrollTo(id) {
  const go = () => {
    const el = document.getElementById(id);
    if (el) el.scrollIntoView();
  };
  // after React re-renders the newly selected panel, and once more after late layout
  window.requestAnimationFrame(() => {
    go();
    window.setTimeout(go, 150);
  });
}

function markTocEntries() {
  document.querySelectorAll('.table-of-contents a[href^="#"]').forEach((a) => {
    const el = targetOf(a.getAttribute('href'));
    const hidden = el ? hiddenPanelsAround(el) : [];
    if (hidden.length) {
      const tab = tabFor(hidden[hidden.length - 1]);
      a.classList.add(OTHER_TAB_CLASS);
      a.title = tab ? `Opens the ${tab.textContent.trim()} tab` : 'Opens another tab';
    } else if (a.classList.contains(OTHER_TAB_CLASS)) {
      a.classList.remove(OTHER_TAB_CLASS);
      a.removeAttribute('title');
    }
  });
}

function scheduleMarks() {
  window.requestAnimationFrame(() => window.setTimeout(markTocEntries, 50));
}

function keepHash(id) {
  // a queryString tab click rewrites the URL; keep the hash on it
  if (window.location.hash !== `#${id}`) {
    window.history.replaceState(window.history.state, '', `${window.location.pathname}${window.location.search}#${id}`);
  }
}

/**
 * On a load or a route change: the tabs apply their `?<key>=` choice while the page hydrates, which can re-select the
 * tab this module just opened. So retry for a short while until the target is visible (bounded: about 2.5 s).
 */
function revealCurrentHash() {
  const hash = window.location.hash;
  let tries = 0;
  let needScroll = false;
  const attempt = () => {
    const el = targetOf(hash);
    if (el && hiddenPanelsAround(el).length) {
      // hidden (again): open its tab; scroll once it shows
      needScroll = reveal(el) || needScroll;
    } else if (el && needScroll) {
      keepHash(el.id);
      scrollTo(el.id);
      scheduleMarks();
      needScroll = false;
    }
    tries += 1;
    if (tries < 16) window.setTimeout(attempt, 150);
    else scheduleMarks();
  };
  attempt();
  scheduleMarks();
}

if (typeof window !== 'undefined' && typeof document !== 'undefined') {
  document.addEventListener(
    'click',
    (event) => {
      if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) {
        return;
      }
      const tab = event.target.closest('[role="tab"]');
      if (tab) {
        scheduleMarks();
        return;
      }
      const a = event.target.closest('a[href*="#"]');
      if (!a) return;
      const url = new URL(a.href, window.location.href);
      if (url.pathname !== window.location.pathname || !url.hash) return;
      const el = targetOf(url.hash);
      if (!el || !hiddenPanelsAround(el).length) return;
      event.preventDefault();
      reveal(el);
      const id = el.id;
      window.setTimeout(() => {
        window.history.pushState(window.history.state, '', `${window.location.pathname}${window.location.search}#${id}`);
        scrollTo(id);
        scheduleMarks();
      }, 0);
    },
    true,
  );

  if (document.readyState === 'complete') {
    revealCurrentHash();
  } else {
    window.addEventListener('load', revealCurrentHash, {once: true});
  }
}

export function onRouteDidUpdate() {
  if (typeof window === 'undefined') return;
  revealCurrentHash();
}

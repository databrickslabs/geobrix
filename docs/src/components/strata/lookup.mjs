// Lookups into strata-facts.json for the Strata docs components. Each throws with the names it knows, so a page that names a topic,
// a step label, a clip, a diagram or a fact the app does not have fails the docs build instead of rendering a gap.
const names = (xs, key) => xs.map((x) => JSON.stringify(x[key])).join(', ');

export function topicOf(facts, slug) {
  const t = facts.topics.find((x) => x.slug === slug);
  if (!t) throw new Error(`Strata: no topic "${slug}"; the topics are ${names(facts.topics, 'slug')}`);
  return t;
}

export function stepOf(facts, topicSlug, label) {
  const t = topicOf(facts, topicSlug);
  const s = t.steps.find((x) => x.label === label);
  if (!s) throw new Error(`Strata: no step "${label}" in ${t.title}; its labels are ${names(t.steps, 'label')}`);
  return s;
}

export function clipOf(facts, id) {
  const c = facts.clips.find((x) => x.id === id);
  if (!c) throw new Error(`Strata: no clip "${id}"; the clips are ${names(facts.clips, 'id')}`);
  return c;
}

export function diagramOf(facts, name) {
  const d = facts.diagrams.find((x) => x.name === name);
  if (!d) throw new Error(`Strata: no diagram "${name}"; the diagrams are ${names(facts.diagrams, 'name')}`);
  return d;
}

/** A single number or text of the facts file, by dotted path (`breadth.ucRaster`), so prose never types one. */
export function factOf(facts, path) {
  let at = facts;
  let where = 'the facts';
  for (const key of path.split('.')) {
    if (at === null || typeof at !== 'object' || Array.isArray(at) || !(key in at)) {
      const known = at !== null && typeof at === 'object' && !Array.isArray(at) ? Object.keys(at).map((k) => JSON.stringify(k)).join(', ') : '';
      throw new Error(`Strata: no fact "${path}"; ${where} ${where === 'the facts' ? 'are' : 'has'} ${known}`);
    }
    at = at[key];
    where = key;
  }
  if (at !== null && typeof at === 'object') throw new Error(`Strata: "${path}" is not a single value`);
  return at;
}

/** A gallery's cards are the topic's labels, every one, in the app's order. */
export function checkCards(facts, topicSlug, labels) {
  const want = topicOf(facts, topicSlug).steps.map((s) => s.label);
  if (labels.length !== want.length || labels.some((l, i) => l !== want[i])) {
    throw new Error(`Strata: the ${topicSlug} gallery has cards ${JSON.stringify(labels)}; the app's labels are ${JSON.stringify(want)}, in that order`);
  }
}

/** The tabs are the topics, every one, in the app's order, each with the topic's title. */
export function checkTabs(facts, tabs) {
  const want = facts.topics.map((t) => ({ value: t.slug, label: t.title }));
  const ok = tabs.length === want.length && tabs.every((t, i) => t.value === want[i].value && t.label === want[i].label);
  if (!ok) throw new Error(`Strata: the tabs are ${JSON.stringify(tabs)}; the topics are ${JSON.stringify(want)}`);
}

/** A count the app shows with a scale letter ("76.1 M rows"), spelled out for the docs ("76.1 million rows"), where B or M could read as bytes. */
export function spellScale(text) {
  const words = { K: 'thousand', M: 'million', B: 'billion', T: 'trillion' };
  return String(text).replace(/(\d) ([KMBT])(?![A-Za-z])/g, (_, d, u) => `${d} ${words[u]}`);
}

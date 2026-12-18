// The lookups the Strata docs components make into strata-facts.json: a name the app does not have fails the docs build with the names it knows.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { checkCards, checkTabs, clipOf, diagramOf, factOf, spellScale, stepOf, topicOf } from '../../src/components/strata/lookup.mjs';

const facts = JSON.parse(readFileSync(new URL('../../src/components/strata/strata-facts.json', import.meta.url), 'utf8'));

test('a topic is found by its slug, and an unknown one names the topics', () => {
  assert.equal(topicOf(facts, 'raster').title, 'Raster');
  assert.throws(() => topicOf(facts, 'rasters'), /no topic "rasters"; the topics are .*"raster"/);
});

test('a step is found by its label in its topic, and an unknown one names the labels', () => {
  assert.equal(stepOf(facts, 'raster', '3D terrain').slug, '3d-terrain');
  assert.throws(() => stepOf(facts, 'raster', '3d Terrain'), /no step "3d Terrain" in Raster; its labels are .*"3D terrain"/);
});

test('a gallery holds every label of its topic, in the app order', () => {
  const labels = topicOf(facts, 'telemetry').steps.map((s) => s.label);
  assert.doesNotThrow(() => checkCards(facts, 'telemetry', labels));
  assert.throws(() => checkCards(facts, 'telemetry', labels.slice(1)), /telemetry gallery/);
  assert.throws(() => checkCards(facts, 'telemetry', [...labels].reverse()), /in that order/);
});

test('the tabs are the topics, with their titles, in order', () => {
  const tabs = facts.topics.map((t) => ({ value: t.slug, label: t.title }));
  assert.doesNotThrow(() => checkTabs(facts, tabs));
  assert.throws(() => checkTabs(facts, tabs.slice(0, -1)), /the topics are/);
  assert.throws(() => checkTabs(facts, tabs.map((t, i) => (i === 4 ? { ...t, label: 'Three engines' } : t))), /Three engines/);
});

test('clips and diagrams are found by name, and an unknown one names the known ones', () => {
  assert.equal(clipOf(facts, 'change').label, 'Change');
  assert.throws(() => clipOf(facts, 'genie'), /no clip "genie"; the clips are .*"replay"/);
  assert.equal(diagramOf(facts, 'pipeline').name, 'pipeline');
  assert.throws(() => diagramOf(facts, 'lods'), /no diagram "lods"/);
});

test('a fact is read by its path, and an unknown path names what is there', () => {
  assert.equal(factOf(facts, 'talk.steps'), facts.talk.steps);
  assert.equal(factOf(facts, 'breadth.ucFunctions'), facts.breadth.ucFunctions);
  assert.throws(() => factOf(facts, 'breadth.ucFunction'), /no fact "breadth.ucFunction"; breadth has .*"ucFunctions"/);
  assert.throws(() => factOf(facts, 'nothing.here'), /no fact "nothing.here"; the facts are .*"talk"/);
  assert.throws(() => factOf(facts, 'topics'), /"topics" is not a single value/);
});

test('a scale letter becomes a word, so B and M cannot read as bytes', () => {
  assert.equal(spellScale('180.3 B pixels'), '180.3 billion pixels');
  assert.equal(spellScale('76.1 M rows'), '76.1 million rows');
  assert.equal(spellScale('29.1 M'), '29.1 million');
  assert.equal(spellScale('24.8 K files'), '24.8 thousand files');
  assert.equal(spellScale('236 GB'), '236 GB');
  assert.equal(spellScale('3,540 rows'), '3,540 rows');
  assert.equal(spellScale('863 files'), '863 files');
});

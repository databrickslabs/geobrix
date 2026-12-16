import React from 'react';
import facts from './strata-facts.json';
import { factOf } from './lookup.mjs';

/** One number or text of strata-facts.json inside a sentence, by dotted path, so prose never types it (`<Fact of="breadth.ucRaster" />`). */
export default function Fact({ of }) {
  return <>{String(factOf(facts, of))}</>;
}

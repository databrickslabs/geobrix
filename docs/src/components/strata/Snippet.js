import React from 'react';
import CodeBlock from '@theme/CodeBlock';
import { extractSnippet } from '../../../../examples/apps/strata/scripts/snippet.mjs';
import styles from './strata.module.css';

const REPO = 'https://github.com/databrickslabs/geobrix/blob/main/';

/**
 * A slice of a real file of the example, cut at build time by the same rule as the app's drawer: between two markers (start, end), or
 * a start line and the block under it. `code` is the file's text (a raw-loader import). A marker that moved fails the docs build.
 */
export default function Snippet({ code, file, start, end, inclusive = false, lang, title }) {
  const text = extractSnippet(code, start, end, file, inclusive);
  if (/\{\{\w+\}\}/.test(text)) throw new Error(`Strata: the excerpt of ${file} at "${start}" is a SQL template; show another`);
  return (
    <figure className={styles.snippet}>
      <CodeBlock language={lang} title={title}>{text}</CodeBlock>
      <figcaption><a href={REPO + file}>{file}</a></figcaption>
    </figure>
  );
}

// Remark plugin: make the full SQL name of a function find its reference section in search.
//
// The API reference titles each function with its short name (`### rst_clip`), while readers
// search by the SQL name (`gbx_rst_clip`) or type the words (`rst clip`). The local search index
// treats every underscore name as one token, so neither form reaches the heading.
//
// For each reference heading whose text is a function's short name, this appends an invisible
// span (`hidden`) holding the SQL name and the spaced name. The span is read by the search
// indexer only: it is not shown, not read aloud, and it does not change the heading's id,
// the table of contents or any link. Runs after Docusaurus's own heading and TOC plugins.
//
// The function list comes from the manifest, so a new function is covered without an edit here.
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const MANIFEST = path.resolve(
  here,
  '../../../python/geobrix/src/databricks/labs/gbx/manifest/functions.json',
);

let shortNames = null;

function loadShortNames() {
  if (shortNames === null) {
    const manifest = JSON.parse(fs.readFileSync(MANIFEST, 'utf8'));
    shortNames = new Set(
      manifest.functions.map((f) => f.sql_name).filter((n) => n.startsWith('gbx_')).map((n) => n.slice(4)),
    );
  }
  return shortNames;
}

function plainText(node) {
  if (typeof node.value === 'string') return node.value;
  return (node.children || []).map(plainText).join('');
}

function walk(node, fn) {
  fn(node);
  (node.children || []).forEach((child) => walk(child, fn));
}

export default function remarkSearchFunctionNames() {
  const names = loadShortNames();
  return (tree, file) => {
    // Only the API reference carries one section per function.
    if (!/[\\/]docs[\\/]api[\\/]/.test(file.path || '')) return;
    walk(tree, (node) => {
      if (node.type !== 'heading') return;
      const text = plainText(node).trim();
      if (!names.has(text)) return;
      node.children.push({
        type: 'mdxJsxTextElement',
        name: 'span',
        attributes: [{type: 'mdxJsxAttribute', name: 'hidden', value: null}],
        children: [{type: 'text', value: ` gbx_${text} ${text.replace(/_/g, ' ')}`}],
      });
    });
  };
}

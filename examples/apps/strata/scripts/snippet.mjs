// The slice of a file that a drawer of the app, and a code excerpt of the docs, shows: the lines between two markers, or a line and the
// block indented under it. One function for both, with no imports, so the docs can bundle it for the browser.

function indentOf(line) {
  return line.length - line.trimStart().length;
}

function dedent(lines) {
  const body = lines.filter((l) => l.trim() !== "");
  const n = body.length ? Math.min(...body.map(indentOf)) : 0;
  return lines.map((l) => l.slice(Math.min(n, indentOf(l)))).join("\n");
}

function bracketDelta(line) {
  let d = 0;
  for (const ch of line) {
    if ("([{".includes(ch)) d++;
    else if (")]}".includes(ch)) d--;
  }
  return d;
}

/** An `end` that means the file's last line: a function body that is the whole rest of its file has no marker after it to end on. */
export const END_OF_FILE = "<end of file>";

export function extractSnippet(text, start, end, file = "the file", inclusive = false) {
  const lines = text.split("\n");
  const hits = lines.flatMap((l, i) => (l.includes(start) ? [i] : []));
  if (hits.length === 0) throw new Error(`marker "${start}" not found in ${file}`);
  if (hits.length > 1) {
    throw new Error(`marker "${start}" matches ${hits.length} lines of ${file} (lines ${hits.map((i) => i + 1).join(", ")}); make it unique`);
  }
  const s = hits[0];
  if (end === END_OF_FILE) {
    let last = lines.length;
    while (last > s + 1 && lines[last - 1].trim() === "") last--;
    return dedent(lines.slice(inclusive ? s : s + 1, last));
  }
  if (end) {
    const e = lines.findIndex((l, i) => i > s && l.includes(end));
    if (e < 0) throw new Error(`end marker "${end}" not found after "${start}" in ${file}`);
    // The lines between the two, or with `inclusive` from the start line itself.
    return dedent(lines.slice(inclusive ? s : s + 1, e));
  }
  const base = indentOf(lines[s]);
  // A signature that spans lines: its continuation lines can sit at the base indent.
  let depth = bracketDelta(lines[s]);
  let e = s + 1;
  while (e < lines.length && depth > 0) depth += bracketDelta(lines[e++]);
  while (e < lines.length && (lines[e].trim() === "" || indentOf(lines[e]) > base)) e++;
  while (e > s + 1 && lines[e - 1].trim() === "") e--;
  return dedent(lines.slice(s, e));
}

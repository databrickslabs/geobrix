// Copies the code shown in "under the hood" drawers from the repo into
// client/src/generated/sources.json, so the drawer shows real source that cannot drift.
//
// A drawer entry in content/acts.yaml is { file, start, end?, lang }:
//   - start and end are text found on a line of the file, for example the markers
//     `# strata:snippet registry-stats` and `# strata:end`. The snippet is the lines between them.
//   - without end, start picks one line and the snippet is the block indented under it
//     (for example `def check_file`). A signature that spans lines is included up to its closing bracket.
// start must match exactly one line of the file.
// A missing file or marker fails the build; with --dev it becomes a placeholder entry.
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

export function sourceKey(d) {
  return `${d.file}::${d.start}::${d.end ?? ""}`;
}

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

export function extractSnippet(text, start, end, file = "the file") {
  const lines = text.split("\n");
  const hits = lines.flatMap((l, i) => (l.includes(start) ? [i] : []));
  if (hits.length === 0) throw new Error(`marker "${start}" not found in ${file}`);
  if (hits.length > 1) {
    throw new Error(`marker "${start}" matches ${hits.length} lines of ${file} (lines ${hits.map((i) => i + 1).join(", ")}); make it unique`);
  }
  const s = hits[0];
  if (end) {
    const e = lines.findIndex((l, i) => i > s && l.includes(end));
    if (e < 0) throw new Error(`end marker "${end}" not found after "${start}" in ${file}`);
    return dedent(lines.slice(s + 1, e));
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

export function extractAll(acts, { root, readFile = (p) => readFileSync(p, "utf8"), strict = true }) {
  const out = {};
  for (const act of acts) {
    for (const step of act.steps) {
      for (const d of step.drawer ?? []) {
        const key = sourceKey(d);
        if (key in out) continue;
        try {
          out[key] = { file: d.file, lang: d.lang, code: extractSnippet(readFile(join(root, d.file)), d.start, d.end, d.file) };
        } catch (err) {
          if (strict) throw new Error(`step ${step.id}: ${err.code === "ENOENT" ? `file ${d.file} does not exist` : err.message}`);
          out[key] = { file: d.file, lang: d.lang, code: "", missing: true };
        }
      }
    }
  }
  return out;
}

async function main(argv) {
  const appDir = resolve(dirname(fileURLToPath(import.meta.url)), "..");
  const repoRoot = resolve(appDir, "../../..");
  const target = join(appDir, "client/src/generated/sources.json");
  const dev = argv.includes("--dev") || process.env.NODE_ENV === "development";
  if (!existsSync(join(repoRoot, "examples/apps/strata/package.json"))) {
    if (existsSync(target)) {
      console.log("extract_sources: building outside the repo, using the shipped sources.json");
      return 0;
    }
    console.error("extract_sources: outside the repo and no sources.json shipped; run pnpm extract in the repo first");
    return 1;
  }
  const { parse } = await import("yaml");
  const acts = parse(readFileSync(join(appDir, "content/acts.yaml"), "utf8")).acts;
  const out = extractAll(acts, { root: repoRoot, strict: !dev });
  mkdirSync(dirname(target), { recursive: true });
  writeFileSync(target, JSON.stringify(out, null, 2) + "\n");
  const missing = Object.values(out).filter((v) => v.missing).length;
  console.log(`extract_sources: ${Object.keys(out).length} snippets${missing ? `, ${missing} missing (dev)` : ""}`);
  return 0;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv.slice(2)).then(
    (code) => process.exit(code),
    (err) => {
      console.error(`extract_sources: ${err.message}`);
      process.exit(1);
    },
  );
}

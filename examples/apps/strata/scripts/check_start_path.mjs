// Fails when the app cannot start from the build.
//
//   node scripts/check_start_path.mjs            (run at the end of `pnpm build`)
//
// Databricks Apps runs the app.yaml command after the build. Two things stop an app that built:
//   - the file app.yaml starts is not where the build wrote it (a changed tsconfig rootDir or outDir);
//   - a built module cannot be loaded by Node as an ES module (an import without its .js, or a JSON import).
// So it checks the start file exists, then loads every built server module except the entry point, which starts the app.
import { existsSync, readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { parse } from "yaml";

/** The script file in an app.yaml `command` list: the first argument that ends in .js, .mjs or .cjs. */
export function startPath(appYamlText) {
  const command = parse(appYamlText)?.command;
  if (!Array.isArray(command)) throw new Error("app.yaml has no command list");
  const file = command.map(String).find((a) => /\.(c|m)?js$/.test(a));
  if (!file) throw new Error(`app.yaml command has no script file: ${command.join(" ")}`);
  return file;
}

/** Every .js file under a built server folder, except the entry point (it starts the app) and the dev stand-ins. */
export function builtModules(serverDir, entry = "index.js") {
  const walk = (dir) =>
    readdirSync(dir, { withFileTypes: true }).flatMap((d) => {
      const p = path.join(dir, d.name);
      return d.isDirectory() ? (d.name === "dev" || d.name === "__tests__" ? [] : walk(p)) : d.name.endsWith(".js") ? [p] : [];
    });
  return walk(serverDir).filter((p) => path.relative(serverDir, p) !== entry);
}

/** Loads each built module in this process. Returns what failed, as `file: message`. */
export async function loadBuiltModules(serverDir, entry) {
  const failures = [];
  for (const file of builtModules(serverDir, entry)) {
    try {
      await import(pathToFileURL(file).href);
    } catch (e) {
      failures.push(`${path.relative(serverDir, file)}: ${String(e?.message ?? e).split("\n")[0]}`);
    }
  }
  return failures;
}

const here = path.dirname(fileURLToPath(import.meta.url));
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const root = path.resolve(here, "..");
  const file = startPath(readFileSync(path.join(root, "app.yaml"), "utf8"));
  if (!existsSync(path.join(root, file))) {
    console.error(`app.yaml starts ${file}, but the build did not write it. Check rootDir and outDir in tsconfig.server.json.`);
    process.exit(1);
  }
  console.log(`start path ok: ${file}`);
  const serverDir = path.dirname(path.join(root, file));
  const failures = await loadBuiltModules(serverDir, path.basename(file));
  if (failures.length > 0) {
    console.error(`built server modules that Node cannot load:\n  ${failures.join("\n  ")}`);
    process.exit(1);
  }
  console.log(`built modules load: ${builtModules(serverDir, path.basename(file)).length}`);
}

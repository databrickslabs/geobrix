// Fails when the file app.yaml starts does not exist after the build.
//
//   node scripts/check_start_path.mjs            (run at the end of `pnpm build`)
//
// Databricks Apps runs the app.yaml command after the build. A server build that writes somewhere else
// (a changed tsconfig rootDir or outDir) would leave the app deployed but unable to start.
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";

/** The script file in an app.yaml `command` list: the first argument that ends in .js, .mjs or .cjs. */
export function startPath(appYamlText) {
  const command = parse(appYamlText)?.command;
  if (!Array.isArray(command)) throw new Error("app.yaml has no command list");
  const file = command.map(String).find((a) => /\.(c|m)?js$/.test(a));
  if (!file) throw new Error(`app.yaml command has no script file: ${command.join(" ")}`);
  return file;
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
}

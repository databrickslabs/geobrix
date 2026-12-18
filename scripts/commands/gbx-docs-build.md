# Docs Build (Dev-Server-Aware)

Verify the docs build (MDX compiles, internal links resolve) via `npm run build`, **safely cycling a running `gbx:docs:dev` server around the build** so it isn't left corrupted.

## Usage

```bash
bash scripts/commands/gbx-docs-build.sh [OPTIONS]
```

## Options

- `--strict` - Fail (exit non-zero) if Docusaurus reports **broken links** or **broken anchors** (a `#fragment` its target page lacks). Use for a green validation gate (pre-push / CI). Default is **permissive**: `onBrokenLinks='warn'` reports broken links, and the build still exits 0. A stray broken link does not block the routine build and dev-server restart. Under `--strict` the dev server is still restarted (port 3000 is never left down); only the exit code fails.
- `--no-restart` - Do not restart a `gbx:docs:dev` server after building (it is still stopped first if running). A server you started by hand is never stopped under this flag: the command exits 2 with nothing stopped.
- `--log <path>` - Write output to log file (filename → `test-logs/<name>`)
- `--help` - Display help message

## When to use

- Use this to check that docs changes compile — especially in an agent/automation session — instead of a bare `npm run build`.
- `docusaurus build` and `docusaurus start` share the same `docs/.docusaurus/` cache (`registry.js`, `client-manifest.json`, ...). Running a build while a `gbx:docs:dev` server is up rewrites that cache out from under it, so its routes render stale or blank until restarted. This command detects a running dev server, stops it for the build, then restarts it on the same port. So you end on a healthy, freshly-cached server. It stops only servers started from this checkout; another checkout has its own cache, so its servers keep running.
- The same hazard applies to `gbx:docs:static-build`, `gbx:docs:serve-local`, and `gbx:docs:restart` (all run a host-side build): stop your dev server before running those, or use this command for a plain compile check.

## Detecting a server you started by hand

A `docusaurus start --port 3000` run in your own terminal writes no `/tmp/docusaurus-<port>.pid`. The command finds it anyway: any listener (`lsof -nP -iTCP -sTCP:LISTEN`) whose working directory is this checkout's `docs/` and whose command line is `docusaurus ... start`. A build then stops it and builds. It then **relaunches the same command line from the same directory**, detached, with its log in `/tmp/docusaurus-<port>.log` and a pid file, so `gbx:docs:stop` finds it afterward. Your terminal's foreground job ends when the server is stopped; the relaunched one runs in the background.

Why stop and restart, rather than build into a separate cache: Docusaurus writes `.docusaurus/` under the site directory and has no flag to move it. A separate cache would mean building a copy of `docs/` (and every `../` path its config reads), which can drift from the real tree. Stop and restart is the repo rule for this command, and it keeps the one tree. The relaunch splits the command line on spaces, so a path with a space in it is not supported.

## Examples

```bash
# Verify docs compile; a running dev server is stopped, built, and restarted (permissive)
bash scripts/commands/gbx-docs-build.sh

# Strict validation gate — fail on any broken link (e.g. before a push)
bash scripts/commands/gbx-docs-build.sh --strict

# CI-style strict check without bringing a dev server back up
bash scripts/commands/gbx-docs-build.sh --strict --no-restart
```

## Notes

- If no dev server is running, this just builds.
- Runs on the host (Docusaurus's node/npm runtime is host-side; the container has no node).

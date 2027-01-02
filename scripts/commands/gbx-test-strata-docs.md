# Strata Docs Checks

Checks the Strata docs pages in four steps. They are the docs node tests, the app's docs vitest files, a strict docs build, and browser checks of that build.

## Usage

```bash
bash scripts/commands/gbx-test-strata-docs.sh [OPTIONS]
```

## Options

- `--port <number>` - Port the build is served on. Default: 3001. Port 3000 is refused.
- `--shots <dir>` - Also save a screenshot of each tab and of the app page to `<dir>`.
- `--log <path>` - Write output to a log file (a filename goes to `test-logs/<name>`).
- `--help` - Display help.

## Steps

1. `npm run test:strata` and `npm run test:sidebar` in `docs`.
2. `pnpm extract` in `examples/apps/strata` (it writes the gitignored `client/src/generated/` files the tests import), then `docsFacts.test.ts` and `docsMedia.test.ts` with vitest.
3. `gbx:docs:build --strict`.
4. `gbx:docs:serve-local --skip-build` on the port.
5. `docs/scripts/verify-strata-page.mjs` and `docs/scripts/verify-sidebar-follow.mjs` against the served build. The second opens a page, follows a link far down the sidebar and back up. It checks that the active sidebar entry is in view and the window stays put.
6. `gbx:docs:stop` on the port, on success and on failure.

## Examples

```bash
bash scripts/commands/gbx-test-strata-docs.sh
bash scripts/commands/gbx-test-strata-docs.sh --shots /tmp/strata-shots --log strata-docs.log
```

## Limits

- Runs on the host, not in Docker.
- Needs `pnpm install` in `examples/apps/strata` and `npm ci` in `docs`.
- The strict build stops this checkout's docs dev server and starts it again. A server of another checkout is left alone.
- A failed step does not stop the later steps, except that a failed build skips the page checks.

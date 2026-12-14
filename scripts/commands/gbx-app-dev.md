# Run an app (dev)

Run an app from `examples/apps` locally with hot reload (client :5173, server :3000). The default is `genie_map`.

Strata has two local levels. Its header chip names the one you are on.

- **Local fixtures:** `pnpm dev:fixtures` (:3101) with the client from `--client-only` (:5173).
- **Local live:** `--live --profile <name>`: the real server on this laptop against the workspace, as you.

## Usage

```bash
bash scripts/commands/gbx-app-dev.sh [OPTIONS]
```

## Options

- `--app <name>` - App folder under `examples/apps` (default `genie_map`).
- `--client-only` - Run only the Vite client. It needs no workspace and no `databricks.env`.
- `--live` - Run the server against the workspace as you, with the client on its own ports. It needs `databricks.env`.
- `--profile <name>` - The CLI profile `--live` runs as. Required with `--live`; never chosen for you.
- `--port <n>` - The server port. With `--live` it defaults to 3102. With `--client-only` it is the server the client's `/api` proxy points at.
- `--client-port <n>` - The Vite client port. With `--live` it defaults to 5174.
- `--allow-writes` - With `--live`, let the server write to the workspace. Without it, saving an AOI, the replay and rehearsal recordings answer 403.
- `--help`, `-h` - Display help message

## Examples

```bash
# Start the local dev server
bash scripts/commands/gbx-app-dev.sh

# Run the Strata shell without a workspace
bash scripts/commands/gbx-app-dev.sh --app strata --client-only

# Strata against the dev workspace, read-only: server :3102, client http://localhost:5174
bash scripts/commands/gbx-app-dev.sh --app strata --live --profile oauth-fe
```

## Notes

- Requires `examples/apps/<app>/databricks.env` (not with `--client-only`) (copy from `databricks.env.example` and fill it in).
- The env file is sourced into the shell so Vite's `loadEnv('')` and the server pick up the vars.
- Runs `pnpm install` automatically if `node_modules` is missing.
- Ctrl+C to stop.

## Live and ports

- `--port` and `--client-port` refuse 3000, 3101 and 5173, which other runs use. They also refuse a port that is already listening.
- `--live` drops `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and the service-principal variables, so only the profile signs in.
- `--live` checks the profile with one read call. A profile that is not signed in stops the run; sign it in yourself.
- `--live` sets `STRATA_MODE=local-live` and, unless `--allow-writes` is given, `STRATA_LOCAL_READONLY=1`.
- The run is you, not the app's service principal: a grant the app lacks shows only on the deployed app.
- Laptop timings include the round trip to the workspace. They are not in-region timings.

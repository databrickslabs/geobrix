# Run an app (dev)

Run an app from `examples/apps` locally with hot reload (client :5173, server :3000). The default is `genie_map`.

## Usage

```bash
bash scripts/commands/gbx-app-dev.sh [OPTIONS]
```

## Options

- `--app <name>` - App folder under `examples/apps` (default `genie_map`).
- `--client-only` - Run only the Vite client. It needs no workspace and no `databricks.env`.
- `--help`, `-h` - Display help message

## Examples

```bash
# Start the local dev server
bash scripts/commands/gbx-app-dev.sh

# Run the Strata shell without a workspace
bash scripts/commands/gbx-app-dev.sh --app strata --client-only
```

## Notes

- Requires `examples/apps/<app>/databricks.env` (not with `--client-only`) (copy from `databricks.env.example` and fill it in).
- The env file is sourced into the shell so Vite's `loadEnv('')` and the server pick up the vars.
- Runs `pnpm install` automatically if `node_modules` is missing.
- Ctrl+C to stop.

# CLI and Vault Reference

All CLI commands are built with native `effect/cli` and `@effect/platform-bun`.

## Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `NOMADIC_HUB` | `http://localhost:8780` | Relay or `workerd` node URL |
| `NOMADIC_TOKEN` | *(unset)* | Bearer token for authenticated API calls |
| `NOMADIC_VAULT_KEY` | *(required for `vault`)* | Passphrase used to derive the AES-256-GCM vault key |

## `nomadic` Commands

### `nomadic run`

Dispatch a durable command to a specific machine or capability tag and stream its output:

```sh
bun run nomadic -- run --label tests --machine @macbook "pnpm test"
bun run nomadic -- run --label eval --tag gpu --detach "ollama run qwen3 'summarize'"
```

### `nomadic wait <ref>`

Block until a task (by `label` or `taskId`) finishes; exits `0` on `done`, `1` on `failed`:

```sh
bun run nomadic -- wait tests
```

### `nomadic capture <ref>`

Print all captured stdout/stderr chunks for a task:

```sh
bun run nomadic -- capture tests
```

### `nomadic send <ref> <message>`

Send a follow-up message into a running session's inbox:

```sh
bun run nomadic -- send tests "rerun only api/sync"
```

### `nomadic events [--source <src>] [--level <lvl>] [--follow]`

Print or tail filtered timeline events (`working`, `waiting_on_you`, `done`, `failed`, `task.input_sent`, `otel.*`):

```sh
bun run nomadic -- events --source server --level error
bun run nomadic -- events --follow
```

### `nomadic errors [--context 5] [--json]`

Inspect error events along with their preceding timeline context (`dev3000`/`d3k`-style), with sensitive fields automatically redacted:

```sh
bun run nomadic -- errors --context 5 --json
```

### `nomadic vault <set|get>`

Encrypt and store per-account logins in `files-sdk` object storage:

```sh
NOMADIC_VAULT_KEY=my-passphrase bun run nomadic -- vault set personal github_token ghp_xxx
NOMADIC_VAULT_KEY=my-passphrase bun run nomadic -- vault get personal github_token
```

## Machine Sidecar & Node Launchers

- **`bun run dev [-- --allow-exec]`** — Single-command local dev loop: builds the Worker, starts local `workerd`, and joins this machine as an executor in one process.
- **`bun run join -- --name <name> [--tags a,b] [--pair <code>] [--allow-exec]`** — Registers this computer in `MachineRegistryDO`, heartbeats, polls assigned tasks, and streams stdout/stderr chunks.
- **`bun run up`** — Auto-detects `tailscale ip -4` (`100.64.x.x`) and starts a native `workerd` cluster node on port `7000` backed by `WORKERD_CLUSTER_BUCKET`.
- **`bun run relay`** — Starts the local HTTP + WebSocket failover relay on `:8780`.

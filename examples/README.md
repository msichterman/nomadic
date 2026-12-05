# Examples

Runnable applications and Effect v4 workflows demonstrating Nomadic end-to-end.

## 1. Always-On Workspace Demo ([always-on-workspace.ts](always-on-workspace.ts))

Runs the real Nomadic stack locally with a single command (no Docker required):

- Bundles `worker/src/index.ts` with `bun build`
- Runs the real `workerd` runtime (`TeleportAgentDO`, `MachineRegistryDO`, `files-sdk`)
- Routes through `relay/connect-relay.ts` (`laptop` -> `cloud` failover)
- Connects `scripts/nomadic-join.ts` (`@macbook --allow-exec`) for live `/run` execution
- Serves an interactive browser workspace on `http://localhost:8790` (and prints a scannable QR code for your phone on the same Wi-Fi or Tailscale network) with Always-On Notes, Immortal Agent Chat + `/run @macbook`, live OTel telemetry, and a **"Put Laptop to Sleep"** toggle that kills the real laptop `workerd` process and fails over to the cloud standby node without losing your notes or thread history

```sh
bun run demo          # Local + same Wi-Fi/Tailscale QR code on http://localhost:8790
bun run demo:tunnel   # Public HTTPS Cloudflare Quick Tunnel + paired QR code (works over 5G/LTE, no Wi-Fi or Tailscale needed)
```

---

## Agent Mesh & Immortal Thread CLI Workflows (Effect v4)

Start a local dev node with `bun run dev` (or a 3-node Docker cluster with `bun run deploy:yes`), then run any workflow below:

### 2. Close-Your-Lid Git PR Reviewer ([close-lid-pr-reviewer.ts](close-lid-pr-reviewer.ts))

Reads your real local git repository (branch, recent commits, and last commit diff stat via `effect/process`), uploads the snapshot into `files-sdk` bound to an immortal Slack thread, then continues the review from the cloud tier with a `/run @cloud-reviewer bun run typecheck` dispatch and downloads the laptop's git snapshot from `files-sdk`.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/close-lid-pr-reviewer.ts
```

### 3. Self-Healing Test Loop ([self-healing-test-runner.ts](self-healing-test-runner.ts))

Spawns a real `nomadic-join` executor sidecar (`--allow-exec`) inside an `Effect.scoped` runtime, runs a real `bun run typecheck` on your codebase, streams live stdout, emits an OTel duration span plus a simulated downstream error with sensitive headers redacted, and prints the `dev3000`-style error context timeline.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/self-healing-test-runner.ts
```

### 4. Zero-Trust Cross-Machine Secret Handoff ([zero-trust-secret-handoff.ts](zero-trust-secret-handoff.ts))

Mints a one-time pairing code to pair `@build-box` (proving replay returns `401`), encrypts a multi-key `.env` bundle client-side with AES-256-GCM into `files-sdk`, verifies zero plaintext leakage in raw object storage, rejects a wrong passphrase, and decrypts all keys cleanly for `@build-box`.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/zero-trust-secret-handoff.ts
```

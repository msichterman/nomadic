<p align="center">
  <img src="assets/logo.svg" alt="Nomadic logo" width="380" />
</p>

<p align="center">
  <strong>Headless, Effect-native runtime and multi-cloud stack for cloud-agnostic Durable Objects, immortal chat threads, and a multi-machine agent mesh.</strong>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0" /></a>
  <a href="https://effect.website"><img src="https://img.shields.io/badge/Effect-v4-black.svg" alt="Effect v4" /></a>
  <a href="https://workerd.dev"><img src="https://img.shields.io/badge/runtime-workerd-orange.svg" alt="workerd" /></a>
  <a href="https://alchemy.run"><img src="https://img.shields.io/badge/IaC-Alchemy-6366f1.svg" alt="Alchemy" /></a>
</p>

---

Nomadic runs SQLite-backed Durable Objects on your local machine while it is online and fails over automatically to standby nodes in any cloud (Docker, Kubernetes, AWS, Cloudflare R2) through a shared object store bucket with conditional writes.

## Core Primitives

Nomadic exports two Durable Objects ([worker/src/index.ts](worker/src/index.ts)) composed from native Effect v4 services:

1. **`TeleportAgentDO`**: An immortal thread actor mapping any `chat` SDK platform thread (`slack`, `discord`, `whatsapp`, `teams`) 1:1 to a SQLite Durable Object.
   - Implements `chat` SDK's `StateAdapter` directly on DO SQLite ([worker/src/services/ChatState.ts](worker/src/services/ChatState.ts)) with no Redis or Postgres required.
   - Runs model inference through native `effect/ai` `LanguageModel` ([worker/src/services/AgentModel.ts](worker/src/services/AgentModel.ts)), switching providers by execution tier (`laptop` vs `cloud`).
   - Stores and retrieves thread artifacts through native `files-sdk/effect` (`Files.layer`) over `workerd`'s cluster-replicated `ARTIFACTS` R2 binding ([worker/src/services/BlobStore.ts](worker/src/services/BlobStore.ts)).
   - Supports direct `/run [@machine] <command>` dispatch from chat webhooks straight into `MachineRegistryDO`.
2. **`MachineRegistryDO`**: A multi-machine presence, pairing, telemetry, and task-dispatch registry across any computers in your mesh (laptop, GPU workstation, cloud standby).
   - One-time pairing codes (`POST /api/machines/pair`), capability-tag routing (`requiredTag`), targeted dispatch (`@macbook`), and automatic fallback to `always-on` or `cloud` nodes.
   - Live stdout chunk streaming, Rex-style program status (`working`, `waiting_on_you`, `done`, `failed`), and `dev3000`-style cursor timelines with redacted OTel error context.

## Effect Layer Composition

Both infrastructure ([alchemy.run.ts](alchemy.run.ts)) and runtime ([worker/src/index.ts](worker/src/index.ts)) compose capabilities as Effect Layers:

```ts
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { LanguageModel } from "effect/ai";
import { Files, makeFilesLayer } from "nomadic/services/BlobStore";
import { makeLanguageModelLayer } from "nomadic/services/AgentModel";

const runtimeLayer = Layer.mergeAll(
  makeFilesLayer({ r2Binding: env.ARTIFACTS }),
  makeLanguageModelLayer({
    tier: "cloud",
    threadId: "slack:C01",
    platform: "slack",
    leaderNode: "node-2",
    teleported: true,
    turnCount: 2,
    cloudModelUrl: env.CLOUD_MODEL_URL,
    cloudApiKey: env.CLOUD_API_KEY,
  }),
);

const program = Effect.gen(function* () {
  const files = yield* Files;
  const reply = yield* LanguageModel.generateText({
    prompt: [{ role: "user", content: "Summarize trace" }],
  });
  yield* files.upload("artifacts/slack:C01/summary.txt", reply.text);
  return reply.text;
}).pipe(Effect.provide(runtimeLayer));
```

## Quickstart

### Prerequisites

- [Bun](https://bun.sh) 1.4+ (or Node.js 24+)
- Docker (only needed for the local 3-node distributed cluster)

### 1. Inner-loop dev and automated tests (no Docker required)

```sh
bun install
bun test         # 10 end-to-end tests: auth, /run dispatch, OTel errors, live sidecar, relay, vault
bun run dev      # Builds Worker, starts workerd + local machine executor in one command
```

### 2. Interactive demo and runnable examples

See [examples/README.md](examples/README.md) for full details:

```sh
# Always-On Workspace UI (real laptop -> cloud failover, files-sdk notes, live /run @macbook)
bun run demo          # Opens public HTTPS tunnel + scannable paired QR code by default (works over 5G/LTE)
bun run demo:local    # Local + LAN/Tailscale only (no tunnel)

# Agent mesh & immortal thread CLI workflows (requires `bun run dev`)
NOMADIC_HUB=http://localhost:8787 bun run examples/close-lid-pr-reviewer.ts
NOMADIC_HUB=http://localhost:8787 bun run examples/self-healing-test-runner.ts
NOMADIC_HUB=http://localhost:8787 bun run examples/zero-trust-secret-handoff.ts
```

### 3. Full 3-node distributed cluster (Docker + RustFS)

```sh
bun run deploy:yes
bun run verify:immortal    # Immortal chat thread + files-sdk artifact handoff across laptop stop
bun run verify:mesh        # Multi-machine registration, GPU tag routing, and offline fallback
bun run destroy
```

### 4. CLI (`effect/cli`)

```sh
bun run nomadic -- run --label tests --machine @macbook "pnpm test"
bun run nomadic -- wait tests
bun run nomadic -- capture tests
bun run nomadic -- send tests "rerun failing spec"
bun run nomadic -- events --source server
bun run nomadic -- errors --context 5 --json
```

## Cloud Targets (Alchemy)

Select the target cloud with `TARGET`:

| Target | Command | Resources provisioned |
| :--- | :--- | :--- |
| `docker` (default) | `bun run deploy` | Private `10.77.0.0/24` network, RustFS S3 store, 3 `workerd` nodes |
| `kubernetes` | `TARGET=kubernetes bun run deploy` | Namespace, cluster key Secret, 3-replica Deployment (`--cluster-addr=$(POD_IP):7000`), Service, port-7000 NetworkPolicy |
| `aws` | `TARGET=aws bun run deploy` | Amazon S3 bucket (conditional writes) + `Alchemy.Random` cluster key |
| `cloudflare` | `TARGET=cloudflare bun run deploy` | Cloudflare R2 bucket + `Alchemy.Random` cluster key |

To connect physical machines directly over Tailscale (`100.64.x.x:7000`) and a shared R2/S3 bucket, run `bun run up`.

## Documentation

- [examples/README.md](examples/README.md): Runnable Effect v4 example applications
- [docs/guarantees.md](docs/guarantees.md): Consistency guarantees, failover timing, security model, and limitations
- [docs/cli.md](docs/cli.md): Full CLI, executor, and AES-256-GCM per-account login vault reference
- [llms.txt](llms.txt): Machine-readable index for coding agents

## License

Licensed under the [Apache License 2.0](LICENSE).

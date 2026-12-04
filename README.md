# Nomadic

Headless, Effect-native runtime and multi-cloud stack for **cloud-agnostic Durable Objects**, **immortal chat threads**, and a **multi-machine agent mesh** built on [Effect](https://effect.website), [workerd](https://workerd.dev/), and [Alchemy](https://alchemy.run/).

Nomadic runs SQLite-backed Durable Objects on your local machine while it is online and fails over automatically to standby nodes in any cloud (Docker, Kubernetes, AWS, Cloudflare R2) through a shared object store bucket with conditional writes.

---

## Core Primitives

Nomadic exports two Durable Objects ([worker/src/index.ts](worker/src/index.ts)) composed from native Effect v4 services:

1. **`TeleportAgentDO`** — An immortal thread actor mapping any `chat` SDK platform thread (`slack`, `discord`, `whatsapp`, `teams`) 1:1 to a SQLite Durable Object.
   - Implements `chat` SDK's `StateAdapter` directly on DO SQLite ([worker/src/services/ChatState.ts](worker/src/services/ChatState.ts)) — no Redis or Postgres required.
   - Runs model inference through native `effect/ai` `LanguageModel` ([worker/src/services/AgentModel.ts](worker/src/services/AgentModel.ts)), switching providers by execution tier (`laptop` vs `cloud`).
   - Stores and retrieves thread artifacts through native `files-sdk/effect` (`Files.layer`) over `workerd`'s cluster-replicated `ARTIFACTS` R2 binding ([worker/src/services/BlobStore.ts](worker/src/services/BlobStore.ts)).
2. **`MachineRegistryDO`** — A multi-machine presence, pairing, and task-dispatch registry across any computers in your mesh (laptop, GPU workstation, cloud standby).
   - Supports one-time pairing codes (`POST /api/machines/pair`), capability-tag routing (`requiredTag`), targeted dispatch (`@macbook`), automatic fallback to `always-on` / `cloud` nodes, live stdout chunk streaming, and Rex-style program status (`working` | `waiting_on_you` | `done` | `failed`).

---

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
  const reply = yield* LanguageModel.generateText({ prompt: [{ role: "user", content: "Summarize trace" }] });
  yield* files.upload("artifacts/slack:C01/summary.txt", reply.text);
  return reply.text;
}).pipe(Effect.provide(runtimeLayer));
```

---

## Quickstart

### Prerequisites

- [Bun](https://bun.sh) 1.4+ (or Node.js 24+)
- Docker (for the local 3-node cluster)

### 1. Install and deploy a local 3-node cluster

```sh
bun install
bun run deploy:yes
```

Alchemy provisions a private `10.77.0.0/24` Docker network, a RustFS S3-compatible bucket (`s3://cluster/nomadic`), and 3 `workerd` nodes (`workerd-1` as `laptop`, `workerd-2` and `workerd-3` as `cloud` standbys).

### 2. Run end-to-end verifications

```sh
# Immortal chat thread + files-sdk artifact handoff across laptop stop
bun run verify:immortal

# Multi-machine registration, GPU tag routing, and offline fallback
bun run verify:mesh
```

### 3. Use the CLI (`effect/cli`)

```sh
bun run relay                                                    # HTTP + WS failover relay on :8780
bun run join -- --name macbook --tags macos,repo --allow-exec    # Join this machine as an executor
bun run nomadic -- run --label tests --machine @macbook "pnpm test"
bun run nomadic -- wait tests
bun run nomadic -- capture tests
bun run nomadic -- send tests "rerun failing spec"
bun run nomadic -- events
```

### 4. Tear down

```sh
bun run destroy
```

---

## Cloud Targets (Alchemy)

Select the target cloud with `TARGET`:

| Target | Command | Resources provisioned |
| :--- | :--- | :--- |
| `docker` (default) | `bun run deploy` | Private `10.77.0.0/24` network, RustFS S3 store, 3 `workerd` nodes |
| `kubernetes` | `TARGET=kubernetes bun run deploy` | Namespace, cluster key Secret, 3-replica Deployment (`--cluster-addr=$(POD_IP):7000`), Service, port-7000 NetworkPolicy |
| `aws` | `TARGET=aws bun run deploy` | Amazon S3 bucket (conditional writes) + `Alchemy.Random` cluster key |
| `cloudflare` | `TARGET=cloudflare bun run deploy` | Cloudflare R2 bucket + `Alchemy.Random` cluster key |

To connect physical machines directly over Tailscale (`100.64.x.x:7000`) and a shared R2/S3 bucket, run `bun run up`.

---

## Documentation

- [docs/guarantees.md](docs/guarantees.md) — Consistency guarantees, failover timing, security model, and limitations
- [docs/cli.md](docs/cli.md) — Full CLI, executor, and AES-256-GCM per-account login vault reference
- [llms.txt](llms.txt) — Machine-readable index for coding agents

## License

Apache-2.0

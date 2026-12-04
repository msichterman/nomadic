# Nomadic

> **Headless, Effect-first, cloud-agnostic Durable Objects** powered by **[workerd](https://workerd.dev/)** + **[Alchemy](https://alchemy.run/)**, with **`chat` SDK** immortal threads and **`files-sdk`** cloud-agnostic object storage.

Run SQLite-backed Durable Objects locally on your laptop while your lid is open — and the instant you close your laptop, seamlessly teleport active Slack / WhatsApp / Discord threads and artifacts to **any cloud** via a shared S3/R2/GCS bucket.

---

## What Makes Nomadic Unique

1. **One Immortal `chat` SDK Thread Across Laptop Sleep** ([worker/src/services/ChatState.ts](worker/src/services/ChatState.ts))
   - Implements `chat` SDK's `StateAdapter` directly on the Durable Object's embedded SQLite DB — **zero Redis, zero Postgres**.
   - Every Slack / Discord / WhatsApp / Teams thread maps 1:1 to a `TeleportAgentDO`. Message it while your laptop is open (`💻 laptop`), close your lid, keep replying in the **exact same thread** from your phone, and a cloud `workerd` node claims the lease and answers with full memory.
2. **Cloud-Agnostic Object Storage via `files-sdk` + Effect** ([worker/src/services/BlobStore.ts](worker/src/services/BlobStore.ts))
   - Wraps `files-sdk` (`files-sdk/s3-fetch` for RustFS / R2 / S3 / GCS, `files-sdk/memory` for zero-config tests) as a minimal Effect `Context.Service` + `Layer`.
   - Large artifacts (traces, diffs, screenshots, thread attachments) uploaded on your laptop are immediately readable by the cloud node after teleportation.
3. **Multi-Machine Agent Mesh (`MachineRegistryDO` + `bun run join`)**
   - Emulates **T3 Connect** across any number of computers (**MacBook**, **Linux GPU rig**, **home Mac Mini**, **cloud standby**) over localhost or Tailscale (`100.64.x.x:7000`).
   - Dispatch tasks to a specific machine (`@macbook`), by capability tag (`requiredTag: "gpu"`), or automatically fall back to an `always-on` cloud node when your laptop goes offline.
4. **Headless & Effect-First by Default**
   - Both infrastructure (`alchemy.run.ts`) and runtime (`worker/src/`) share the same Effect `Layer` model.
   - Pure JSON + WebSocket + webhook API (`POST /api/chat/:platform/webhook`, `GET/POST /api/threads/:threadId/...`) with zero inline UI bloat.

---

## Architecture

```
        Slack / Discord / WhatsApp / Teams (chat SDK) ◄─────────────┐
        Headless HTTP & WebSocket Clients                           │
                            │                                       │
                            ▼                                       │
              ┌───────────────────────────┐                         │
              │  Nomadic Connect Relay    │  (T3 Code Connect style)│
              │  http://localhost:8780    │                         │
              └─────┬───────────────┬─────┘                         │
         laptop up  │               │ laptop closed (auto-failover) │
                    ▼               ▼                               │
          ┌──────────────┐   ┌───────────────────────────┐          │
          │ 💻 Laptop    │   │ ☁️ Cloud Standby Nodes    │──────────┘
          │ workerd-1    │◄─►│ workerd-2 / workerd-3     │
          │ :8781        │   │ :8782 / :8783  (port 7000)│
          └──────┬───────┘   └─────────────┬─────────────┘
                 │                         │
                 └───────────┬─────────────┘
                             │ • workerd leases & SQLite WAL (conditional writes)
                             │ • files-sdk/s3-fetch thread artifacts & attachments
                             ▼
          ┌──────────────────────────────────────────┐
          │       Shared Object Store Bucket         │
          │ • Local Docker: RustFS                   │
          │ • Cloud: Cloudflare R2 / AWS S3 / GCS    │
          └──────────────────────────────────────────┘
```

---

## Quickstart

### Prerequisites
- [Bun](https://bun.sh) (or Node 24+)
- Docker running locally

### 1. Install & Deploy the 3-Node Cluster (`laptop` + 2 `cloud` standby nodes)

```bash
bun install
bun run deploy:yes
```

### 2. Run the Automated Verifications

```bash
# Verify Immortal Thread (chat SDK + files-sdk + laptop-close cloud takeover)
bun run verify:immortal

# Verify Multi-Machine Agent Mesh (@macbook, @gpu-rig, @cloud-standby + auto-fallback)
bun run verify:mesh
```

### 3. Join Any Computer & Run Durable CLI Commands (`nomadic <cmd>`)

```bash
# Start a native Tailscale + R2/S3 workerd node on your MacBook:
bun run up

# Join any computer as a local executor node (with optional 1-time --pair code):
bun run join -- --name macbook --tags macos,local,repo --hub http://localhost:8780 --allow-exec

# Run durable CLI tools across your mesh with live streamed stdout:
bun run nomadic -- pnpm dev
bun run nomadic -- --machine @macbook claude "fix failing tests"
bun run nomadic -- --tag gpu ollama run qwen3 "summarize diff"

# Share AES-256-GCM encrypted per-account logins in files-sdk object storage:
NOMADIC_VAULT_KEY=my-secret bun run nomadic -- vault set personal github_token ghp_xxx
NOMADIC_VAULT_KEY=my-secret bun run nomadic -- vault get personal github_token
```

### 4. Optional: Start the Connect Relay

```bash
bun run relay
# http://localhost:8780/api/node
# http://localhost:8780/_connect/status
```

### 4. Tear Down

```bash
bun run destroy
```

---

## Deploying to Any Cloud with Alchemy

Swap `TARGET` to deploy the exact same headless Durable Objects Worker anywhere:

| Target | Command | What Alchemy Provisions |
| :--- | :--- | :--- |
| **Local Docker** (default) | `TARGET=docker bun run deploy` | Private `10.77.0.0/24` network, RustFS S3 store, 1 Laptop + 2 Cloud Standby `workerd` nodes |
| **Kubernetes** (EKS/GKE/k3s) | `TARGET=kubernetes bun run deploy` | Namespace, Secret, 3-replica Deployment (`--cluster-addr=$(POD_IP):7000`), Service, NetworkPolicy |
| **AWS** | `TARGET=aws bun run deploy` | Amazon S3 bucket (native conditional writes) + cluster key + VPC node config |
| **Cloudflare** | `TARGET=cloudflare bun run deploy` | Cloudflare R2 bucket (zero-egress S3 store for hybrid clusters) |

---

## Project Structure

```
├── alchemy.run.ts                     # Unified Alchemy Stack selecting cloud target via TARGET
├── relay/
│   └── connect-relay.ts               # Auto laptop -> cloud standby HTTP relay
├── infra/
│   ├── types.ts                       # Shared cloud-agnostic WorkerdClusterConfig
│   ├── docker.ts                      # 3-node local cluster (laptop + 2 cloud standby + RustFS)
│   ├── kubernetes.ts                  # EKS / GKE / k3s cluster (@alchemy.run/kubernetes)
│   ├── aws.ts                         # AWS S3 + VPC foundation (@alchemy.run/aws)
│   └── cloudflare.ts                  # Cloudflare R2 backing (@alchemy.run/cloudflare)
├── worker/
│   ├── wrangler.jsonc                 # Standard Workers config with SQLite Durable Objects
│   ├── Dockerfile                     # FROM cloudflare/workerd:latest
│   └── src/
│       ├── index.ts                   # Headless Effect Worker + TeleportAgentDO
│       └── services/
│           ├── AgentModel.ts          # Tier-aware Effect LLM Layer (local Ollama -> cloud)
│           ├── Auth.ts                # Bearer token + HMAC-SHA256 webhook verification
│           ├── BlobStore.ts           # Effect BlobStore Layer powered by files-sdk
│           └── ChatState.ts           # Durable Object SQLite StateAdapter for chat SDK
└── scripts/
    ├── nomadic-cli.ts                 # Durable CLI Executor (`nomadic pnpm dev`) + AES-GCM Vault
    ├── nomadic-up.ts                  # Tailscale + R2/S3 native workerd node launcher
    ├── nomadic-join.ts                # Local machine sidecar with pairing & live stdout streaming
    ├── verify-mesh.ts                 # Multi-machine registration, GPU routing & fallback test
    ├── verify-immortal-thread.ts      # Live chat SDK + files-sdk + laptop-close verification
    └── verify-cluster.ts              # Multi-node routing, alarms, mutex & crash failover test
```

## License

Apache-2.0

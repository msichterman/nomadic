# Duragob — Durable Agnostic Object

> **Run real, SQLite-backed, distributed Durable Objects on *any* cloud** by combining **[workerd](https://workerd.dev/)** (self-hosted distributed Durable Objects) with **[Alchemy](https://alchemy.run/)** (Infrastructure-as-Effects in TypeScript).

---

## Why This Exists

Two new primitives just clicked together:

1. **`workerd.dev` Distributed Clusters** — Cloudflare's open-source Workers runtime (`workerd`) can now run **multi-node, strongly consistent, SQLite-backed Durable Object clusters** on any private network using *only* an S3-compatible (or GCS) bucket that supports conditional writes (`If-None-Match: *` and `If-Match`). No etcd, no ZooKeeper, no Consul — leases, leader records (`leader.json`), fencing epochs, SQLite WAL frames, and snapshots all live in the object store.
2. **`alchemy.run` (v2 — Infrastructure as Effects)** — Pure TypeScript + Effect IaC with first-class providers for **Docker**, **Kubernetes**, **AWS**, **GCP**, **Cloudflare**, **Fly**, and **Hetzner**.

Put them together and you get **cloud-agnostic Durable Objects**: write your stateful actor logic **once** using the standard Cloudflare Workers + Durable Objects API (`wrangler.jsonc`, `ctx.exports`, `state.storage.sql`, `setAlarm()`), and let **Alchemy** provision the bucket, encryption key, private network, and `workerd` cluster on whichever cloud you choose.

---

## Cool Use Cases Unlocked

| Use Case | Why `workerd` + `Alchemy` Shines |
| :--- | :--- |
| **1. Cloud-Sovereign & VPC-Native Durable Objects** | Keep regulated SQLite state (HIPAA, GDPR, GovCloud, on-prem) strictly inside your AWS VPC, GCP project, or private data center while still programming with the Durable Objects actor model. Zero vendor lock-in: swap `TARGET=docker \| kubernetes \| aws \| cloudflare`. |
| **2. GPU-Adjacent Stateful AI Agent Sessions** | Each AI agent gets a single-threaded Durable Object (`AgentSessionDO`) with embedded SQLite for conversation memory, tool-call checkpoints, and durable `alarm()` wakeups — deployed *right next to* private vLLM/GPU nodes or internal databases with sub-ms latency and zero egress fees. |
| **3. Split-Brain-Proof Distributed Locks & Rate Limiters** | Single-writer actors (`LockDO`) with monotonically increasing fencing tokens and strongly consistent token-bucket rate limiters. Any node in the cluster can receive a request and transparently forward it over port `7000` to the active DO leader. |
| **4. Ephemeral Local & CI Multi-Node Clusters** | Spin up a real 3-node distributed Durable Object cluster on your laptop (or in GitHub Actions) in seconds via `@alchemy.run/docker` + RustFS — testing real leader election, cross-node forwarding, crash recovery, and bucket fencing before touching prod. |
| **5. Portable, Inspectable State & Cloud-to-Cloud Migration** | Because `workerd` persists every DO's leader record, WAL log (`log/<epoch>/`), and SQLite snapshot (`snapshot/<epoch>/`) in a standard S3/R2/GCS bucket, your stateful compute is decoupled from the cloud vendor. |

---

## Architecture

```
                         ┌─────────────────────────────────────┐
                         │      Alchemy Stack (alchemy.run)    │
                         │  TARGET=docker | kubernetes | aws   │
                         └──────────────────┬──────────────────┘
                                            │ provisions
          ┌─────────────────────────────────┼─────────────────────────────────┐
          ▼                                 ▼                                 ▼
  ┌───────────────┐                ┌────────────────┐                ┌────────────────┐
  │  workerd-1    │◄── port 7000 ─►│   workerd-2    │◄── port 7000 ─►│   workerd-3    │
  │ :8781 -> 8787 │  mesh forward  │ :8782 -> 8787  │  mesh forward  │ :8783 -> 8787  │
  └───────┬───────┘                └───────┬────────┘                └───────┬────────┘
          │                                │                                 │
          └───────────────────────┬────────┴─────────────────────────────────┘
                                  │ S3 conditional writes
                                  │ (If-None-Match / If-Match)
                                  ▼
               ┌──────────────────────────────────────┐
               │   Object Store Bucket (any cloud)    │
               │ • Local Docker: RustFS               │
               │ • AWS: Amazon S3                     │
               │ • GCP: Google Cloud Storage (gs://)  │
               │ • Cloudflare / Hybrid: R2            │
               └──────────────────────────────────────┘
```

### What's Inside the Worker (`worker/src/index.ts`)

All three Durable Objects use `storage: "sqlite"` and run identically on every target:

- **`CounterDO`** — Linearizable SQLite counter that records `entryNode` vs `leaderNode` on every request so you can observe live cross-node forwarding (`forwarded: true`) and leader failover.
- **`AgentSessionDO`** — Stateful AI agent session storing `messages`, `checkpoints`, and durable `storage.setAlarm()` wakeups (which automatically fire on a surviving node if the original leader crashes).
- **`LockDO`** — Distributed mutex with monotonic fencing tokens (`409 Conflict` on contention across nodes) + strongly consistent token-bucket rate limiter (`429 Too Many Requests`).
- **Interactive Web UI (`GET /`)** — Built-in dashboard served directly by each `workerd` node.

---

## Quickstart (Live 3-Node Cluster on Local Docker)

### Prerequisites
- [Bun](https://bun.sh) (or Node 24+)
- Docker running locally

### 1. Install & Deploy the 3-Node Cluster

```bash
bun install
bun run deploy:yes
```

Alchemy provisions:
- Private RFC1918 Docker network (`10.77.0.0/24`)
- `Alchemy.Random` 32-byte hex `WORKERD_CLUSTER_KEY` + S3 credentials (persisted in Alchemy state)
- **RustFS** (`rustfs/rustfs:1.0.6`) S3-compatible object store at `10.77.0.10:9000`
- Built `cloudflare/workerd` image with `worker/wrangler.jsonc` + `worker/dist/worker.js`
- **3 `workerd` cluster nodes** (`10.77.0.11`, `10.77.0.12`, `10.77.0.13`) exposed on:
  - Node 1: `http://localhost:8781` (readiness: `http://localhost:17001/ready`)
  - Node 2: `http://localhost:8782` (readiness: `http://localhost:17002/ready`)
  - Node 3: `http://localhost:8783` (readiness: `http://localhost:17003/ready`)

### 2. Verify Multi-Node Routing, Alarms & Distributed Locks

```bash
bun run verify
```

### 3. Test Live Leader Crash & Automatic Failover (~20s Lease Expiry)

```bash
bun run verify:failover
```

This kills the Docker container currently owning the `CounterDO` leader, waits for `workerd`'s ~20s lease to expire, sends a write to a surviving node, and verifies a new leader restores the SQLite state from RustFS with **zero lost writes**.

### 4. Tear Down

```bash
bun run destroy
```

---

## Deploying to Other Clouds with Alchemy

Swap `TARGET` to target a different cloud with the exact same Durable Objects Worker:

| Target | Command | What Alchemy Provisions |
| :--- | :--- | :--- |
| **Local Docker** (default) | `TARGET=docker bun run deploy` | Private `10.77.0.0/24` network, RustFS S3 store, 3-node `workerd` cluster |
| **Kubernetes** (EKS/GKE/k3s) | `TARGET=kubernetes bun run deploy` | Namespace, `workerd-cluster` Secret, 3-replica Deployment (`--cluster-addr=$(POD_IP):7000`), Service, port-7000 NetworkPolicy |
| **AWS** | `TARGET=aws bun run deploy` | S3 state bucket (conditional writes enabled natively) + cluster key + VPC node config |
| **Cloudflare** | `TARGET=cloudflare bun run deploy` | R2 bucket (zero-egress S3 store for hybrid clusters on Hetzner/Fly/K8s) — or deploy `worker/` natively to Cloudflare Workers |

---

## Project Structure

```
├── alchemy.run.ts           # Unified Alchemy Stack selecting cloud target via TARGET env
├── infra/
│   ├── types.ts             # Shared cloud-agnostic WorkerdClusterConfig
│   ├── docker.ts            # Live 3-node local cluster (@alchemy.run/docker + RustFS)
│   ├── kubernetes.ts        # EKS / GKE / k3s cluster (@alchemy.run/kubernetes)
│   ├── aws.ts               # AWS S3 + VPC cluster foundation (@alchemy.run/aws)
│   └── cloudflare.ts        # Cloudflare R2 backing (@alchemy.run/cloudflare)
├── worker/
│   ├── wrangler.jsonc       # Standard Workers config with SQLite Durable Object exports
│   ├── Dockerfile           # FROM cloudflare/workerd:latest
│   └── src/index.ts         # CounterDO, AgentSessionDO, LockDO + Dashboard UI
└── scripts/
    └── verify-cluster.ts    # End-to-end multi-node + live crash failover verifier
```

## License

Apache-2.0

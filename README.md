# Nomadic

> **Cloud-agnostic, laptop-to-cloud teleporting Durable Objects** powered by **[workerd](https://workerd.dev/)** + **[Alchemy](https://alchemy.run/)**.

Run SQLite-backed Durable Objects locally on your laptop for free while your lid is open — and the instant you close your laptop, seamlessly teleport live AI agents, WebSocket rooms, and durable workflows to **any cloud** (Cloudflare R2 + Docker, Kubernetes, AWS, Fly, Hetzner) while texting or emailing your phone for approvals.

---

## Flagship Demo: "Close Your Laptop" Teleporting AI Agent

1. **Auto Local Compute First (T3-Code-Connect Style)** — The Connect Relay ([relay/connect-relay.ts](relay/connect-relay.ts)) exposes one permanent URL (`http://localhost:8780`). While your laptop's `workerd` node is online, requests route locally (`💻 laptop` tier: local tools, local models, zero cloud compute cost).
2. **Close Your Laptop Lid → Seamless Cloud Teleport** — The instant your laptop stops/sleeps, the Relay automatically fails over to Cloud Standby `workerd` nodes sharing the same S3/R2 bucket. After `workerd`'s ~20s lease expiry, the cloud node claims the Durable Object from the bucket with **zero lost SQLite state**, detects the tier change (`💻 laptop → ☁️ cloud`), shifts its capability profile to cloud models, and resumes the durable mission.
3. **Two-Way Phone Messaging (SMS / Email / Chat SDK)** — When the agent hits its Human-in-the-Loop approval gate (even while your laptop is closed!), it texts/emails your phone (Twilio SMS, Resend/Cloudflare Email, or Chat SDK webhook — plus an interactive built-in Phone UI). Replying **`APPROVE`** resumes Step 4 in the cloud and sends a completion receipt.

---

## Architecture

```
            Phone (SMS / Email / Chat SDK) ◄────────────────────────┐
            Browser (Live WebSocket Dashboard)                      │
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
          │ workerd-1    │◄─►│ workerd-2 / workerd-3     │  Outbound SMS / Email /
          │ :8781        │   │ :8782 / :8783  (port 7000)│  Chat SDK
          └──────┬───────┘   └─────────────┬─────────────┘
                 │                         │
                 └───────────┬─────────────┘
                             │ S3 conditional writes (If-None-Match / If-Match)
                             ▼
          ┌──────────────────────────────────────────┐
          │       Shared Object Store Bucket         │
          │ • Local Docker: RustFS                   │
          │ • Cloud: Cloudflare R2 / AWS S3 / GCS    │
          └──────────────────────────────────────────┘
```

### Durable Objects Inside `worker/src/index.ts`

All four Durable Objects use `storage: "sqlite"` and run identically on every target:

- **`TeleportAgentDO`** — Local ↔ Cloud capability-shifting AI agent with hibernatable WebSockets (`WS /api/teleport/:id/ws`), durable step alarms, and two-way SMS/Email/Chat webhooks (`POST /api/teleport/:id/inbound/:channel`).
- **`CounterDO`** — Linearizable SQLite counter proving single-leader routing (`entryNode` vs `leaderNode`, `forwarded: true`) and crash failover.
- **`AgentSessionDO`** — Stateful AI agent memory, checkpoints, and durable `storage.setAlarm()` wakeups.
- **`LockDO`** — Distributed mutex with monotonic fencing tokens (`409 Conflict` on contention) + token-bucket rate limiter.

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

### 2. Start the Connect Relay & Open the Live Dashboard

```bash
bun run relay
# Open http://localhost:8780
```

### 3. Run the Automated Verifications

```bash
# Verify "Close Your Laptop" -> Cloud Teleport -> Twilio SMS "APPROVE" -> Email Receipt
bun run verify:teleport

# Verify CounterDO, AgentSessionDO, LockDO + live leader crash failover
bun run verify:failover
```

### 4. Tear Down

```bash
bun run destroy
```

---

## Deploying to Any Cloud with Alchemy

Swap `TARGET` to target a different cloud with the exact same Durable Objects Worker:

| Target | Command | What Alchemy Provisions |
| :--- | :--- | :--- |
| **Local Docker** (default) | `TARGET=docker bun run deploy` | Private `10.77.0.0/24` network, RustFS S3 store, 1 Laptop + 2 Cloud Standby `workerd` nodes |
| **Kubernetes** (EKS/GKE/k3s) | `TARGET=kubernetes bun run deploy` | Namespace, Secret, 3-replica Deployment (`--cluster-addr=$(POD_IP):7000`), Service, NetworkPolicy |
| **AWS** | `TARGET=aws bun run deploy` | Amazon S3 bucket (native conditional writes) + cluster key + VPC node config |
| **Cloudflare** | `TARGET=cloudflare bun run deploy` | Cloudflare R2 bucket (zero-egress S3 store for hybrid clusters) |

### Optional Real Phone / Chat Environment Variables

Set any of these on your `workerd` nodes to switch from the built-in simulator to live delivery:
- **Twilio SMS:** `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM`, `PHONE_TO`
- **Resend Email:** `RESEND_API_KEY`, `EMAIL_FROM`, `EMAIL_TO`
- **Chat SDK / Slack / Telegram Webhook:** `CHAT_WEBHOOK_URL`

---

## Project Structure

```
├── alchemy.run.ts             # Unified Alchemy Stack selecting cloud target via TARGET env
├── relay/
│   └── connect-relay.ts       # T3-Code-Connect-style auto laptop -> cloud standby relay
├── infra/
│   ├── types.ts               # Shared cloud-agnostic WorkerdClusterConfig
│   ├── docker.ts              # Live 3-node cluster (laptop + 2 cloud standby + RustFS)
│   ├── kubernetes.ts          # EKS / GKE / k3s cluster (@alchemy.run/kubernetes)
│   ├── aws.ts                 # AWS S3 + VPC foundation (@alchemy.run/aws)
│   └── cloudflare.ts          # Cloudflare R2 backing (@alchemy.run/cloudflare)
├── worker/
│   ├── wrangler.jsonc         # Standard Workers config with 4 SQLite Durable Object exports
│   ├── Dockerfile             # FROM cloudflare/workerd:latest
│   └── src/index.ts           # TeleportAgentDO, CounterDO, AgentSessionDO, LockDO + Live UI
└── scripts/
    ├── verify-teleport.ts     # Automated "Close Laptop" -> Cloud Teleport -> SMS Approval test
    └── verify-cluster.ts      # Multi-node routing, alarms, mutex & live crash failover test
```

## License

Apache-2.0

# Guarantees, Security, and Limitations

Nomadic inherits its durability and clustering guarantees directly from `workerd` distributed clusters. Understanding these boundaries is required before running Nomadic outside local development.

## Durability and Failover Guarantees

- **Single-writer execution:** At most one `workerd` instance owns a Durable Object (`TeleportAgentDO` or `MachineRegistryDO`) at any time, enforced via compare-and-swap leader records (`If-None-Match: *` and `If-Match`) and monotonic fencing epochs in the shared bucket.
- **No lost acknowledged writes:** `workerd` does not acknowledge a response until the SQLite WAL frames are durably written to the object store bucket.
- **Crash failover window:** When a node stops abruptly (e.g. closing a laptop lid or container kill), its Durable Objects are unavailable until its cluster lease expires (~20 seconds). After expiry, any surviving node claims the object and restores full SQLite state from the bucket.
- **WebSocket reconnection:** When a Durable Object moves from one node to another, active WebSockets close and clients must reconnect.

## Object Store Requirements

The `WORKERD_CLUSTER_BUCKET` store must support:
1. Conditional create (`If-None-Match: *`)
2. Conditional overwrite (`If-Match`)
3. Strong read-after-write consistency
4. Strong list-after-write consistency

Supported stores: **Cloudflare R2**, **Amazon S3**, **Google Cloud Storage** (`gs://` URLs), and **RustFS** (used for local Docker clusters). `workerd` runs a startup storage probe and refuses to serve if conditional writes are not enforced.

## Security Model

- **Cluster port 7000 is unencrypted:** Run `workerd` nodes only on a private network (Docker bridge, VPC with Security Groups, Kubernetes NetworkPolicy, or Tailscale `100.64.x.x`). `workerd` refuses public cluster addresses.
- **API authentication:** Set `NOMADIC_TOKEN` to require `Authorization: Bearer <token>` on all `/api/*` routes. Set `WEBHOOK_SECRET` to enforce HMAC-SHA256 signature verification on `/api/chat/:platform/webhook`.
- **Per-account vault:** `nomadic vault` encrypts values client-side with AES-256-GCM (`SHA-256(NOMADIC_VAULT_KEY)`) before uploading to `files-sdk`. Plaintext secrets are never written to SQLite or object storage.
- **Local command execution:** `scripts/nomadic-join.ts` runs in safe dry-run mode by default. Pass `--allow-exec` only on trusted machines with `NOMADIC_TOKEN` enabled.
- **Sandboxing:** `workerd` is not a hardened multi-tenant sandbox for untrusted code. Run untrusted workloads inside a VM.

## When Not to Use Nomadic

- You need sub-millisecond global multi-region writes (every write waits for object store durability latency).
- You need `kv_namespaces` or `queues` inside a `workerd` cluster (not yet supported with `--cluster-addr`).
- You want a managed multi-tenant PaaS without operating your own bucket or private network.

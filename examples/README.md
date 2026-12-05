# Examples

Runnable Effect v4 programs demonstrating Nomadic's core workflows. Start a local dev node first with `bun run dev` (or a 3-node Docker cluster with `bun run deploy:yes`), then run any example below.

## 1. Immortal Slack Thread ([immortal-slack-thread.ts](immortal-slack-thread.ts))

Posts a Slack thread message with a `files-sdk` attachment on the `laptop` tier, continues the same thread from the `cloud` tier, and downloads the attachment back.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/immortal-slack-thread.ts
```

## 2. Multi-Machine CI Mesh ([multi-machine-ci.ts](multi-machine-ci.ts))

Registers `@macbook`, `@gpu-rig`, and `@cloud-standby`, routes a GPU eval job by capability tag, takes `@macbook` offline to trigger automatic fallback to `@cloud-standby`, and queries redacted OTel error context.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/multi-machine-ci.ts
```

## 3. Encrypted Per-Account Login Sync ([encrypted-vault-sync.ts](encrypted-vault-sync.ts))

Encrypts a credential client-side with AES-256-GCM, stores it in `files-sdk` object storage, verifies no plaintext is stored, and decrypts it cleanly.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/encrypted-vault-sync.ts
```

# Examples

Runnable Effect v4 applications demonstrating real workflows on Nomadic. Start a local dev node with `bun run dev` (or a 3-node Docker cluster with `bun run deploy:yes`), then run any example below.

## 1. Close-Your-Lid Git PR Reviewer ([close-lid-pr-reviewer.ts](close-lid-pr-reviewer.ts))

Reads your real local git repository (branch, recent commits, and last commit diff stat via `effect/process`), uploads the snapshot into `files-sdk` bound to an immortal Slack thread, then continues the review from the cloud tier with a `/run @cloud-reviewer bun run typecheck` dispatch and downloads the laptop's git snapshot from `files-sdk`.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/close-lid-pr-reviewer.ts
```

## 2. Self-Healing Test Loop ([self-healing-test-runner.ts](self-healing-test-runner.ts))

Spawns a real `nomadic-join` executor sidecar (`--allow-exec`) inside an `Effect.scoped` runtime, runs a real `bun run typecheck` on your codebase, streams live stdout, emits an OTel duration span plus a simulated downstream error with sensitive headers redacted, and prints the `d3k`-style error context timeline.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/self-healing-test-runner.ts
```

## 3. Zero-Trust Cross-Machine Secret Handoff ([zero-trust-secret-handoff.ts](zero-trust-secret-handoff.ts))

Mints a one-time pairing code to pair `@build-box` (proving replay returns `401`), encrypts a multi-key `.env` bundle client-side with AES-256-GCM into `files-sdk`, verifies zero plaintext leakage in raw object storage, rejects a wrong passphrase, and decrypts all keys cleanly for `@build-box`.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/zero-trust-secret-handoff.ts
```

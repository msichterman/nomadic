# Examples

Runnable interactive browser apps and Effect v4 agent workflows built on Nomadic.

## Interactive Browser Apps (Standalone `workerd` + SQLite Durable Objects)

These run directly in your browser with zero external databases, instant WebSocket sync across open tabs, and full SQLite persistence across restarts (and across clouds when deployed with Alchemy):

### 1. Always-On Collaborative Notes ([notes-app/src/index.ts](notes-app/src/index.ts))

A persistent multi-note workspace (`NotesSpaceDO`) backed by DO SQLite and Hibernatable WebSockets. Supports live cross-tab autosave, note search/filtering, versioned revision snapshots with one-click restore, and isolated spaces via `?space=work`.

```sh
bun run example:notes
# Open http://localhost:8791 in two browser tabs
```

### 2. Real-Time Collaborative Todo Board ([todo-app/src/index.ts](todo-app/src/index.ts))

A live collaborative todo board (`TodoBoardDO`) backed by DO SQLite and Hibernatable WebSockets. Supports instant cross-tab add/toggle/delete sync, leader node indicators, and isolated boards via `?board=sprint-1`.

```sh
bun run example:todo
# Open http://localhost:8790 in two browser tabs
```

---

## Agent Mesh & Immortal Thread Workflows (Effect v4)

Start a local dev node with `bun run dev` (or a 3-node Docker cluster with `bun run deploy:yes`), then run any workflow below:

### 3. Close-Your-Lid Git PR Reviewer ([close-lid-pr-reviewer.ts](close-lid-pr-reviewer.ts))

Reads your real local git repository (branch, recent commits, and last commit diff stat via `effect/process`), uploads the snapshot into `files-sdk` bound to an immortal Slack thread, then continues the review from the cloud tier with a `/run @cloud-reviewer bun run typecheck` dispatch and downloads the laptop's git snapshot from `files-sdk`.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/close-lid-pr-reviewer.ts
```

### 4. Self-Healing Test Loop ([self-healing-test-runner.ts](self-healing-test-runner.ts))

Spawns a real `nomadic-join` executor sidecar (`--allow-exec`) inside an `Effect.scoped` runtime, runs a real `bun run typecheck` on your codebase, streams live stdout, emits an OTel duration span plus a simulated downstream error with sensitive headers redacted, and prints the `dev3000`-style error context timeline.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/self-healing-test-runner.ts
```

### 5. Zero-Trust Cross-Machine Secret Handoff ([zero-trust-secret-handoff.ts](zero-trust-secret-handoff.ts))

Mints a one-time pairing code to pair `@build-box` (proving replay returns `401`), encrypts a multi-key `.env` bundle client-side with AES-256-GCM into `files-sdk`, verifies zero plaintext leakage in raw object storage, rejects a wrong passphrase, and decrypts all keys cleanly for `@build-box`.

```sh
NOMADIC_HUB=http://localhost:8787 bun run examples/zero-trust-secret-handoff.ts
```

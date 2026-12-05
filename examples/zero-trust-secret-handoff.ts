#!/usr/bin/env bun
/**
 * Example 3: Zero-Trust Cross-Machine Secret Handoff
 *
 * Demonstrates pairing a second machine with a one-time pairing code (rejecting
 * replay with 401), encrypting a multi-key `.env` bundle client-side with
 * AES-256-GCM into `files-sdk`, proving raw storage holds only ciphertext, and
 * decrypting it on the paired machine while rejecting a wrong passphrase.
 *
 *   NOMADIC_HUB=http://localhost:8787 bun run examples/zero-trust-secret-handoff.ts
 */

import { BunRuntime } from "@effect/platform-bun";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

class VaultError extends Schema.TaggedError<VaultError>()("VaultError", {
  message: Schema.String,
}) {}

async function deriveKey(passphrase: string): Promise<CryptoKey> {
  const hash = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(passphrase));
  return crypto.subtle.importKey("raw", hash, { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
}

async function encryptBundle(passphrase: string, secrets: Record<string, string>): Promise<string> {
  const key = await deriveKey(passphrase);
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ct = await crypto.subtle.encrypt(
    { name: "AES-GCM", iv },
    key,
    new TextEncoder().encode(JSON.stringify(secrets)),
  );
  return JSON.stringify({
    alg: "AES-256-GCM",
    iv: Buffer.from(iv).toString("base64"),
    ct: Buffer.from(ct).toString("base64"),
  });
}

async function decryptBundle(passphrase: string, envelopeJson: string): Promise<Record<string, string>> {
  const env = JSON.parse(envelopeJson) as { iv: string; ct: string };
  const key = await deriveKey(passphrase);
  const pt = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv: Buffer.from(env.iv, "base64") },
    key,
    Buffer.from(env.ct, "base64"),
  );
  return JSON.parse(new TextDecoder().decode(pt)) as Record<string, string>;
}

const program = Effect.gen(function* () {
  const hub = yield* Config.String("NOMADIC_HUB").pipe(Config.withDefault("http://localhost:8787"));
  const passphrase = yield* Config.String("NOMADIC_VAULT_KEY").pipe(Config.withDefault("zero-trust-demo-key"));

  // 1. Mint one-time pairing code and pair @build-box
  const { pairingCode } = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/machines/pair`, { method: "POST" });
      return (await r.json()) as { pairingCode: string };
    },
    catch: (e) => new VaultError({ message: String(e) }),
  });

  const paired = yield* Effect.tryPromise({
    try: () =>
      fetch(`${hub}/api/machines/register`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ machineId: "build-box", name: "Build Box", tags: ["linux", "ci"], pairingCode }),
      }),
    catch: (e) => new VaultError({ message: String(e) }),
  });
  const replay = yield* Effect.tryPromise({
    try: () =>
      fetch(`${hub}/api/machines/register`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ machineId: "rogue-box", pairingCode }),
      }),
    catch: (e) => new VaultError({ message: String(e) }),
  });
  yield* Console.log(`1. Paired @build-box with ${pairingCode} (status=${paired.status}, replay=${replay.status})`);

  // 2. Encrypt a realistic multi-key account bundle client-side and upload to files-sdk
  const secrets = {
    GITHUB_TOKEN: "ghp_nomadic_build_token_01",
    CLOUDFLARE_API_TOKEN: "cf_nomadic_deploy_token_02",
    NPM_TOKEN: "npm_nomadic_publish_token_03",
  };
  const envelope = yield* Effect.tryPromise({
    try: () => encryptBundle(passphrase, secrets),
    catch: (e) => new VaultError({ message: String(e) }),
  });

  yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/threads/vault-work/artifacts`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "ci-env.enc.json", content: envelope, contentType: "application/json" }),
      });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
    },
    catch: (e) => new VaultError({ message: String(e) }),
  });

  // 3. Verify raw blob in files-sdk is opaque ciphertext
  const raw = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/threads/vault-work/artifacts/ci-env.enc.json`);
      return (await r.json()) as { text: string };
    },
    catch: (e) => new VaultError({ message: String(e) }),
  });
  const leaks = Object.values(secrets).some((v) => raw.text.includes(v));
  yield* Console.log(`2. Uploaded 3 encrypted account secrets to files-sdk (plaintext leaked=${leaks})`);

  // 4. Verify wrong passphrase fails and right passphrase restores all 3 keys on @build-box
  const wrongKeyFailed = yield* Effect.tryPromise({
    try: () => decryptBundle("wrong-key", raw.text).then(() => false),
    catch: () => true,
  }).pipe(Effect.catch(() => Effect.succeed(true)));

  const restored = yield* Effect.tryPromise({
    try: () => decryptBundle(passphrase, raw.text),
    catch: (e) => new VaultError({ message: String(e) }),
  });

  yield* Console.log(
    `3. Wrong passphrase rejected=${wrongKeyFailed}; @build-box decrypted keys=[${Object.keys(restored).join(", ")}]`,
  );
});

BunRuntime.runMain(program);

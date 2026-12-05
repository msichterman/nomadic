#!/usr/bin/env bun
/**
 * Example 3: Encrypted Per-Account Login Sync via files-sdk
 *
 * Encrypts a credential client-side with AES-256-GCM before uploading to
 * Nomadic's files-sdk object storage, verifies the stored blob is ciphertext,
 * and decrypts it back.
 *
 *   NOMADIC_HUB=http://localhost:8787 bun run examples/encrypted-vault-sync.ts
 */

import { BunRuntime } from "@effect/platform-bun";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

class VaultExampleError extends Schema.TaggedError<VaultExampleError>()("VaultExampleError", {
  message: Schema.String,
}) {}

async function deriveKey(passphrase: string): Promise<CryptoKey> {
  const hash = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(passphrase));
  return crypto.subtle.importKey("raw", hash, { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
}

async function encrypt(passphrase: string, plaintext: string): Promise<string> {
  const key = await deriveKey(passphrase);
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ct = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, new TextEncoder().encode(plaintext));
  return JSON.stringify({
    alg: "AES-256-GCM",
    iv: Buffer.from(iv).toString("base64"),
    ct: Buffer.from(ct).toString("base64"),
  });
}

async function decrypt(passphrase: string, envelopeJson: string): Promise<string> {
  const env = JSON.parse(envelopeJson) as { iv: string; ct: string };
  const key = await deriveKey(passphrase);
  const pt = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv: Buffer.from(env.iv, "base64") },
    key,
    Buffer.from(env.ct, "base64"),
  );
  return new TextDecoder().decode(pt);
}

const program = Effect.gen(function* () {
  const hub = yield* Config.String("NOMADIC_HUB").pipe(Config.withDefault("http://localhost:8787"));
  const passphrase = yield* Config.String("NOMADIC_VAULT_KEY").pipe(Config.withDefault("example-demo-passphrase"));
  const account = "personal";
  const keyName = "github_token";
  const secretValue = "ghp_example_synced_secret";

  yield* Console.log(`1. Encrypting "${keyName}" for account "${account}" with AES-256-GCM...`);
  const ciphertext = yield* Effect.tryPromise({
    try: () => encrypt(passphrase, secretValue),
    catch: (e) => new VaultExampleError({ message: String(e) }),
  });

  yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/threads/vault-${account}/artifacts`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: `${keyName}.enc.json`,
          content: ciphertext,
          contentType: "application/json",
        }),
      });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
    },
    catch: (e) => new VaultExampleError({ message: String(e) }),
  });

  yield* Console.log("2. Fetching raw blob from files-sdk and confirming plaintext is never stored...");
  const raw = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/threads/vault-${account}/artifacts/${keyName}.enc.json`);
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      return (await r.json()) as { text: string };
    },
    catch: (e) => new VaultExampleError({ message: String(e) }),
  });

  if (raw.text.includes(secretValue)) {
    return yield* new VaultExampleError({ message: "Plaintext leaked into blob storage!" });
  }
  yield* Console.log(`   Stored envelope: ${raw.text.slice(0, 72)}...`);

  const decrypted = yield* Effect.tryPromise({
    try: () => decrypt(passphrase, raw.text),
    catch: (e) => new VaultExampleError({ message: String(e) }),
  });
  yield* Console.log(`3. Decrypted cleanly on target machine: "${decrypted}"`);
});

BunRuntime.runMain(program);

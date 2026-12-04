#!/usr/bin/env bun
/**
 * Nomadic CLI — built with native `effect/cli` + `@effect/platform-bun`.
 *
 * Subcommands:
 *   bun run nomadic -- run [--machine @name] [--tag gpu] <command>
 *   bun run nomadic -- vault set <account> <key> <value>
 *   bun run nomadic -- vault get <account> <key>
 */

import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Argument, Command, Flag } from "effect/cli";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

const hub = process.env.NOMADIC_HUB ?? "http://localhost:8780";
const token = process.env.NOMADIC_TOKEN ?? "";

function authHeaders(): Record<string, string> {
  const h: Record<string, string> = { "content-type": "application/json" };
  if (token) h.authorization = `Bearer ${token}`;
  return h;
}

async function deriveVaultKey(passphrase: string): Promise<CryptoKey> {
  const hash = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(passphrase));
  return crypto.subtle.importKey("raw", hash, { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
}

async function encryptSecret(passphrase: string, plaintext: string): Promise<string> {
  const key = await deriveVaultKey(passphrase);
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ct = await crypto.subtle.encrypt(
    { name: "AES-GCM", iv },
    key,
    new TextEncoder().encode(plaintext),
  );
  return JSON.stringify({
    alg: "AES-256-GCM",
    iv: Buffer.from(iv).toString("base64"),
    ct: Buffer.from(ct).toString("base64"),
  });
}

async function decryptSecret(passphrase: string, envelopeJson: string): Promise<string> {
  const env = JSON.parse(envelopeJson) as { iv: string; ct: string };
  const key = await deriveVaultKey(passphrase);
  const pt = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv: Buffer.from(env.iv, "base64") },
    key,
    Buffer.from(env.ct, "base64"),
  );
  return new TextDecoder().decode(pt);
}

const runCmd = Command.make(
  "run",
  {
    machine: Flag.String("machine").pipe(Flag.optional),
    tag: Flag.String("tag").pipe(Flag.optional),
    command: Argument.String("command"),
  },
  ({ machine, tag, command }) =>
    Effect.gen(function* () {
      const targetMachine = Option.getOrUndefined(machine);
      const requiredTag = Option.getOrUndefined(tag);

      const dispatched = yield* Effect.tryPromise(async () => {
        const res = await fetch(`${hub}/api/machines/dispatch`, {
          method: "POST",
          headers: authHeaders(),
          body: JSON.stringify({ targetMachine, requiredTag, command }),
        });
        if (!res.ok) throw new Error(`Dispatch failed (${res.status}): ${await res.text()}`);
        return (await res.json()) as {
          taskId: string;
          assignedMachine: string;
          fallbackUsed: boolean;
        };
      });

      yield* Console.log(
        `→ Dispatched ${dispatched.taskId} to @${dispatched.assignedMachine}${dispatched.fallbackUsed ? " (fallback)" : ""}: ${command}`,
      );

      let printed = 0;
      while (true) {
        const task = yield* Effect.tryPromise(async () => {
          const r = await fetch(`${hub}/api/machines/tasks/${dispatched.taskId}`, {
            headers: authHeaders(),
          });
          if (!r.ok) return null;
          return (await r.json()) as {
            status: string;
            chunks?: Array<{ chunk: string }>;
          };
        });
        if (task) {
          const chunks = task.chunks ?? [];
          while (printed < chunks.length) {
            process.stdout.write(chunks[printed++]!.chunk);
          }
          if (task.status === "completed" || task.status === "failed") {
            yield* Console.log(`\n✓ Task ${dispatched.taskId} ${task.status}`);
            if (task.status === "failed") {
              return yield* Effect.fail(new Error(`Task ${dispatched.taskId} failed`));
            }
            return;
          }
        }
        yield* Effect.sleep("500 millis");
      }
    }),
).pipe(Command.withDescription("Run a durable CLI command across the Nomadic mesh"));

const vaultSetCmd = Command.make(
  "set",
  {
    account: Argument.String("account"),
    key: Argument.String("key"),
    value: Argument.String("value"),
  },
  ({ account, key, value }) =>
    Effect.gen(function* () {
      const passphrase = process.env.NOMADIC_VAULT_KEY;
      if (!passphrase) {
        return yield* Effect.fail(new Error("Set NOMADIC_VAULT_KEY to encrypt per-account logins"));
      }
      const encrypted = yield* Effect.tryPromise(() => encryptSecret(passphrase, value));
      yield* Effect.tryPromise(async () => {
        const res = await fetch(`${hub}/api/threads/${encodeURIComponent(`vault-${account}`)}/artifacts`, {
          method: "POST",
          headers: authHeaders(),
          body: JSON.stringify({
            name: `${key}.enc.json`,
            content: encrypted,
            contentType: "application/json",
          }),
        });
        if (!res.ok) throw new Error(`Vault write failed (${res.status}): ${await res.text()}`);
      });
      yield* Console.log(`✓ Stored encrypted login "${key}" for account "${account}" in files-sdk`);
    }),
).pipe(Command.withDescription("Store an AES-256-GCM encrypted login per account"));

const vaultGetCmd = Command.make(
  "get",
  {
    account: Argument.String("account"),
    key: Argument.String("key"),
  },
  ({ account, key }) =>
    Effect.gen(function* () {
      const passphrase = process.env.NOMADIC_VAULT_KEY;
      if (!passphrase) {
        return yield* Effect.fail(new Error("Set NOMADIC_VAULT_KEY to decrypt per-account logins"));
      }
      const plaintext = yield* Effect.tryPromise(async () => {
        const res = await fetch(
          `${hub}/api/threads/${encodeURIComponent(`vault-${account}`)}/artifacts/${encodeURIComponent(`${key}.enc.json`)}`,
          { headers: authHeaders() },
        );
        if (!res.ok) throw new Error(`Vault read failed (${res.status}): ${await res.text()}`);
        const data = (await res.json()) as { text: string };
        return decryptSecret(passphrase, data.text);
      });
      yield* Console.log(plaintext);
    }),
).pipe(Command.withDescription("Decrypt and print an account login from files-sdk"));

const vaultCmd = Command.make("vault").pipe(
  Command.withDescription("Encrypted per-account login vault backed by files-sdk"),
  Command.withSubcommands([vaultSetCmd, vaultGetCmd]),
);

const rootCmd = Command.make("nomadic").pipe(
  Command.withDescription("Nomadic — cloud-agnostic Durable Objects CLI"),
  Command.withSubcommands([runCmd, vaultCmd]),
);

Command.run(rootCmd, { version: "1.0.0" }).pipe(
  Effect.provide(BunServices.layer),
  BunRuntime.runMain,
);

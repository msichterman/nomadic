#!/usr/bin/env bun
/**
 * Nomadic CLI — built with native `effect/cli` + `@effect/platform-bun`.
 *
 * Rex-inspired composable mesh primitives + encrypted per-account vault:
 *   bun run nomadic -- run [--label tests] [--machine @macbook] [--tag gpu] [--detach] <command>
 *   bun run nomadic -- wait <label-or-taskId>
 *   bun run nomadic -- capture <label-or-taskId>
 *   bun run nomadic -- send <label-or-taskId> <message>
 *   bun run nomadic -- events [--follow]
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

interface TaskSnapshot {
  taskId: string;
  label: string | null;
  assignedMachine: string;
  status: string;
  programStatus: string;
  chunks?: Array<{ stream: string; chunk: string }>;
  result?: unknown;
}

const fetchTask = (ref: string) =>
  Effect.tryPromise(async () => {
    const r = await fetch(`${hub}/api/machines/tasks/${encodeURIComponent(ref)}`, {
      headers: authHeaders(),
    });
    if (!r.ok) throw new Error(`Task lookup failed (${r.status}): ${await r.text()}`);
    return (await r.json()) as TaskSnapshot;
  });

const waitForTask = (ref: string, streamOutput: boolean) =>
  Effect.gen(function* () {
    let printed = 0;
    while (true) {
      const task = yield* fetchTask(ref);
      const chunks = task.chunks ?? [];
      if (streamOutput) {
        while (printed < chunks.length) {
          process.stdout.write(chunks[printed++]!.chunk);
        }
      }
      if (task.status === "completed" || task.status === "failed") {
        if (streamOutput) {
          yield* Console.log(`\n✓ ${task.label ?? task.taskId} [${task.programStatus}]`);
        }
        if (task.status === "failed") {
          return yield* Effect.fail(new Error(`Task ${task.label ?? task.taskId} failed`));
        }
        return task;
      }
      yield* Effect.sleep("500 millis");
    }
  });

const runCmd = Command.make(
  "run",
  {
    label: Flag.String("label").pipe(Flag.optional),
    machine: Flag.String("machine").pipe(Flag.optional),
    tag: Flag.String("tag").pipe(Flag.optional),
    detach: Flag.Boolean("detach").pipe(Flag.withDefault(false)),
    command: Argument.String("command"),
  },
  ({ label, machine, tag, detach, command }) =>
    Effect.gen(function* () {
      const dispatched = yield* Effect.tryPromise(async () => {
        const res = await fetch(`${hub}/api/machines/dispatch`, {
          method: "POST",
          headers: authHeaders(),
          body: JSON.stringify({
            label: Option.getOrUndefined(label),
            targetMachine: Option.getOrUndefined(machine),
            requiredTag: Option.getOrUndefined(tag),
            command,
          }),
        });
        if (!res.ok) throw new Error(`Dispatch failed (${res.status}): ${await res.text()}`);
        return (await res.json()) as {
          taskId: string;
          label: string | null;
          assignedMachine: string;
          fallbackUsed: boolean;
        };
      });

      const ref = dispatched.label ?? dispatched.taskId;
      yield* Console.log(
        `→ ${ref} (${dispatched.taskId}) on @${dispatched.assignedMachine}${dispatched.fallbackUsed ? " (fallback)" : ""}: ${command}`,
      );
      if (detach) return;
      yield* waitForTask(dispatched.taskId, true);
    }),
).pipe(Command.withDescription("Start a durable command on any machine in the mesh"));

const waitCmd = Command.make(
  "wait",
  { ref: Argument.String("ref") },
  ({ ref }) =>
    Effect.gen(function* () {
      const task = yield* waitForTask(ref, false);
      yield* Console.log(`${task.label ?? task.taskId}: ${task.programStatus}`);
    }),
).pipe(Command.withDescription("Block until a labeled task finishes and exit with its status"));

const captureCmd = Command.make(
  "capture",
  { ref: Argument.String("ref") },
  ({ ref }) =>
    Effect.gen(function* () {
      const task = yield* fetchTask(ref);
      const output = (task.chunks ?? []).map((c) => c.chunk).join("");
      if (output) {
        process.stdout.write(output.endsWith("\n") ? output : `${output}\n`);
      } else {
        yield* Console.log(`(no output yet for ${task.label ?? task.taskId} [${task.programStatus}])`);
      }
    }),
).pipe(Command.withDescription("Read back captured scrollback/output from a task"));

const sendCmd = Command.make(
  "send",
  {
    ref: Argument.String("ref"),
    message: Argument.String("message"),
  },
  ({ ref, message }) =>
    Effect.gen(function* () {
      const res = yield* Effect.tryPromise(async () => {
        const r = await fetch(`${hub}/api/machines/tasks/${encodeURIComponent(ref)}/send`, {
          method: "POST",
          headers: authHeaders(),
          body: JSON.stringify({ message, sender: "cli" }),
        });
        if (!r.ok) throw new Error(`Send failed (${r.status}): ${await r.text()}`);
        return (await r.json()) as { taskId: string; label: string | null };
      });
      yield* Console.log(`✓ Sent input to ${res.label ?? res.taskId}`);
    }),
).pipe(Command.withDescription("Send a follow-up message/input into a running session"));

const eventsCmd = Command.make(
  "events",
  {
    follow: Flag.Boolean("follow").pipe(Flag.withDefault(false)),
    source: Flag.String("source").pipe(Flag.optional),
    level: Flag.String("level").pipe(Flag.optional),
  },
  ({ follow, source, level }) =>
    Effect.gen(function* () {
      let cursor = 0;
      const src = Option.getOrUndefined(source);
      const lvl = Option.getOrUndefined(level);
      while (true) {
        const data = yield* Effect.tryPromise(async () => {
          const params = new URLSearchParams({ after: String(cursor) });
          if (src) params.set("source", src);
          if (lvl) params.set("level", lvl);
          const r = await fetch(`${hub}/api/machines/events?${params.toString()}`, {
            headers: authHeaders(),
          });
          if (!r.ok) throw new Error(`Events failed (${r.status}): ${await r.text()}`);
          return (await r.json()) as {
            cursor: number;
            events: Array<{
              id: number;
              source: string;
              level: string;
              kind: string;
              taskId: string | null;
              label: string | null;
              payload: unknown;
              createdAt: string;
            }>;
          };
        });
        cursor = Math.max(cursor, data.cursor);
        for (const ev of data.events) {
          const tag = ev.label ?? ev.taskId ?? ev.source;
          yield* Console.log(
            `${ev.createdAt.slice(11, 19)} [${ev.source}/${ev.level}] ${tag} ${ev.kind} ${JSON.stringify(ev.payload)}`,
          );
        }
        if (!follow) return;
        yield* Effect.sleep("1 second");
      }
    }),
).pipe(Command.withDescription("Stream filtered timeline events (--source, --level, --follow)"));

const errorsCmd = Command.make(
  "errors",
  {
    context: Flag.String("context").pipe(Flag.withDefault("5")),
    json: Flag.Boolean("json").pipe(Flag.withDefault(false)),
  },
  ({ context, json }) =>
    Effect.gen(function* () {
      const data = yield* Effect.tryPromise(async () => {
        const r = await fetch(`${hub}/api/machines/errors?context=${encodeURIComponent(context)}`, {
          headers: authHeaders(),
        });
        if (!r.ok) throw new Error(`Errors failed (${r.status}): ${await r.text()}`);
        return (await r.json()) as {
          cursor: number;
          count: number;
          errors: Array<{
            error: { id: number; source: string; kind: string; payload: unknown; createdAt: string };
            context: Array<{ id: number; source: string; level: string; kind: string; payload: unknown }>;
          }>;
        };
      });
      if (json) {
        yield* Console.log(JSON.stringify(data, null, 2));
        return;
      }
      if (data.count === 0) {
        yield* Console.log(`No errors recorded (cursor=${data.cursor})`);
        return;
      }
      for (const item of data.errors) {
        yield* Console.log(`\n[ERROR #${item.error.id}] ${item.error.source} ${item.error.kind} ${JSON.stringify(item.error.payload)}`);
        for (const ctx of item.context) {
          yield* Console.log(`  ctx #${ctx.id} [${ctx.source}/${ctx.level}] ${ctx.kind} ${JSON.stringify(ctx.payload)}`);
        }
      }
    }),
).pipe(Command.withDescription("Inspect errors with preceding timeline context (d3k-style)"));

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
  Command.withDescription("Nomadic — cloud-agnostic Durable Objects & multi-machine CLI"),
  Command.withSubcommands([runCmd, waitCmd, captureCmd, sendCmd, eventsCmd, errorsCmd, vaultCmd]),
);

Command.run(rootCmd, { version: "1.0.0" }).pipe(
  Effect.provide(BunServices.layer),
  BunRuntime.runMain,
);

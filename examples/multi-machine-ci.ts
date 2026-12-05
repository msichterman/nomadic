#!/usr/bin/env bun
/**
 * Example 2: Multi-Machine CI Mesh with Offline Fallback & OTel Error Context
 *
 * Run against local dev (`bun run dev`) or a 3-node cluster (`bun run deploy:yes`):
 *   NOMADIC_HUB=http://localhost:8787 bun run examples/multi-machine-ci.ts
 */

import { BunRuntime } from "@effect/platform-bun";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

class CiExampleError extends Schema.TaggedError<CiExampleError>()("CiExampleError", {
  message: Schema.String,
}) {}

const postJson = Effect.fn("CiExample.postJson")(function* <T>(url: string, body: unknown) {
  const res = yield* Effect.tryPromise({
    try: () =>
      fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      }),
    catch: (e) => new CiExampleError({ message: String(e) }),
  });
  if (!res.ok) {
    const text = yield* Effect.promise(() => res.text());
    return yield* new CiExampleError({ message: `HTTP ${res.status}: ${text}` });
  }
  return (yield* Effect.promise(() => res.json())) as T;
});

const program = Effect.gen(function* () {
  const hub = yield* Config.String("NOMADIC_HUB").pipe(Config.withDefault("http://localhost:8787"));

  yield* Console.log("1. Registering 3 machines (@macbook, @gpu-rig, @cloud-standby)...");
  for (const m of [
    { machineId: "macbook", name: "MacBook Pro", tier: "local", tags: ["macos", "repo"] },
    { machineId: "gpu-rig", name: "Linux RTX 4090", tier: "local", tags: ["linux", "gpu", "ollama"] },
    { machineId: "cloud-standby", name: "Cloud Standby", tier: "cloud", tags: ["linux", "always-on"] },
  ]) {
    yield* postJson(`${hub}/api/machines/register`, m);
  }

  yield* Console.log("2. Dispatching a capability-matched GPU eval task...");
  const gpuTask = yield* postJson<{ taskId: string; assignedMachine: string }>(`${hub}/api/machines/dispatch`, {
    label: "eval",
    requiredTag: "gpu",
    command: "ollama run qwen3 'score regression suite'",
  });
  yield* Console.log(`   Assigned ${gpuTask.taskId} to @${gpuTask.assignedMachine}`);

  yield* Console.log("3. Taking @macbook offline and dispatching a targeted @macbook test run...");
  yield* postJson(`${hub}/api/machines/register`, { machineId: "macbook", offline: true });
  const fallbackTask = yield* postJson<{ taskId: string; assignedMachine: string; fallbackUsed: boolean }>(
    `${hub}/api/machines/dispatch`,
    {
      label: "ci-tests",
      targetMachine: "@macbook",
      command: "pnpm test",
    },
  );
  yield* Console.log(
    `   Assigned ${fallbackTask.taskId} to @${fallbackTask.assignedMachine} (fallbackUsed=${fallbackTask.fallbackUsed})`,
  );

  yield* Console.log("4. Ingesting OTel telemetry spans (with secret redaction) and querying error context...");
  yield* postJson(`${hub}/api/machines/telemetry`, {
    source: "server",
    level: "info",
    name: "ci.step",
    durationMs: 42,
    attributes: { step: "migrate", apiKey: "sk_should_be_redacted" },
  });
  yield* postJson(`${hub}/api/machines/telemetry`, {
    source: "server",
    level: "error",
    name: "ci.test_failed",
    durationMs: 1204,
    attributes: { suite: "auth.test.ts", password: "should_be_redacted" },
  });

  const errors = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/machines/errors?context=2`);
      return (await r.json()) as { count: number; errors: Array<{ error: { kind: string }; context: unknown[] }> };
    },
    catch: (e) => new CiExampleError({ message: String(e) }),
  });
  yield* Console.log(`   Recorded errors: ${errors.count} (latest: ${errors.errors[errors.errors.length - 1]?.error.kind})`);
});

BunRuntime.runMain(program);

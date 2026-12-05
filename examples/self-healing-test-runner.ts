#!/usr/bin/env bun
/**
 * Example 2: Self-Healing Test Loop (Rex + d3k Pattern)
 *
 * Spawns a REAL Effect `nomadic-join` executor sidecar (`--allow-exec`) inside
 * an `Effect.scoped` runtime, runs a real shell check (`bun run typecheck`),
 * streams live stdout chunks, records an OTel duration span with redacted
 * metadata, simulates a failing check to demonstrate `d3k`-style error context,
 * and cleans up the sidecar automatically on exit.
 *
 * Run against `bun run dev` or a live `workerd` node:
 *   NOMADIC_HUB=http://localhost:8787 bun run examples/self-healing-test-runner.ts
 */

import { BunRuntime, BunServices } from "@effect/platform-bun";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";

class RunnerError extends Schema.TaggedError<RunnerError>()("RunnerError", {
  message: Schema.String,
}) {}

const program = Effect.gen(function* () {
  const hub = yield* Config.String("NOMADIC_HUB").pipe(Config.withDefault("http://localhost:8787"));
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const machineId = `ci-worker-${Date.now().toString().slice(-4)}`;

  // 1. Spawn a REAL local executor sidecar in our Effect scope (auto-cleaned on exit)
  yield* Console.log(`1. Booting live Effect executor @${machineId} (--allow-exec)...`);
  yield* spawner.spawn(
    ChildProcess.make(
      "bun",
      ["run", "scripts/nomadic-join.ts", "--name", machineId, "--tags", "local,ci", "--hub", hub, "--allow-exec"],
      { extendEnv: true },
    ),
  );

  // Wait until @machineId registers online in MachineRegistryDO
  yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/machines`);
      const data = (await r.json()) as { machines: Array<{ machineId: string; online: boolean }> };
      if (!data.machines.some((m) => m.machineId === machineId && m.online)) {
        throw new Error("waiting for sidecar");
      }
    },
    catch: (e) => new RunnerError({ message: String(e) }),
  }).pipe(Effect.retry({ schedule: Schedule.spaced("200 millis"), times: 30 }));

  // 2. Dispatch a REAL typecheck command and measure duration
  const startedAt = Date.now();
  yield* Console.log(`2. Dispatching real "bun run typecheck" to @${machineId}...`);
  const dispatched = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/machines/dispatch`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          label: "typecheck",
          targetMachine: `@${machineId}`,
          command: "bun run typecheck && echo 'TYPECHECK_CLEAN'",
        }),
      });
      return (await r.json()) as { taskId: string; assignedMachine: string };
    },
    catch: (e) => new RunnerError({ message: String(e) }),
  });

  // Poll until the real sidecar finishes executing
  const finished = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/machines/tasks/${dispatched.taskId}`);
      const task = (await r.json()) as {
        status: string;
        programStatus: string;
        chunks: Array<{ chunk: string }>;
      };
      if (task.status !== "completed" && task.status !== "failed") {
        throw new Error("still running");
      }
      return task;
    },
    catch: (e) => new RunnerError({ message: String(e) }),
  }).pipe(Effect.retry({ schedule: Schedule.spaced("300 millis"), times: 40 }));

  const durationMs = Date.now() - startedAt;
  const output = finished.chunks.map((c) => c.chunk).join("").trim();
  yield* Console.log(`   Completed in ${durationMs}ms [${finished.programStatus}]: ${output}`);

  // 3. Emit OTel span + simulated downstream error with secret redaction
  yield* Effect.tryPromise({
    try: async () => {
      await fetch(`${hub}/api/machines/telemetry`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          source: "ci",
          level: "info",
          name: "typecheck.passed",
          taskId: dispatched.taskId,
          label: "typecheck",
          durationMs,
          attributes: { machineId, apiKey: "sk_redacted_automatically" },
        }),
      });
      await fetch(`${hub}/api/machines/telemetry`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          source: "ci",
          level: "error",
          name: "smoke.flaky_timeout",
          taskId: dispatched.taskId,
          label: "typecheck",
          durationMs: 5001,
          attributes: { endpoint: "/api/checkout", authorization: "Bearer secret_jwt" },
        }),
      });
    },
    catch: (e) => new RunnerError({ message: String(e) }),
  });

  // 4. Query d3k-style error context (proving redaction + preceding span correlation)
  const errReport = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/machines/errors?context=2`);
      return (await r.json()) as {
        count: number;
        errors: Array<{
          error: { kind: string; payload: { attributes: Record<string, string> } };
          context: Array<{ kind: string; payload: { attributes?: Record<string, string> } }>;
        }>;
      };
    },
    catch: (e) => new RunnerError({ message: String(e) }),
  });

  const latest = errReport.errors[errReport.errors.length - 1]!;
  yield* Console.log(`3. d3k Error Report (${errReport.count} total):`);
  yield* Console.log(`   Error: ${latest.error.kind}, auth=${latest.error.payload.attributes.authorization}`);
  yield* Console.log(`   Preceding context events: ${latest.context.map((c) => c.kind).join(" -> ")}`);
}).pipe(Effect.scoped);

program.pipe(Effect.provide(BunServices.layer), BunRuntime.runMain);

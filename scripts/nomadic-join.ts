#!/usr/bin/env bun
/**
 * Nomadic Machine Sidecar (`bun run join`) — idiomatic Effect v4 executor node.
 *
 * Uses `effect/cli`, `effect/process` (`ChildProcessSpawner`), `Effect.acquireRelease`,
 * `Stream`, and `Schedule` so interruption cleanly unregisters the machine and terminates
 * any running child process.
 */

import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Command, Flag } from "effect/cli";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import os from "node:os";

class SidecarError extends Schema.TaggedError<SidecarError>()("SidecarError", {
  message: Schema.String,
}) {}

interface QueuedTask {
  readonly taskId: string;
  readonly command: string;
  readonly payload: unknown;
}

const joinCmd = Command.make(
  "join",
  {
    name: Flag.String("name").pipe(Flag.withDefault(os.hostname().replace(/\.local$/i, ""))),
    tier: Flag.String("tier").pipe(Flag.withDefault("local")),
    tags: Flag.String("tags").pipe(Flag.withDefault(`${os.platform()},${os.arch()}`)),
    hub: Flag.String("hub").pipe(Flag.withDefault(process.env.NOMADIC_HUB ?? "http://localhost:8780")),
    pair: Flag.String("pair").pipe(Flag.optional),
    allowExec: Flag.Boolean("allow-exec").pipe(Flag.withDefault(false)),
  },
  ({ name, tier, tags, hub, pair, allowExec }) =>
    Effect.gen(function* () {
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const machineId = name.toLowerCase().replace(/[^a-z0-9-_]/g, "-");
      const tagList = tags.split(",").map((t) => t.trim()).filter(Boolean);
      const token = process.env.NOMADIC_TOKEN ?? "";
      const pairingCode = Option.getOrUndefined(pair);

      const authHeaders = (): Record<string, string> => {
        const h: Record<string, string> = { "content-type": "application/json" };
        if (token) h.authorization = `Bearer ${token}`;
        return h;
      };

      const register = Effect.fn("Sidecar.register")(function* (offline: boolean, usePairing: boolean) {
        const res = yield* Effect.tryPromise({
          try: () =>
            fetch(`${hub}/api/machines/register`, {
              method: "POST",
              headers: authHeaders(),
              body: JSON.stringify({
                machineId,
                name,
                tier,
                tags: tagList,
                endpoint: `${os.hostname()} (${os.platform()}/${os.arch()})`,
                pairingCode: usePairing ? pairingCode : undefined,
                offline,
              }),
            }),
          catch: (e) => new SidecarError({ message: `Register request failed: ${String(e)}` }),
        });
        if (!res.ok) {
          const text = yield* Effect.promise(() => res.text());
          return yield* new SidecarError({ message: `Register failed (${res.status}): ${text}` });
        }
      });

      const sendChunk = Effect.fnUntraced(function* (taskId: string, stream: "stdout" | "stderr", chunk: string) {
        yield* Effect.tryPromise({
          try: () =>
            fetch(`${hub}/api/machines/tasks/${taskId}/chunk`, {
              method: "POST",
              headers: authHeaders(),
              body: JSON.stringify({ stream, chunk }),
            }),
          catch: () => undefined,
        }).pipe(Effect.ignore);
      });

      const completeTask = Effect.fn("Sidecar.completeTask")(function* (
        taskId: string,
        status: "completed" | "failed",
        output: Record<string, unknown>,
      ) {
        yield* Effect.tryPromise({
          try: () =>
            fetch(`${hub}/api/machines/tasks/${taskId}/complete`, {
              method: "POST",
              headers: authHeaders(),
              body: JSON.stringify({ status, output }),
            }),
          catch: (e) => new SidecarError({ message: `Complete failed: ${String(e)}` }),
        });
      });

      const executeTask = Effect.fn("Sidecar.executeTask")(function* (task: QueuedTask) {
        yield* Console.log(`[${machineId}] Executing ${task.taskId}: ${task.command}`);

        if (!allowExec) {
          const msg = `[dry-run on ${machineId} (${os.platform()}/${os.arch()})] would execute: ${task.command}`;
          yield* sendChunk(task.taskId, "stdout", `${msg}\n`);
          yield* completeTask(task.taskId, "completed", { host: os.hostname(), machineId, stdout: msg });
          yield* Console.log(`[${machineId}] ✓ Completed ${task.taskId} (dry-run)`);
          return;
        }

        const runResult = yield* Effect.gen(function* () {
          const handle = yield* spawner.spawn(
            ChildProcess.make("/bin/sh", ["-c", task.command], { extendEnv: true }),
          );
          let fullOutput = "";
          yield* handle.all.pipe(
            Stream.decodeText(),
            Stream.splitLines,
            Stream.runForEach((line) => {
              fullOutput += `${line}\n`;
              return sendChunk(task.taskId, "stdout", `${line}\n`);
            }),
          );
          const exitCode = yield* handle.exitCode;
          return { exitCode: Number(exitCode), stdout: fullOutput.trim() };
        }).pipe(
          Effect.scoped,
          Effect.catch((err) =>
            Effect.succeed({ exitCode: 1, stdout: "", error: String(err) }),
          ),
        );

        const ok = runResult.exitCode === 0;
        yield* completeTask(task.taskId, ok ? "completed" : "failed", {
          host: os.hostname(),
          machineId,
          ...runResult,
        });
        yield* Console.log(`[${machineId}] ${ok ? "✓ Completed" : "✗ Failed"} ${task.taskId}`);
      });

      // Scoped registration: automatically marks machine offline on Ctrl-C / SIGTERM
      yield* Effect.acquireRelease(
        register(false, true),
        () =>
          Console.log(`\n[${machineId}] Going offline...`).pipe(
            Effect.andThen(register(true, false)),
            Effect.ignore,
          ),
      );

      yield* Console.log(
        `✓ Joined Nomadic mesh at ${hub} as @${machineId} [tier=${tier}, tags=${tagList.join(",")}]`,
      );
      yield* Console.log(
        `  Mode: ${allowExec ? "LIVE shell execution (--allow-exec)" : "safe dry-run (pass --allow-exec to run commands)"}`,
      );

      const pollOnce = Effect.gen(function* () {
        const res = yield* Effect.tryPromise({
          try: () =>
            fetch(`${hub}/api/machines/${encodeURIComponent(machineId)}/poll`, {
              method: "POST",
              headers: authHeaders(),
            }),
          catch: () => undefined,
        });
        if (!res.ok) return;
        const data = (yield* Effect.promise(() => res.json())) as { task: QueuedTask | null };
        if (data.task) {
          yield* executeTask(data.task);
        }
      }).pipe(Effect.ignore);

      yield* pollOnce.pipe(Effect.repeat(Schedule.spaced("1 second")));
    }).pipe(Effect.scoped),
).pipe(Command.withDescription("Join this machine as a Nomadic executor sidecar"));

Command.run(joinCmd, { version: "1.0.0" }).pipe(
  Effect.provide(BunServices.layer),
  BunRuntime.runMain,
);

#!/usr/bin/env bun
/**
 * Single-command local dev loop (`bun run dev`) — idiomatic Effect v4.
 *
 * Uses `effect/cli`, `ChildProcessSpawner`, `Effect.scoped`, and `Schedule`
 * to build the Worker, start local `workerd`, wait for readiness, and join
 * this machine as an executor in one supervised scope.
 */

import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Command, Flag } from "effect/cli";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import os from "node:os";

class DevError extends Schema.TaggedError<DevError>()("DevError", {
  message: Schema.String,
}) {}

const devCmd = Command.make(
  "dev",
  {
    port: Flag.String("port").pipe(Flag.withDefault(process.env.PORT ?? "8787")),
    allowExec: Flag.Boolean("allow-exec").pipe(Flag.withDefault(false)),
  },
  ({ port, allowExec }) =>
    Effect.gen(function* () {
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const hub = `http://localhost:${port}`;

      // 1. Build Worker bundle
      const buildCode = yield* spawner.exitCode(
        ChildProcess.make("bun", ["run", "build:worker"], { stdout: "inherit", stderr: "inherit" }),
      );
      if (Number(buildCode) !== 0) {
        return yield* new DevError({ message: `build:worker failed with exit code ${buildCode}` });
      }

      // 2. Start local workerd inside the scope (auto-terminated on Ctrl-C)
      yield* Console.log(`[nomadic dev] Starting workerd on ${hub}...`);
      const workerd = yield* spawner.spawn(
        ChildProcess.make(
          "bunx",
          ["workerd", "serve", "--experimental", "./worker", "-s", `http=localhost:${port}`],
          { stdout: "inherit", stderr: "inherit", extendEnv: true },
        ),
      );

      // 3. Wait for /api/node readiness with Schedule retry
      yield* Effect.tryPromise({
        try: async () => {
          const r = await fetch(`${hub}/api/node`);
          if (!r.ok) throw new Error(`HTTP ${r.status}`);
        },
        catch: (e) => new DevError({ message: String(e) }),
      }).pipe(
        Effect.retry({ schedule: Schedule.spaced("200 millis"), times: 30 }),
      );

      // 4. Start local machine executor sidecar inside the same scope
      const joinArgs = [
        "run",
        "scripts/nomadic-join.ts",
        "--name",
        os.hostname().replace(/\.local$/i, ""),
        "--tags",
        `${os.platform()},local,dev`,
        "--hub",
        hub,
      ];
      if (allowExec) joinArgs.push("--allow-exec");

      yield* spawner.spawn(
        ChildProcess.make("bun", joinArgs, { stdout: "inherit", stderr: "inherit", extendEnv: true }),
      );

      yield* Console.log(`\n[nomadic dev] Ready! Try in another terminal:`);
      yield* Console.log(`  NOMADIC_HUB=${hub} bun run nomadic -- run --label demo "echo hello"`);
      yield* Console.log(`  NOMADIC_HUB=${hub} bun run nomadic -- events`);
      yield* Console.log(`  NOMADIC_HUB=${hub} bun run nomadic -- errors --context 5\n`);

      yield* workerd.exitCode;
    }).pipe(Effect.scoped),
).pipe(Command.withDescription("Run local workerd + machine executor in one command"));

Command.run(devCmd, { version: "1.0.0" }).pipe(
  Effect.provide(BunServices.layer),
  BunRuntime.runMain,
);

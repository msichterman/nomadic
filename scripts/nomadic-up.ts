#!/usr/bin/env bun
/**
 * Nomadic Tailscale + R2/S3 native node launcher (`bun run up`) — idiomatic Effect v4.
 */

import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Command, Flag } from "effect/cli";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

const upCmd = Command.make(
  "up",
  {
    port: Flag.String("port").pipe(Flag.withDefault(process.env.PORT ?? "8787")),
  },
  ({ port }) =>
    Effect.gen(function* () {
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

      const tailscaleIp = yield* spawner
        .string(ChildProcess.make("tailscale", ["ip", "-4"]))
        .pipe(
          Effect.map((s) => s.trim().split("\n")[0] || "127.0.0.1"),
          Effect.catch(() => Effect.succeed("127.0.0.1")),
        );

      const clusterIp = process.env.CLUSTER_IP ?? tailscaleIp;
      const bucket = process.env.WORKERD_CLUSTER_BUCKET;

      if (!bucket) {
        yield* Console.log(`Nomadic Launcher (detected IP: ${clusterIp})`);
        yield* Console.log("No WORKERD_CLUSTER_BUCKET set — starting single-node local workerd...");
        const handle = yield* spawner.spawn(
          ChildProcess.make(
            "bunx",
            ["workerd", "serve", "--experimental", "./worker", "-s", `http=localhost:${port}`],
            { stdout: "inherit", stderr: "inherit", extendEnv: true },
          ),
        );
        yield* handle.exitCode;
        return;
      }

      yield* Console.log(`Starting Nomadic workerd cluster node on ${clusterIp}:7000 (HTTP :${port})`);
      yield* Console.log(`Shared cluster bucket: ${bucket}`);
      const handle = yield* spawner.spawn(
        ChildProcess.make(
          "bunx",
          [
            "workerd",
            "serve",
            "--experimental",
            "./worker",
            "--cluster-addr",
            `${clusterIp}:7000`,
            "-s",
            `http=0.0.0.0:${port}`,
          ],
          { stdout: "inherit", stderr: "inherit", extendEnv: true },
        ),
      );
      yield* handle.exitCode;
    }).pipe(Effect.scoped),
).pipe(Command.withDescription("Start a native Tailscale + R2/S3 workerd cluster node"));

Command.run(upCmd, { version: "1.0.0" }).pipe(
  Effect.provide(BunServices.layer),
  BunRuntime.runMain,
);

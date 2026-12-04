#!/usr/bin/env bun
/**
 * Single-command local dev loop (`bun run dev`).
 *
 * Builds the Worker, starts local `workerd` on :8787, and joins this machine
 * as a local executor node in one process — zero Docker required for inner-loop dev.
 */

import { spawn } from "node:child_process";
import os from "node:os";

const port = process.env.PORT ?? "8787";
const allowExec = process.argv.includes("--allow-exec");
const hub = `http://localhost:${port}`;

// 1. Build Worker bundle
const build = Bun.spawnSync(["bun", "run", "build:worker"], { stdio: ["inherit", "inherit", "inherit"] });
if (build.exitCode !== 0) process.exit(build.exitCode ?? 1);

// 2. Start workerd
console.log(`[nomadic dev] Starting workerd on ${hub}...`);
const workerd = spawn("bunx", ["workerd", "serve", "--experimental", "./worker", "-s", `http=localhost:${port}`], {
  stdio: "inherit",
});

// Wait for workerd HTTP listener
for (let i = 0; i < 30; i++) {
  try {
    const r = await fetch(`${hub}/api/node`);
    if (r.ok) break;
  } catch {}
  await Bun.sleep(200);
}

// 3. Start local machine executor sidecar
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

const sidecar = spawn("bun", joinArgs, { stdio: "inherit" });

console.log(`\n[nomadic dev] Ready! Try in another terminal:`);
console.log(`  NOMADIC_HUB=${hub} bun run nomadic -- run --label demo "echo hello from nomadic"`);
console.log(`  NOMADIC_HUB=${hub} bun run nomadic -- events`);
console.log(`  NOMADIC_HUB=${hub} bun run nomadic -- errors --context 5\n`);

const shutdown = () => {
  sidecar.kill("SIGINT");
  workerd.kill("SIGTERM");
  process.exit(0);
};
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
workerd.on("exit", (code) => {
  sidecar.kill("SIGINT");
  process.exit(code ?? 0);
});

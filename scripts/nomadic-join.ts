#!/usr/bin/env bun
/**
 * Nomadic Machine Sidecar (`bun run join`) — T3-Connect-style local agent node.
 *
 * Run this on any computer (MacBook, Linux GPU rig, home Mac Mini, cloud VM) to
 * join a Nomadic workerd mesh over localhost or Tailscale:
 *
 *   bun run join -- --name macbook --tags macos,local,repo --hub http://localhost:8781
 *   bun run join -- --name gpu-rig --tags linux,gpu,ollama --hub http://100.64.0.10:8787
 */

import { execSync } from "node:child_process";
import os from "node:os";

function getArg(flag: string, fallback: string): string {
  const idx = process.argv.indexOf(flag);
  return idx !== -1 && process.argv[idx + 1] ? process.argv[idx + 1]! : fallback;
}

const name = getArg("--name", os.hostname());
const machineId = name.toLowerCase().replace(/[^a-z0-9-_]/g, "-");
const tier = getArg("--tier", "local");
const tags = getArg("--tags", `${os.platform()},${os.arch()}`)
  .split(",")
  .map((t) => t.trim())
  .filter(Boolean);
const hub = getArg("--hub", process.env.NOMADIC_HUB ?? "http://localhost:8780");
const allowExec = process.argv.includes("--allow-exec");

async function register(offline = false) {
  await fetch(`${hub}/api/machines/register`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      machineId,
      name,
      tier,
      tags,
      endpoint: `${os.hostname()} (${os.platform()}/${os.arch()})`,
      offline,
    }),
  });
}

async function runTask(task: { taskId: string; command: string; payload: unknown }) {
  console.log(`[${machineId}] Executing task ${task.taskId}: ${task.command}`);
  try {
    let stdout = "";
    if (allowExec) {
      stdout = execSync(task.command, { encoding: "utf8", timeout: 15_000 }).trim();
    } else {
      // Safe dry-run mode unless --allow-exec is explicitly passed
      stdout = `[dry-run on ${machineId} (${os.platform()}/${os.arch()})] would execute: ${task.command}`;
    }
    await fetch(`${hub}/api/machines/tasks/${task.taskId}/complete`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        status: "completed",
        output: { host: os.hostname(), machineId, stdout },
      }),
    });
    console.log(`[${machineId}] ✓ Completed ${task.taskId}`);
  } catch (err) {
    await fetch(`${hub}/api/machines/tasks/${task.taskId}/complete`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        status: "failed",
        output: { host: os.hostname(), machineId, error: String(err) },
      }),
    });
    console.error(`[${machineId}] ✗ Failed ${task.taskId}:`, err);
  }
}

async function main() {
  await register(false);
  console.log(`✓ Joined Nomadic mesh at ${hub} as @${machineId} [tier=${tier}, tags=${tags.join(",")}]`);
  console.log(`  Mode: ${allowExec ? "LIVE shell execution (--allow-exec)" : "safe dry-run (pass --allow-exec to run commands)"}`);

  process.on("SIGINT", async () => {
    console.log(`\n[${machineId}] Going offline...`);
    await register(true).catch(() => {});
    process.exit(0);
  });

  while (true) {
    try {
      const r = await fetch(`${hub}/api/machines/${encodeURIComponent(machineId)}/poll`, {
        method: "POST",
      });
      if (r.ok) {
        const data = (await r.json()) as {
          task: { taskId: string; command: string; payload: unknown } | null;
        };
        if (data.task) {
          await runTask(data.task);
          continue;
        }
      }
    } catch {
      // Hub temporarily unreachable during failover — keep retrying
    }
    await Bun.sleep(1500);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

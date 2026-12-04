#!/usr/bin/env bun
/**
 * Nomadic Machine Sidecar (`bun run join`) — T3-Connect-style local executor node.
 *
 * Joins any computer to a Nomadic mesh, supports one-time `--pair <code>` tokens,
 * and streams live stdout/stderr chunks back to `MachineRegistryDO`.
 *
 *   bun run join -- --name macbook --tags macos,local,repo --hub http://localhost:8780
 *   bun run join -- --name gpu-rig --tags linux,gpu --pair pair-12345678 --allow-exec
 */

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
const pairingCode = getArg("--pair", "");
const token = process.env.NOMADIC_TOKEN ?? "";
const allowExec = process.argv.includes("--allow-exec");

function authHeaders(): Record<string, string> {
  const h: Record<string, string> = { "content-type": "application/json" };
  if (token) h.authorization = `Bearer ${token}`;
  return h;
}

async function register(offline = false, usePairing = false) {
  const res = await fetch(`${hub}/api/machines/register`, {
    method: "POST",
    headers: authHeaders(),
    body: JSON.stringify({
      machineId,
      name,
      tier,
      tags,
      endpoint: `${os.hostname()} (${os.platform()}/${os.arch()})`,
      pairingCode: usePairing && pairingCode ? pairingCode : undefined,
      offline,
    }),
  });
  if (!res.ok) {
    throw new Error(`Register failed (${res.status}): ${await res.text()}`);
  }
}

async function sendChunk(taskId: string, stream: "stdout" | "stderr", chunk: string) {
  await fetch(`${hub}/api/machines/tasks/${taskId}/chunk`, {
    method: "POST",
    headers: authHeaders(),
    body: JSON.stringify({ stream, chunk }),
  }).catch(() => {});
}

async function runTask(task: { taskId: string; command: string; payload: unknown }) {
  console.log(`[${machineId}] Executing ${task.taskId}: ${task.command}`);
  try {
    let fullOutput = "";
    if (allowExec) {
      const proc = Bun.spawn(["/bin/sh", "-c", task.command], {
        stdout: "pipe",
        stderr: "pipe",
      });
      const decoder = new TextDecoder();
      const pump = async (
        reader: { read(): Promise<{ done: boolean; value?: Uint8Array }> },
        stream: "stdout" | "stderr",
      ) => {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          const text = decoder.decode(value, { stream: true });
          fullOutput += text;
          await sendChunk(task.taskId, stream, text);
        }
      };
      await Promise.all([
        pump(proc.stdout.getReader(), "stdout"),
        pump(proc.stderr.getReader(), "stderr"),
      ]);
      const exitCode = await proc.exited;
      await fetch(`${hub}/api/machines/tasks/${task.taskId}/complete`, {
        method: "POST",
        headers: authHeaders(),
        body: JSON.stringify({
          status: exitCode === 0 ? "completed" : "failed",
          output: { host: os.hostname(), machineId, exitCode, stdout: fullOutput.trim() },
        }),
      });
    } else {
      const msg = `[dry-run on ${machineId} (${os.platform()}/${os.arch()})] would execute: ${task.command}`;
      await sendChunk(task.taskId, "stdout", msg + "\n");
      await fetch(`${hub}/api/machines/tasks/${task.taskId}/complete`, {
        method: "POST",
        headers: authHeaders(),
        body: JSON.stringify({
          status: "completed",
          output: { host: os.hostname(), machineId, stdout: msg },
        }),
      });
    }
    console.log(`[${machineId}] ✓ Completed ${task.taskId}`);
  } catch (err) {
    await fetch(`${hub}/api/machines/tasks/${task.taskId}/complete`, {
      method: "POST",
      headers: authHeaders(),
      body: JSON.stringify({
        status: "failed",
        output: { host: os.hostname(), machineId, error: String(err) },
      }),
    });
    console.error(`[${machineId}] ✗ Failed ${task.taskId}:`, err);
  }
}

async function main() {
  await register(false, true);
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
        headers: authHeaders(),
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
    await Bun.sleep(1000);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

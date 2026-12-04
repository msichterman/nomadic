#!/usr/bin/env bun
/**
 * End-to-end verification of Nomadic's Immortal Thread:
 *  - `chat` SDK StateAdapter backed by Durable Object SQLite (zero Redis!)
 *  - `files-sdk` (s3-fetch) Effect BlobStore for cloud-agnostic artifacts
 *  - Laptop (workerd-1) -> Close Lid -> Cloud Standby (workerd-2) takeover
 */

import { execSync } from "node:child_process";

const LAPTOP = { http: "http://localhost:8781", ready: "http://localhost:17001/ready" };
const CLOUD = { http: "http://localhost:8782", ready: "http://localhost:17002/ready" };

function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(`ASSERTION FAILED: ${msg}`);
}

async function waitForReady() {
  const deadline = Date.now() + 45_000;
  while (Date.now() < deadline) {
    const ok = await Promise.all(
      [LAPTOP.ready, CLOUD.ready].map(async (u) => {
        try {
          return (await fetch(u)).ok;
        } catch {
          return false;
        }
      }),
    );
    if (ok.every(Boolean)) return;
    await Bun.sleep(1000);
  }
  throw new Error("Timed out waiting for laptop & cloud workerd nodes");
}

async function main() {
  console.log("=== Nomadic Immortal Thread Verification (chat SDK + files-sdk) ===\n");
  await waitForReady();

  const threadId = `slack-C01-${Date.now()}`;

  // 1. Turn 1 in Slack thread on LAPTOP + upload artifact via files-sdk
  console.log(`1. Posting Turn 1 to Slack thread "${threadId}" on LAPTOP (with files-sdk attachment)...`);
  const turn1 = (await (
    await fetch(`${LAPTOP.http}/api/chat/slack/webhook`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-compute-tier": "laptop" },
      body: JSON.stringify({
        threadId,
        sender: "matt@slack",
        text: "Investigate prod latency and attach the trace",
        attachment: {
          name: "trace.txt",
          content: "p99=142ms region=us-east-1 captured-on=laptop",
          contentType: "text/plain",
        },
      }),
    })
  ).json()) as {
    subscribed: boolean;
    activeTier: string;
    leaderNode: string;
    turnCount: number;
    artifactKey: string | null;
    reply: string;
  };

  assert(turn1.subscribed === true, "Thread must be subscribed in SQLite chat StateAdapter");
  assert(turn1.activeTier === "laptop" && turn1.turnCount === 1, "Turn 1 must execute on laptop");
  assert(turn1.artifactKey === `artifacts/${threadId}/trace.txt`, "Artifact must be stored via files-sdk");
  console.log(`   ✓ Turn 1 on LAPTOP (${turn1.leaderNode}): ${turn1.reply}`);
  console.log(`   ✓ Artifact uploaded via files-sdk/s3-fetch -> ${turn1.artifactKey}`);

  // 2. Close laptop lid!
  const laptopContainer = execSync(
    `docker ps --filter "publish=8781" --format "{{.Names}}"`,
    { encoding: "utf8" },
  ).trim();
  assert(laptopContainer, "Could not find laptop container on port 8781");

  console.log(`\n2. Closing laptop lid (stopping ${laptopContainer})...`);
  execSync(`docker stop -t 0 ${laptopContainer}`, { stdio: "ignore" });

  // 3. Reply in the EXACT SAME Slack thread from phone -> routed to CLOUD standby
  console.log("3. Replying in the exact same Slack thread from phone -> CLOUD standby claiming lease (~22s)...");
  interface Turn2Result {
    subscribed: boolean;
    teleported: boolean;
    activeTier: string;
    leaderNode: string;
    turnCount: number;
    teleportCount: number;
    reply: string;
  }
  let turn2: Turn2Result | null = null;

  const deadline = Date.now() + 50_000;
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`${CLOUD.http}/api/chat/slack/webhook`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-compute-tier": "cloud" },
        body: JSON.stringify({
          threadId,
          sender: "matt@phone",
          text: "Did you see the trace? Go ahead and apply the fix.",
        }),
        signal: AbortSignal.timeout(5000),
      });
      if (r.ok) {
        turn2 = (await r.json()) as Turn2Result;
        break;
      }
    } catch {
      // Expected while laptop lease expires
    }
    await Bun.sleep(2000);
  }

  assert(turn2 !== null, "Cloud standby did not claim thread lease");
  const resolvedTurn2: Turn2Result = turn2;
  assert(resolvedTurn2.leaderNode !== turn1.leaderNode, "Cloud node must have a new leader process");
  assert(resolvedTurn2.subscribed === true, "Chat SDK subscription must survive teleport in SQLite");
  assert(resolvedTurn2.teleported === true && resolvedTurn2.teleportCount === 1, "Teleport must be detected");
  assert(resolvedTurn2.turnCount === 2, `Expected turnCount=2 (zero lost history), got ${resolvedTurn2.turnCount}`);
  console.log(`   ✓ Turn 2 on CLOUD (${resolvedTurn2.leaderNode}): ${resolvedTurn2.reply}`);

  // 4. Read back the files-sdk artifact from CLOUD node (proving cross-tier blob portability!)
  const artifact = (await (
    await fetch(`${CLOUD.http}/api/threads/${threadId}/artifacts/trace.txt?platform=slack`, {
      headers: { "x-compute-tier": "cloud" },
    })
  ).json()) as { text: string; leaderNode: string };
  assert(
    artifact.text.includes("captured-on=laptop"),
    `Expected artifact from laptop via files-sdk, got: ${artifact.text}`,
  );
  console.log(`   ✓ Cloud node (${artifact.leaderNode}) downloaded laptop artifact via files-sdk: "${artifact.text}"`);

  // 5. Re-open laptop
  console.log(`\n4. Opening laptop lid (restarting ${laptopContainer})...`);
  execSync(`docker start ${laptopContainer}`, { stdio: "ignore" });

  console.log("\nAll Immortal Thread (chat SDK + files-sdk) checks passed! 🎉");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

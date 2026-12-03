#!/usr/bin/env bun
/**
 * End-to-end verification of the "Close Your Laptop" Local <-> Cloud
 * Teleporting AI Agent + Phone Approval (SMS / Email / Chat SDK).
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

interface TeleportState {
  activeTier: string;
  leaderNode: string;
  mission: { status: string; teleport_count: number; last_tier: string };
  steps: Array<{ step_index: number; name: string; status: string; executed_on_tier: string | null; capability_profile: string | null }>;
  phoneMessages: Array<{ direction: string; channel: string; body: string }>;
}

async function main() {
  console.log("=== Nomadic 'Close Your Laptop' Teleport + Phone Verification ===\n");
  await waitForReady();

  const sessionId = `teleport-${Date.now()}`;

  // 1. Start mission on LAPTOP node
  console.log(`1. Starting mission (${sessionId}) on LAPTOP node...`);
  const started = (await (
    await fetch(`${LAPTOP.http}/api/teleport/${sessionId}/start`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-compute-tier": "laptop" },
      body: JSON.stringify({ goal: "Ship Nomadic v2 release" }),
    })
  ).json()) as TeleportState;

  const laptopLeader = started.leaderNode;
  const step0 = started.steps[0];
  assert(step0 && step0.status === "completed" && step0.executed_on_tier === "laptop", "Step 1 must complete on laptop");
  console.log(`   ✓ Step 1 completed on LAPTOP (${laptopLeader}) using [${step0.capability_profile}]`);

  // 2. Close the laptop lid! (Stop the laptop container)
  const laptopContainer = execSync(
    `docker ps --filter "publish=8781" --format "{{.Names}}"`,
    { encoding: "utf8" },
  ).trim();
  assert(laptopContainer, "Could not find laptop Docker container on port 8781");

  console.log(`\n2. Closing laptop lid (stopping ${laptopContainer})...`);
  execSync(`docker stop -t 0 ${laptopContainer}`, { stdio: "ignore" });

  // 3. Wait for cloud standby to claim lease & advance durable steps to phone approval
  console.log("3. Waiting for CLOUD standby node to claim lease from bucket (~22s)...");
  let cloudState: TeleportState | null = null;
  const deadline = Date.now() + 50_000;
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`${CLOUD.http}/api/teleport/${sessionId}`, {
        headers: { "x-compute-tier": "cloud" },
        signal: AbortSignal.timeout(5000),
      });
      if (r.ok) {
        const s = (await r.json()) as TeleportState;
        if (s.leaderNode !== laptopLeader) {
          cloudState = s;
          if (s.mission.status === "waiting_approval") break;
        }
      }
    } catch {
      // Expected while lease expires
    }
    await Bun.sleep(2000);
  }

  assert(cloudState !== null, "Cloud standby did not claim Durable Object lease");
  // If alarm hasn't reached waiting_approval yet, step it forward on cloud
  while (cloudState.mission.status === "running") {
    cloudState = (await (
      await fetch(`${CLOUD.http}/api/teleport/${sessionId}/step`, {
        method: "POST",
        headers: { "x-compute-tier": "cloud" },
      })
    ).json()) as TeleportState;
  }

  assert(cloudState.mission.teleport_count >= 1, "Expected teleport_count >= 1");
  assert(cloudState.mission.status === "waiting_approval", `Expected waiting_approval, got ${cloudState.mission.status}`);
  assert(
    cloudState.phoneMessages.some((m) => m.direction === "outbound" && m.channel === "sms"),
    "Expected outbound SMS approval prompt",
  );
  console.log(`   ✓ Teleported to CLOUD (${cloudState.leaderNode})! teleport_count=${cloudState.mission.teleport_count}`);
  console.log(`   ✓ Cloud node paused at Step 3 & sent outbound SMS to phone`);

  // 4. Reply "APPROVE" via Twilio-compatible SMS webhook while laptop is STILL closed!
  console.log("\n4. Replying 'APPROVE' from phone via inbound SMS webhook (laptop still closed)...");
  const smsRes = await fetch(`${CLOUD.http}/api/teleport/${sessionId}/inbound/sms`, {
    method: "POST",
    headers: {
      "content-type": "application/x-www-form-urlencoded",
      "x-compute-tier": "cloud",
    },
    body: new URLSearchParams({ From: "+15550199", Body: "APPROVE" }).toString(),
  });
  const twiml = await smsRes.text();
  assert(smsRes.ok && twiml.includes("<Response><Message>"), `Expected TwiML response, got: ${twiml}`);
  console.log(`   ✓ SMS webhook returned TwiML: ${twiml}`);

  const finalState = (await (
    await fetch(`${CLOUD.http}/api/teleport/${sessionId}`, {
      headers: { "x-compute-tier": "cloud" },
    })
  ).json()) as TeleportState;

  assert(finalState.mission.status === "completed", `Expected mission completed, got ${finalState.mission.status}`);
  assert(
    finalState.phoneMessages.some((m) => m.direction === "outbound" && m.channel === "email"),
    "Expected outbound email completion receipt",
  );
  console.log("   ✓ Step 4 completed on CLOUD & sent Email completion receipt!");

  // 5. Re-open laptop lid
  console.log(`\n5. Opening laptop lid (restarting ${laptopContainer})...`);
  execSync(`docker start ${laptopContainer}`, { stdio: "ignore" });

  console.log("\nAll teleport + phone messaging checks passed! 🎉");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

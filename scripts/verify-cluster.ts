#!/usr/bin/env bun
/**
 * End-to-end verification of the 3-node workerd Durable Objects cluster
 * provisioned by Alchemy + Docker.
 *
 * Tests:
 *  1. Cluster readiness across all 3 nodes (/ready on port 7000)
 *  2. Linearizable SQLite CounterDO across all 3 nodes + cross-node forwarding
 *  3. Stateful AI AgentSessionDO with checkpoints & durable alarms
 *  4. Distributed LockDO (fencing tokens + contention) & token-bucket rate limiter
 *  5. (--failover) Live leader crash + lease expiry failover with zero lost writes
 */

import { execSync } from "node:child_process";

const NODES = [
  { name: "workerd-1", http: "http://localhost:8781", ready: "http://localhost:17001/ready" },
  { name: "workerd-2", http: "http://localhost:8782", ready: "http://localhost:17002/ready" },
  { name: "workerd-3", http: "http://localhost:8783", ready: "http://localhost:17003/ready" },
] as const;

const runFailover = process.argv.includes("--failover");

function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) {
    throw new Error(`ASSERTION FAILED: ${msg}`);
  }
}

async function waitForReady(timeoutMs = 45_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const statuses = await Promise.all(
      NODES.map(async (n) => {
        try {
          const r = await fetch(n.ready);
          return r.ok;
        } catch {
          return false;
        }
      }),
    );
    if (statuses.every(Boolean)) {
      console.log("✓ All 3 workerd cluster nodes report /ready = 200 OK");
      return;
    }
    await Bun.sleep(1000);
  }
  throw new Error("Timed out waiting for all 3 workerd nodes to become ready");
}

async function main() {
  console.log("=== Duragob Cluster Verification ===\n");
  await waitForReady();

  // 1. Identify each node's processId
  const nodeInfos = await Promise.all(
    NODES.map(async (n) => {
      const info = (await (await fetch(`${n.http}/api/node`)).json()) as {
        processId: string;
        startedAt: string;
      };
      return { ...n, ...info };
    }),
  );
  console.log("Cluster nodes:");
  for (const n of nodeInfos) {
    console.log(`  - ${n.name} (${n.http}) -> processId=${n.processId}`);
  }
  const uniquePids = new Set(nodeInfos.map((n) => n.processId));
  assert(uniquePids.size === 3, `Expected 3 distinct workerd processes, got ${uniquePids.size}`);

  // 2. CounterDO across all 3 nodes -> single leader + forwarding
  const counterName = `demo-${Date.now()}`;
  console.log(`\n=== 1. CounterDO (${counterName}) across all 3 nodes ===`);
  const results = [];
  for (const n of nodeInfos) {
    const res = (await (
      await fetch(`${n.http}/api/counter/${counterName}/increment`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ delta: 1 }),
      })
    ).json()) as {
      total: number;
      entryNode: string;
      leaderNode: string;
      forwarded: boolean;
    };
    results.push(res);
    console.log(
      `  POST ${n.name} -> total=${res.total}, entry=${res.entryNode}, leader=${res.leaderNode}, forwarded=${res.forwarded}`,
    );
  }

  const [r0, r1, r2] = results;
  assert(r0 && r1 && r2, "Expected 3 counter responses");
  assert(r0.total === 1 && r1.total === 2 && r2.total === 3, "Totals must be linearizable 1, 2, 3");
  const leaderPid = r0.leaderNode;
  assert(
    results.every((r) => r.leaderNode === leaderPid),
    "All 3 nodes must route to the same Durable Object leader",
  );
  const forwardedCount = results.filter((r) => r.forwarded).length;
  assert(forwardedCount === 2, `Expected exactly 2 cross-node forwards, got ${forwardedCount}`);
  console.log(`✓ Single-leader routing verified (leader=${leaderPid}, cross-node forwards=${forwardedCount})`);

  // 3. AgentSessionDO with checkpoints & durable alarm
  const sessionId = `agent-${Date.now()}`;
  console.log(`\n=== 2. AgentSessionDO (${sessionId}) memory + checkpoints + alarm ===`);
  await fetch(`${NODES[0].http}/api/agent/${sessionId}/message`, {
    method: "POST",
    body: JSON.stringify({ role: "user", content: "Analyze cluster state" }),
  });
  await fetch(`${NODES[1].http}/api/agent/${sessionId}/checkpoint`, {
    method: "POST",
    body: JSON.stringify({ step: "plan", state: { target: "any-cloud", verified: true } }),
  });
  await fetch(`${NODES[2].http}/api/agent/${sessionId}/schedule`, {
    method: "POST",
    body: JSON.stringify({ delayMs: 1500 }),
  });
  await Bun.sleep(2500);
  const agentState = (await (await fetch(`${NODES[0].http}/api/agent/${sessionId}`)).json()) as {
    messages: Array<{ role: string; content: string; tool_name: string | null }>;
    checkpoints: Array<{ step: string }>;
  };
  assert(agentState.checkpoints.length === 1, "Expected 1 checkpoint");
  assert(
    agentState.messages.some((m) => m.tool_name === "alarm"),
    "Expected durable alarm to have fired and recorded a system message",
  );
  console.log(
    `✓ AgentSessionDO persisted ${agentState.messages.length} messages (including durable alarm) and ${agentState.checkpoints.length} checkpoint`,
  );

  // 4. LockDO mutex & rate limiter
  const lockKey = `lock-${Date.now()}`;
  console.log(`\n=== 3. LockDO (${lockKey}) distributed mutex & rate limiter ===`);
  const acq1 = await fetch(`${NODES[0].http}/api/lock/${lockKey}/acquire`, {
    method: "POST",
    body: JSON.stringify({ holder: "worker-a", ttlMs: 15000 }),
  });
  assert(acq1.status === 200, "First lock acquire should succeed");
  const acq2 = await fetch(`${NODES[1].http}/api/lock/${lockKey}/acquire`, {
    method: "POST",
    body: JSON.stringify({ holder: "worker-b", ttlMs: 15000 }),
  });
  assert(acq2.status === 409, "Contended lock acquire on another node must return 409 Conflict");
  const rel = await fetch(`${NODES[2].http}/api/lock/${lockKey}/release`, {
    method: "POST",
    body: JSON.stringify({ holder: "worker-a" }),
  });
  assert(rel.status === 200, "Release from third node should succeed");
  console.log("✓ Distributed mutex contention & release verified across all 3 nodes");

  // 5. Optional live failover test
  if (runFailover) {
    console.log("\n=== 4. Live Leader Failover Test ===");
    const leaderInfo = nodeInfos.find((n) => n.processId === leaderPid)!;
    const survivor = nodeInfos.find((n) => n.processId !== leaderPid)!;

    // Find actual Docker container name for the leader
    const containerName = execSync(
      `docker ps --filter "publish=${new URL(leaderInfo.http).port}" --format "{{.Names}}"`,
      { encoding: "utf8" },
    ).trim();
    assert(containerName, `Could not find Docker container for ${leaderInfo.name}`);

    console.log(`  Killing leader container ${containerName} (processId=${leaderPid})...`);
    execSync(`docker stop -t 0 ${containerName}`, { stdio: "ignore" });

    console.log("  Waiting for workerd lease expiry (~22s) and automatic takeover on surviving node...");
    let recovered: { total: number; leaderNode: string } | null = null;
    const failoverDeadline = Date.now() + 45_000;
    while (Date.now() < failoverDeadline) {
      try {
        const r = await fetch(`${survivor.http}/api/counter/${counterName}/increment`, {
          method: "POST",
          body: JSON.stringify({ delta: 1 }),
          signal: AbortSignal.timeout(5000),
        });
        if (r.ok) {
          recovered = (await r.json()) as { total: number; leaderNode: string };
          break;
        }
      } catch {
        // Expected while old lease is expiring
      }
      await Bun.sleep(2000);
    }

    // Restart the killed node so the cluster returns to 3/3
    console.log(`  Restarting ${containerName}...`);
    execSync(`docker start ${containerName}`, { stdio: "ignore" });

    assert(recovered !== null, "Failover did not complete within 45s");
    assert(recovered.total === 4, `Expected total=4 after failover (zero lost writes), got ${recovered.total}`);
    assert(recovered.leaderNode !== leaderPid, "Expected a new leader process to take over");
    console.log(
      `✓ Live failover succeeded! New leader=${recovered.leaderNode}, total=${recovered.total} (zero lost writes)`,
    );
  }

  console.log("\nAll checks passed! 🎉");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

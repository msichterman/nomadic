#!/usr/bin/env bun
/**
 * End-to-end verification of Nomadic's Multi-Machine Agent Mesh (T3 Connect style):
 *  1. Registers 3 machines (@macbook, @gpu-rig, @cloud-standby) across 3 workerd nodes
 *  2. Dispatches a capability-matched GPU task -> routed to @gpu-rig, polled & completed
 *  3. Dispatches a targeted @macbook task -> routed to @macbook while online
 *  4. Marks @macbook offline (laptop closed) -> same dispatch auto-falls back to @cloud-standby
 */

const NODES = [
  { name: "workerd-1", http: "http://localhost:8781", ready: "http://localhost:17001/ready" },
  { name: "workerd-2", http: "http://localhost:8782", ready: "http://localhost:17002/ready" },
  { name: "workerd-3", http: "http://localhost:8783", ready: "http://localhost:17003/ready" },
] as const;

function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(`ASSERTION FAILED: ${msg}`);
}

async function waitForReady() {
  const deadline = Date.now() + 45_000;
  while (Date.now() < deadline) {
    const ok = await Promise.all(
      NODES.map(async (n) => {
        try {
          return (await fetch(n.ready)).ok;
        } catch {
          return false;
        }
      }),
    );
    if (ok.every(Boolean)) return;
    await Bun.sleep(1000);
  }
  throw new Error("Timed out waiting for all 3 workerd nodes");
}

async function main() {
  console.log("=== Nomadic Multi-Machine Agent Mesh Verification ===\n");
  await waitForReady();

  // 1. Register 3 computers via 3 different workerd nodes (all route to global MachineRegistryDO!)
  const machines = [
    { node: NODES[0], machineId: "macbook", name: "MacBook Pro", tier: "local", tags: ["macos", "repo", "local"] },
    { node: NODES[1], machineId: "gpu-rig", name: "Linux RTX 4090", tier: "local", tags: ["linux", "gpu", "ollama"] },
    { node: NODES[2], machineId: "cloud-standby", name: "Hetzner Cloud", tier: "cloud", tags: ["linux", "always-on"] },
  ];

  for (const m of machines) {
    const r = (await (
      await fetch(`${m.node.http}/api/machines/register`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(m),
      })
    ).json()) as { ok: boolean; leaderNode: string; forwarded: boolean };
    assert(r.ok, `Failed to register ${m.machineId}`);
    console.log(`  ✓ Registered @${m.machineId} via ${m.node.name} (leader=${r.leaderNode}, forwarded=${r.forwarded})`);
  }

  // 2. Dispatch GPU task by capability tag -> routes to @gpu-rig
  const gpuDispatch = (await (
    await fetch(`${NODES[0].http}/api/machines/dispatch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ requiredTag: "gpu", command: "ollama run qwen3 'summarize diff'" }),
    })
  ).json()) as { taskId: string; assignedMachine: string; fallbackUsed: boolean };
  assert(gpuDispatch.assignedMachine === "gpu-rig" && !gpuDispatch.fallbackUsed, "GPU task must route to @gpu-rig");
  console.log(`\n✓ Tag-matched GPU dispatch -> assigned to @${gpuDispatch.assignedMachine} (${gpuDispatch.taskId})`);

  // Sidecar on @gpu-rig polls & completes the task
  const polled = (await (
    await fetch(`${NODES[1].http}/api/machines/gpu-rig/poll`, { method: "POST" })
  ).json()) as { task: { taskId: string; command: string } | null };
  assert(polled.task?.taskId === gpuDispatch.taskId, "@gpu-rig sidecar must receive its queued task");

  await fetch(`${NODES[2].http}/api/machines/tasks/${gpuDispatch.taskId}/complete`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ status: "completed", output: { summary: "3 files changed, 0 regressions" } }),
  });

  const completed = (await (
    await fetch(`${NODES[0].http}/api/machines/tasks/${gpuDispatch.taskId}`)
  ).json()) as { status: string; result: { summary: string } };
  assert(completed.status === "completed" && completed.result.summary.includes("0 regressions"), "Task result must be readable from any node");
  console.log(`✓ @gpu-rig sidecar polled & completed ${gpuDispatch.taskId} -> "${completed.result.summary}"`);

  // 3. Targeted @macbook dispatch while online
  const macDispatch = (await (
    await fetch(`${NODES[2].http}/api/machines/dispatch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ targetMachine: "@macbook", command: "git status" }),
    })
  ).json()) as { assignedMachine: string; fallbackUsed: boolean };
  assert(macDispatch.assignedMachine === "macbook" && !macDispatch.fallbackUsed, "Must route to @macbook while online");
  console.log(`✓ Targeted @macbook dispatch while online -> @${macDispatch.assignedMachine}`);

  // 4. Mark @macbook offline (lid closed!) -> same targeted dispatch auto-falls back to @cloud-standby
  await fetch(`${NODES[0].http}/api/machines/register`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ machineId: "macbook", name: "MacBook Pro", tier: "local", tags: ["macos"], offline: true }),
  });

  const fallbackDispatch = (await (
    await fetch(`${NODES[1].http}/api/machines/dispatch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ targetMachine: "@macbook", command: "bun test" }),
    })
  ).json()) as { assignedMachine: string; fallbackUsed: boolean };
  assert(
    fallbackDispatch.assignedMachine === "cloud-standby" && fallbackDispatch.fallbackUsed === true,
    `Expected fallback to @cloud-standby, got @${fallbackDispatch.assignedMachine}`,
  );
  console.log(
    `✓ @macbook went offline -> targeted dispatch auto-fell back to @${fallbackDispatch.assignedMachine} (fallbackUsed=true)`,
  );

  console.log("\nAll Multi-Machine Agent Mesh checks passed! 🎉");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

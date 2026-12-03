#!/usr/bin/env bun
/**
 * T3-Code-Connect-style front-door relay for Nomadic.
 *
 * Exposes one permanent local/public entry point (default http://localhost:8780):
 *  - Automatically routes to the LAPTOP workerd node (workerd-1, :8781) while
 *    its /ready probe is healthy (free local compute + local tools).
 *  - The instant you "close your laptop" (workerd-1 stops), transparently
 *    routes traffic to the CLOUD STANDBY workerd nodes (:8782, :8783), which
 *    claim the Durable Object lease from the shared bucket and keep going.
 */

const PORT = Number(process.env.RELAY_PORT ?? "8780");

const LAPTOP = {
  id: "laptop",
  tier: "laptop" as const,
  http: process.env.LAPTOP_URL ?? "http://localhost:8781",
  ready: process.env.LAPTOP_READY_URL ?? "http://localhost:17001/ready",
};

const CLOUD_NODES = [
  {
    id: "cloud-1",
    tier: "cloud" as const,
    http: process.env.CLOUD_1_URL ?? "http://localhost:8782",
    ready: process.env.CLOUD_1_READY_URL ?? "http://localhost:17002/ready",
  },
  {
    id: "cloud-2",
    tier: "cloud" as const,
    http: process.env.CLOUD_2_URL ?? "http://localhost:8783",
    ready: process.env.CLOUD_2_READY_URL ?? "http://localhost:17003/ready",
  },
];

async function isHealthy(readyUrl: string): Promise<boolean> {
  try {
    const r = await fetch(readyUrl, { signal: AbortSignal.timeout(800) });
    return r.ok;
  } catch {
    return false;
  }
}

async function pickTarget() {
  if (await isHealthy(LAPTOP.ready)) return LAPTOP;
  for (const node of CLOUD_NODES) {
    if (await isHealthy(node.ready)) return node;
  }
  return CLOUD_NODES[0]!;
}

const server = Bun.serve({
  port: PORT,
  async fetch(req) {
    const url = new URL(req.url);

    if (url.pathname === "/_connect/status") {
      const [laptopUp, ...cloudUp] = await Promise.all([
        isHealthy(LAPTOP.ready),
        ...CLOUD_NODES.map((n) => isHealthy(n.ready)),
      ]);
      return Response.json({
        activeTier: laptopUp ? "laptop" : "cloud",
        laptop: { ...LAPTOP, healthy: laptopUp },
        cloud: CLOUD_NODES.map((n, i) => ({ ...n, healthy: cloudUp[i] })),
      });
    }

    const target = await pickTarget();
    const upstreamUrl = new URL(url.pathname + url.search, target.http);
    const headers = new Headers(req.headers);
    headers.set("x-compute-tier", target.tier);
    headers.set("x-relay-target", target.id);

    try {
      const res = await fetch(upstreamUrl, {
        method: req.method,
        headers,
        body: req.method === "GET" || req.method === "HEAD" ? undefined : req.body,
      });
      const outHeaders = new Headers(res.headers);
      outHeaders.set("x-compute-tier", target.tier);
      outHeaders.set("x-relay-target", target.id);
      return new Response(res.body, {
        status: res.status,
        statusText: res.statusText,
        headers: outHeaders,
      });
    } catch (err) {
      return Response.json(
        { error: "All cluster nodes unreachable", detail: String(err) },
        { status: 503 },
      );
    }
  },
});

console.log(`Nomadic Connect Relay listening on http://localhost:${server.port}`);
console.log(`  Primary (laptop): ${LAPTOP.http}`);
console.log(`  Standby (cloud):  ${CLOUD_NODES.map((n) => n.http).join(", ")}`);

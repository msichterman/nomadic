#!/usr/bin/env bun
/**
 * Nomadic Connect Relay (T3-Code-Connect style) — HTTP + WebSocket proxy.
 *
 * Exposes one permanent entry point (default http://localhost:8780):
 *  - Routes HTTP & WebSockets to LAPTOP (workerd-1, :8781) while healthy.
 *  - Automatically fails over to CLOUD STANDBY (:8782, :8783) when laptop closes.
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

interface WsData {
  upstreamUrl: string;
  upstream?: WebSocket;
}

const server = Bun.serve<WsData>({
  port: PORT,
  async fetch(req, srv) {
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

    // Native WebSocket proxying to active tier
    if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
      const upstreamWsUrl = new URL(url.pathname + url.search, target.http.replace(/^http/, "ws")).toString();
      if (srv.upgrade(req, { data: { upstreamUrl: upstreamWsUrl } })) {
        return undefined;
      }
      return new Response("WebSocket upgrade failed", { status: 400 });
    }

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
  websocket: {
    open(ws) {
      const upstream = new WebSocket(ws.data.upstreamUrl);
      ws.data.upstream = upstream;
      upstream.onmessage = (ev) => {
        try {
          ws.send(typeof ev.data === "string" ? ev.data : new Uint8Array(ev.data as ArrayBuffer));
        } catch {}
      };
      upstream.onclose = () => {
        try {
          ws.close();
        } catch {}
      };
    },
    message(ws, msg) {
      if (ws.data.upstream?.readyState === WebSocket.OPEN) {
        ws.data.upstream.send(typeof msg === "string" ? msg : new Uint8Array(msg));
      }
    },
    close(ws) {
      try {
        ws.data.upstream?.close();
      } catch {}
    },
  },
});

console.log(`Nomadic Connect Relay (HTTP + WS) listening on http://localhost:${server.port}`);
console.log(`  Primary (laptop): ${LAPTOP.http}`);
console.log(`  Standby (cloud):  ${CLOUD_NODES.map((n) => n.http).join(", ")}`);

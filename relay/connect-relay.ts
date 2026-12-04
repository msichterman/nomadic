#!/usr/bin/env bun
/**
 * Nomadic Connect Relay (HTTP + WebSocket failover proxy) — idiomatic Effect v4.
 *
 * Uses `Config`, `Effect.fn`, `Effect.timeoutOption`, and `Effect.acquireRelease`
 * so the Bun HTTP + WS server is cleanly managed inside an Effect scope.
 */

import { BunRuntime } from "@effect/platform-bun";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

interface NodeTarget {
  readonly id: string;
  readonly tier: "laptop" | "cloud";
  readonly http: string;
  readonly ready: string;
}

interface WsData {
  readonly upstreamUrl: string;
  upstream?: WebSocket;
}

const probeHealth = Effect.fnUntraced(function* (readyUrl: string) {
  const result = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(readyUrl);
      return r.ok;
    },
    catch: () => false,
  }).pipe(
    Effect.timeoutOption("800 millis"),
    Effect.catch(() => Effect.succeed(Option.none<boolean>())),
  );
  return Option.getOrElse(result, () => false);
});

const main = Effect.gen(function* () {
  const port = yield* Config.Number("RELAY_PORT").pipe(Config.withDefault(8780));
  const laptop: NodeTarget = {
    id: "laptop",
    tier: "laptop",
    http: yield* Config.String("LAPTOP_URL").pipe(Config.withDefault("http://localhost:8781")),
    ready: yield* Config.String("LAPTOP_READY_URL").pipe(Config.withDefault("http://localhost:17001/ready")),
  };
  const cloudNodes: ReadonlyArray<NodeTarget> = [
    {
      id: "cloud-1",
      tier: "cloud",
      http: yield* Config.String("CLOUD_1_URL").pipe(Config.withDefault("http://localhost:8782")),
      ready: yield* Config.String("CLOUD_1_READY_URL").pipe(Config.withDefault("http://localhost:17002/ready")),
    },
    {
      id: "cloud-2",
      tier: "cloud",
      http: yield* Config.String("CLOUD_2_URL").pipe(Config.withDefault("http://localhost:8783")),
      ready: yield* Config.String("CLOUD_2_READY_URL").pipe(Config.withDefault("http://localhost:17003/ready")),
    },
  ];

  const pickTarget = Effect.fn("Relay.pickTarget")(function* () {
    if (yield* probeHealth(laptop.ready)) return laptop;
    for (const node of cloudNodes) {
      if (yield* probeHealth(node.ready)) return node;
    }
    return cloudNodes[0]!;
  });

  const server = yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.serve<WsData>({
        port,
        async fetch(req, srv) {
          const url = new URL(req.url);

          if (url.pathname === "/_connect/status") {
            const status = await Effect.runPromise(
              Effect.gen(function* () {
                const laptopUp = yield* probeHealth(laptop.ready);
                const cloudUp = yield* Effect.all(cloudNodes.map((n) => probeHealth(n.ready)), {
                  concurrency: "unbounded",
                });
                return {
                  activeTier: laptopUp ? "laptop" : "cloud",
                  laptop: { ...laptop, healthy: laptopUp },
                  cloud: cloudNodes.map((n, i) => ({ ...n, healthy: cloudUp[i] })),
                };
              }),
            );
            return Response.json(status);
          }

          const target = await Effect.runPromise(pickTarget());

          if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
            const upstreamWsUrl = new URL(
              url.pathname + url.search,
              target.http.replace(/^http/, "ws"),
            ).toString();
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
      }),
    ),
    (srv) => Effect.sync(() => srv.stop(true)),
  );

  yield* Console.log(`Nomadic Connect Relay (HTTP + WS) listening on http://localhost:${server.port}`);
  yield* Console.log(`  Primary (laptop): ${laptop.http}`);
  yield* Console.log(`  Standby (cloud):  ${cloudNodes.map((n) => n.http).join(", ")}`);
  yield* Effect.never;
}).pipe(Effect.scoped);

BunRuntime.runMain(main);

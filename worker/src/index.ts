// Nomadic — Headless, Effect-first Durable Objects Worker for workerd clusters.
// Combines `chat` SDK (SQLite StateAdapter -> immortal threads across laptop sleep)
// and `files-sdk` (Effect BlobStore -> cloud-agnostic object storage for artifacts).

import * as Effect from "effect/Effect";
import { BlobStore, makeBlobStoreLayer } from "./services/BlobStore.ts";
import { DurableObjectChatStateAdapter, type SqlStorageLike } from "./services/ChatState.ts";

let _processId: string | null = null;
let _processStartedAt: string | null = null;

function getProcessId(): string {
  if (!_processId) {
    _processId = crypto.randomUUID().slice(0, 8);
    _processStartedAt = new Date().toISOString();
  }
  return _processId;
}

function getProcessStartedAt(): string {
  getProcessId();
  return _processStartedAt!;
}

interface Env {
  NODE_ROLE?: string; // "laptop" | "cloud"
  CLOUD_TARGET?: string;
  // workerd cluster-backed R2 bucket binding (wrapped by files-sdk/r2)
  ARTIFACTS?: unknown;
  // Optional external S3-compatible endpoint (wrapped by files-sdk/s3-fetch)
  BLOB_ENDPOINT?: string;
  BLOB_BUCKET?: string;
  BLOB_REGION?: string;
  BLOB_ACCESS_KEY_ID?: string;
  BLOB_SECRET_ACCESS_KEY?: string;
}

interface DurableObjectStorage {
  sql: SqlStorageLike;
  get<T = unknown>(key: string): Promise<T | undefined>;
  put<T = unknown>(key: string, value: T): Promise<void>;
  setAlarm(scheduledTime: number | Date): Promise<void>;
  getAlarm(): Promise<number | null>;
}

interface DurableObjectState {
  id: { toString(): string };
  storage: DurableObjectStorage;
  acceptWebSocket(ws: WebSocket, tags?: string[]): void;
  getWebSockets(tag?: string): WebSocket[];
}

interface DurableObjectNamespace {
  idFromName(name: string): unknown;
  get(id: unknown): { fetch(input: Request | string | URL, init?: RequestInit): Promise<Response> };
}

interface ExecutionContext {
  exports: {
    CounterDO: DurableObjectNamespace;
    AgentSessionDO: DurableObjectNamespace;
    LockDO: DurableObjectNamespace;
    TeleportAgentDO: DurableObjectNamespace;
  };
}

declare class WebSocketPair {
  0: WebSocket;
  1: WebSocket;
}

// ---------------------------------------------------------------------------
// 1. TeleportAgentDO — Immortal `chat` SDK Thread + `files-sdk` BlobStore
// ---------------------------------------------------------------------------
export class TeleportAgentDO {
  private state: DurableObjectState;
  private env: Env;
  private chatState: DurableObjectChatStateAdapter | null = null;
  private initialized = false;

  constructor(state: DurableObjectState, env: Env) {
    this.state = state;
    this.env = env;
  }

  private getTier(request?: Request): "laptop" | "cloud" {
    const h = request?.headers.get("x-compute-tier");
    if (h === "laptop" || h === "cloud") return h;
    return this.env?.NODE_ROLE === "laptop" ? "laptop" : "cloud";
  }

  private ensureInit() {
    if (this.initialized) return;
    this.chatState = new DurableObjectChatStateAdapter(this.state.storage.sql);
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS thread_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        platform TEXT NOT NULL DEFAULT 'chat',
        thread_id TEXT NOT NULL DEFAULT 'default',
        last_tier TEXT NOT NULL DEFAULT 'unknown',
        last_leader TEXT NOT NULL DEFAULT '',
        teleport_count INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL DEFAULT ''
      );
      INSERT OR IGNORE INTO thread_meta (id, platform, thread_id, last_tier, last_leader, teleport_count, updated_at)
      VALUES (1, 'chat', 'default', 'unknown', '', 0, '');

      CREATE TABLE IF NOT EXISTS thread_messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        role TEXT NOT NULL,
        sender TEXT NOT NULL,
        text TEXT NOT NULL,
        tier TEXT NOT NULL,
        leader_node TEXT NOT NULL,
        artifact_key TEXT,
        created_at TEXT NOT NULL
      );
    `);
    this.initialized = true;
  }

  private blobLayer() {
    return makeBlobStoreLayer({
      r2Binding: this.env?.ARTIFACTS,
      endpoint: this.env?.BLOB_ENDPOINT,
      bucket: this.env?.BLOB_BUCKET,
      region: this.env?.BLOB_REGION ?? "us-east-1",
      accessKeyId: this.env?.BLOB_ACCESS_KEY_ID,
      secretAccessKey: this.env?.BLOB_SECRET_ACCESS_KEY,
    });
  }

  private broadcast(payload: Record<string, unknown>) {
    const msg = JSON.stringify({ ...payload, ts: new Date().toISOString() });
    for (const ws of this.state.getWebSockets()) {
      try {
        ws.send(msg);
      } catch {
        // Ignore closed sockets
      }
    }
  }

  private detectTeleport(tier: "laptop" | "cloud", platform?: string, threadId?: string): boolean {
    const meta = this.state.storage.sql
      .exec(`SELECT platform, thread_id, last_tier, last_leader, teleport_count FROM thread_meta WHERE id = 1`)
      .one() as {
      platform: string;
      thread_id: string;
      last_tier: string;
      last_leader: string;
      teleport_count: number;
    };

    const pid = getProcessId();
    const now = new Date().toISOString();
    const nextPlatform = platform ?? meta.platform;
    const nextThreadId = threadId ?? meta.thread_id;

    if (meta.last_leader && meta.last_leader !== pid) {
      const nextCount = Number(meta.teleport_count) + 1;
      this.state.storage.sql.exec(
        `UPDATE thread_meta SET platform = ?, thread_id = ?, last_tier = ?, last_leader = ?, teleport_count = ?, updated_at = ? WHERE id = 1`,
        nextPlatform,
        nextThreadId,
        tier,
        pid,
        nextCount,
        now,
      );
      this.broadcast({
        type: "teleport",
        fromTier: meta.last_tier,
        fromNode: meta.last_leader,
        toTier: tier,
        toNode: pid,
        teleportCount: nextCount,
      });
      return true;
    }

    this.state.storage.sql.exec(
      `UPDATE thread_meta SET platform = ?, thread_id = ?, last_tier = ?, last_leader = ?, updated_at = ? WHERE id = 1`,
      nextPlatform,
      nextThreadId,
      tier,
      pid,
      now,
    );
    return false;
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    const text = typeof message === "string" ? message : new TextDecoder().decode(message);
    if (text === "ping") {
      ws.send(JSON.stringify({ type: "pong", leaderNode: getProcessId() }));
    }
  }

  async webSocketClose(): Promise<void> {}

  async fetch(request: Request): Promise<Response> {
    this.ensureInit();
    const url = new URL(request.url);
    const tier = this.getTier(request);
    const entryNode = request.headers.get("x-entry-node") ?? getProcessId();
    const threadKey = request.headers.get("x-thread-id") ?? "default";
    const platform = request.headers.get("x-chat-platform") ?? "chat";

    // Live WebSocket stream (headless clients or optional UI)
    if (request.headers.get("Upgrade")?.toLowerCase() === "websocket") {
      this.detectTeleport(tier, platform, threadKey);
      const pair = new WebSocketPair();
      this.state.acceptWebSocket(pair[1]);
      pair[1].send(
        JSON.stringify({
          type: "connected",
          tier,
          leaderNode: getProcessId(),
          threadId: threadKey,
        }),
      );
      return new Response(null, { status: 101, webSocket: pair[0] } as ResponseInit);
    }

    // POST /messages (or chat SDK webhook routed here)
    if (request.method === "POST" && url.pathname.endsWith("/messages")) {
      const body = (await request.json().catch(() => ({}))) as {
        sender?: string;
        text?: string;
        attachment?: { name: string; content: string; contentType?: string };
      };
      const sender = body.sender ?? "user";
      const text = (body.text ?? "").trim();
      if (!text) {
        return Response.json({ error: "text is required" }, { status: 400 });
      }

      const self = this;
      const program = Effect.gen(function* () {
        const teleported = self.detectTeleport(tier, platform, threadKey);

        // Subscribe thread in chat SDK's SQLite StateAdapter (zero Redis!)
        yield* Effect.promise(() => self.chatState!.subscribe(threadKey));
        const subscribed = yield* Effect.promise(() => self.chatState!.isSubscribed(threadKey));

        // Optional attachment uploaded via files-sdk Effect BlobStore
        let artifactKey: string | null = null;
        if (body.attachment?.name && body.attachment?.content !== undefined) {
          const blobs = yield* BlobStore;
          const key = `artifacts/${threadKey}/${body.attachment.name}`;
          yield* blobs.put(key, body.attachment.content, body.attachment.contentType);
          artifactKey = key;
        }

        const now = new Date().toISOString();
        self.state.storage.sql.exec(
          `INSERT INTO thread_messages (role, sender, text, tier, leader_node, artifact_key, created_at)
           VALUES ('user', ?, ?, ?, ?, ?, ?)`,
          sender,
          text,
          tier,
          getProcessId(),
          artifactKey,
          now,
        );

        const countRow = self.state.storage.sql
          .exec(`SELECT COUNT(*) AS cnt FROM thread_messages WHERE role = 'user'`)
          .one();
        const turnCount = Number(countRow.cnt);

        const replyText = teleported
          ? `[${tier.toUpperCase()} ${getProcessId()} · teleported] Resumed ${platform} thread "${threadKey}" (turn #${turnCount}): "${text}"`
          : `[${tier.toUpperCase()} ${getProcessId()}] Handled ${platform} thread "${threadKey}" (turn #${turnCount}): "${text}"`;

        self.state.storage.sql.exec(
          `INSERT INTO thread_messages (role, sender, text, tier, leader_node, artifact_key, created_at)
           VALUES ('assistant', ?, ?, ?, ?, ?, ?)`,
          `nomadic@${tier}`,
          replyText,
          tier,
          getProcessId(),
          artifactKey,
          new Date().toISOString(),
        );

        self.broadcast({
          type: "message",
          threadId: threadKey,
          platform,
          tier,
          leaderNode: getProcessId(),
          teleported,
          userText: text,
          replyText,
          artifactKey,
        });

        const meta = self.state.storage.sql.exec(`SELECT * FROM thread_meta WHERE id = 1`).one();
        return {
          ok: true,
          platform,
          threadId: threadKey,
          subscribed,
          teleported,
          activeTier: tier,
          entryNode,
          leaderNode: getProcessId(),
          forwarded: entryNode !== getProcessId(),
          turnCount,
          reply: replyText,
          artifactKey,
          teleportCount: Number(meta.teleport_count),
        };
      }).pipe(Effect.provide(this.blobLayer()));

      const result = await Effect.runPromise(program);
      return Response.json(result);
    }

    // POST /artifacts — store a file via files-sdk Effect BlobStore
    if (request.method === "POST" && url.pathname.endsWith("/artifacts")) {
      const body = (await request.json().catch(() => ({}))) as {
        name?: string;
        content?: string;
        contentType?: string;
      };
      if (!body.name || body.content === undefined) {
        return Response.json({ error: "name and content are required" }, { status: 400 });
      }

      const key = `artifacts/${threadKey}/${body.name}`;
      const program = Effect.gen(function* () {
        const blobs = yield* BlobStore;
        return yield* blobs.put(key, body.content!, body.contentType);
      }).pipe(Effect.provide(this.blobLayer()));

      const uploaded = await Effect.runPromise(program);
      return Response.json({
        ok: true,
        ...uploaded,
        activeTier: tier,
        leaderNode: getProcessId(),
      });
    }

    // GET /artifacts/:name — read back a file via files-sdk Effect BlobStore
    if (request.method === "GET" && url.pathname.includes("/artifacts/")) {
      const name = decodeURIComponent(url.pathname.split("/artifacts/")[1] ?? "");
      const key = `artifacts/${threadKey}/${name}`;
      const program = Effect.gen(function* () {
        const blobs = yield* BlobStore;
        return yield* blobs.get(key);
      }).pipe(Effect.provide(this.blobLayer()));

      const found = await Effect.runPromise(program);
      if (!found) return Response.json({ error: "Not Found", key }, { status: 404 });
      return Response.json({
        ...found,
        activeTier: tier,
        leaderNode: getProcessId(),
      });
    }

    // GET thread snapshot (messages + chat SDK subscription + files-sdk artifacts)
    this.detectTeleport(tier, platform, threadKey);
    const self = this;
    const snapshotProgram = Effect.gen(function* () {
      const blobs = yield* BlobStore;
      const artifacts = yield* blobs.list(`artifacts/${threadKey}/`);
      const subscribed = yield* Effect.promise(() => self.chatState!.isSubscribed(threadKey));
      const meta = self.state.storage.sql.exec(`SELECT * FROM thread_meta WHERE id = 1`).one();
      const messages = self.state.storage.sql
        .exec(`SELECT id, role, sender, text, tier, leader_node, artifact_key, created_at FROM thread_messages ORDER BY id ASC`)
        .toArray();
      return {
        threadId: threadKey,
        platform: meta.platform,
        subscribed,
        activeTier: tier,
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
        teleportCount: Number(meta.teleport_count),
        artifacts,
        messages,
      };
    }).pipe(Effect.provide(this.blobLayer()));

    return Response.json(await Effect.runPromise(snapshotProgram));
  }
}

// ---------------------------------------------------------------------------
// 2. CounterDO — Linearizable SQLite Counter & Cross-Node Routing Proof
// ---------------------------------------------------------------------------
export class CounterDO {
  private state: DurableObjectState;
  private initialized = false;

  constructor(state: DurableObjectState) {
    this.state = state;
  }

  private ensureSchema() {
    if (this.initialized) return;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS counter_state (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        total INTEGER NOT NULL DEFAULT 0
      );
      INSERT OR IGNORE INTO counter_state (id, total) VALUES (1, 0);
    `);
    this.initialized = true;
  }

  async fetch(request: Request): Promise<Response> {
    this.ensureSchema();
    const url = new URL(request.url);
    const entryNode = request.headers.get("x-entry-node") ?? getProcessId();

    if (request.method === "POST" && url.pathname.endsWith("/increment")) {
      const body = (await request.json().catch(() => ({}))) as { delta?: number };
      const delta = typeof body.delta === "number" && Number.isFinite(body.delta) ? Math.trunc(body.delta) : 1;
      const row = this.state.storage.sql.exec(`SELECT total FROM counter_state WHERE id = 1`).one();
      const total = Number(row.total) + delta;
      this.state.storage.sql.exec(`UPDATE counter_state SET total = ? WHERE id = 1`, total);
      return Response.json({
        total,
        delta,
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
      });
    }

    const row = this.state.storage.sql.exec(`SELECT total FROM counter_state WHERE id = 1`).one();
    return Response.json({
      total: Number(row.total),
      entryNode,
      leaderNode: getProcessId(),
      forwarded: entryNode !== getProcessId(),
    });
  }
}

// ---------------------------------------------------------------------------
// 3. AgentSessionDO & 4. LockDO — Minimal Primitives
// ---------------------------------------------------------------------------
export class AgentSessionDO {
  private state: DurableObjectState;
  constructor(state: DurableObjectState) {
    this.state = state;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT, role TEXT, content TEXT, tool_name TEXT, leader_node TEXT, created_at TEXT
      );
      CREATE TABLE IF NOT EXISTS checkpoints (
        id INTEGER PRIMARY KEY AUTOINCREMENT, step TEXT, state_json TEXT, leader_node TEXT, created_at TEXT
      );
    `);
  }
  async alarm(): Promise<void> {
    this.state.storage.sql.exec(
      `INSERT INTO messages (role, content, tool_name, leader_node, created_at) VALUES ('system', ?, 'alarm', ?, ?)`,
      `Alarm fired on ${getProcessId()}`,
      getProcessId(),
      new Date().toISOString(),
    );
  }
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname.endsWith("/message")) {
      const b = (await request.json().catch(() => ({}))) as { role?: string; content?: string };
      this.state.storage.sql.exec(
        `INSERT INTO messages (role, content, tool_name, leader_node, created_at) VALUES (?, ?, NULL, ?, ?)`,
        b.role ?? "user",
        b.content ?? "",
        getProcessId(),
        new Date().toISOString(),
      );
      return Response.json({ ok: true, leaderNode: getProcessId() });
    }
    if (request.method === "POST" && url.pathname.endsWith("/checkpoint")) {
      const b = (await request.json().catch(() => ({}))) as { step?: string; state?: unknown };
      this.state.storage.sql.exec(
        `INSERT INTO checkpoints (step, state_json, leader_node, created_at) VALUES (?, ?, ?, ?)`,
        b.step ?? "step",
        JSON.stringify(b.state ?? {}),
        getProcessId(),
        new Date().toISOString(),
      );
      return Response.json({ ok: true, leaderNode: getProcessId() });
    }
    if (request.method === "POST" && url.pathname.endsWith("/schedule")) {
      const b = (await request.json().catch(() => ({}))) as { delayMs?: number };
      await this.state.storage.setAlarm(Date.now() + Math.max(500, Number(b.delayMs ?? 2000)));
      return Response.json({ ok: true, leaderNode: getProcessId() });
    }
    return Response.json({
      leaderNode: getProcessId(),
      messages: this.state.storage.sql.exec(`SELECT * FROM messages ORDER BY id ASC`).toArray(),
      checkpoints: this.state.storage.sql.exec(`SELECT * FROM checkpoints ORDER BY id ASC`).toArray(),
    });
  }
}

export class LockDO {
  private state: DurableObjectState;
  constructor(state: DurableObjectState) {
    this.state = state;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS lock_lease (
        id INTEGER PRIMARY KEY CHECK (id = 1), holder TEXT, fencing_token INTEGER DEFAULT 0, expires_at INTEGER DEFAULT 0
      );
      INSERT OR IGNORE INTO lock_lease (id) VALUES (1);
    `);
  }
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const now = Date.now();
    if (request.method === "POST" && url.pathname.endsWith("/acquire")) {
      const b = (await request.json().catch(() => ({}))) as { holder?: string; ttlMs?: number };
      const holder = b.holder ?? "client";
      const cur = this.state.storage.sql.exec(`SELECT holder, fencing_token, expires_at FROM lock_lease WHERE id = 1`).one();
      if (cur.holder && cur.holder !== holder && Number(cur.expires_at) > now) {
        return Response.json({ acquired: false, holder: cur.holder, leaderNode: getProcessId() }, { status: 409 });
      }
      const nextToken = Number(cur.fencing_token) + 1;
      this.state.storage.sql.exec(
        `UPDATE lock_lease SET holder = ?, fencing_token = ?, expires_at = ? WHERE id = 1`,
        holder,
        nextToken,
        now + Math.max(1000, Number(b.ttlMs ?? 15_000)),
      );
      return Response.json({ acquired: true, holder, fencingToken: nextToken, leaderNode: getProcessId() });
    }
    if (request.method === "POST" && url.pathname.endsWith("/release")) {
      this.state.storage.sql.exec(`UPDATE lock_lease SET holder = NULL, expires_at = 0 WHERE id = 1`);
      return Response.json({ released: true, leaderNode: getProcessId() });
    }
    return Response.json({
      lease: this.state.storage.sql.exec(`SELECT * FROM lock_lease WHERE id = 1`).one(),
      leaderNode: getProcessId(),
    });
  }
}

// ---------------------------------------------------------------------------
// Headless HTTP + WebSocket Router
// ---------------------------------------------------------------------------
function forward(request: Request, env: Env, extra: Record<string, string> = {}): Request {
  const headers = new Headers(request.headers);
  headers.set("x-entry-node", getProcessId());
  if (!headers.has("x-compute-tier")) {
    headers.set("x-compute-tier", env?.NODE_ROLE === "laptop" ? "laptop" : "cloud");
  }
  for (const [k, v] of Object.entries(extra)) {
    headers.set(k, v);
  }
  return new Request(request.url, {
    method: request.method,
    headers,
    body: request.method === "GET" || request.method === "HEAD" ? undefined : request.body,
  });
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const segments = url.pathname.split("/").filter(Boolean);

    if (url.pathname === "/" || url.pathname === "/api/node") {
      return Response.json({
        name: "nomadic",
        mode: "headless",
        processId: getProcessId(),
        startedAt: getProcessStartedAt(),
        role: env?.NODE_ROLE ?? "cloud",
        runtime: "workerd",
        routes: [
          "GET  /api/node",
          "POST /api/chat/:platform/webhook       (slack | discord | whatsapp | teams)",
          "GET  /api/threads/:threadId",
          "WS   /api/threads/:threadId/ws",
          "POST /api/threads/:threadId/messages",
          "POST /api/threads/:threadId/artifacts  (files-sdk)",
          "GET  /api/threads/:threadId/artifacts/:name",
          "POST /api/counter/:name/increment",
          "POST /api/lock/:resource/acquire",
        ],
      });
    }

    // Universal headless `chat` SDK webhook: POST /api/chat/:platform/webhook
    if (segments[0] === "api" && segments[1] === "chat" && segments[2] && segments[3] === "webhook") {
      const platform = decodeURIComponent(segments[2]);
      const payload = (await request.json().catch(() => ({}))) as {
        threadId?: string;
        sender?: string;
        text?: string;
        attachment?: { name: string; content: string; contentType?: string };
      };
      const threadId = payload.threadId ?? "default";
      const doId = ctx.exports.TeleportAgentDO.idFromName(`${platform}:${threadId}`);
      const rewritten = new Request(new URL(`/api/threads/${encodeURIComponent(threadId)}/messages`, url.origin).toString(), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-entry-node": getProcessId(),
          "x-compute-tier": request.headers.get("x-compute-tier") ?? (env?.NODE_ROLE === "laptop" ? "laptop" : "cloud"),
          "x-chat-platform": platform,
          "x-thread-id": threadId,
        },
        body: JSON.stringify(payload),
      });
      return ctx.exports.TeleportAgentDO.get(doId).fetch(rewritten);
    }

    // Direct thread API: /api/threads/:threadId[/messages|/artifacts|/ws]
    if (segments[0] === "api" && segments[1] === "threads" && segments[2]) {
      const threadId = decodeURIComponent(segments[2]);
      const platform = url.searchParams.get("platform") ?? "chat";
      const doId = ctx.exports.TeleportAgentDO.idFromName(`${platform}:${threadId}`);
      return ctx.exports.TeleportAgentDO.get(doId).fetch(
        forward(request, env, { "x-chat-platform": platform, "x-thread-id": threadId }),
      );
    }

    if (segments[0] === "api" && segments[1] === "counter" && segments[2]) {
      const id = ctx.exports.CounterDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.CounterDO.get(id).fetch(forward(request, env));
    }

    if (segments[0] === "api" && segments[1] === "agent" && segments[2]) {
      const id = ctx.exports.AgentSessionDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.AgentSessionDO.get(id).fetch(forward(request, env));
    }

    if (segments[0] === "api" && segments[1] === "lock" && segments[2]) {
      const id = ctx.exports.LockDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.LockDO.get(id).fetch(forward(request, env));
    }

    return Response.json({ error: "Not Found" }, { status: 404 });
  },
};

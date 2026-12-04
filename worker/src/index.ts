// Nomadic — Headless, Effect-first Durable Objects Worker for workerd clusters.
// Combines `chat` SDK (SQLite StateAdapter -> immortal threads across laptop sleep)
// and `files-sdk` (Effect BlobStore -> cloud-agnostic object storage for artifacts).

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { LanguageModel } from "effect/ai";
import {
  ArtifactUploadInput,
  MachineDispatchInput,
  MachineRegisterInput,
  TaskChunkInput,
  TaskSendInput,
  TaskStatusInput,
  TelemetrySpanInput,
  ThreadMessageInput,
} from "./schemas.ts";
import { makeLanguageModelLayer } from "./services/AgentModel.ts";
import { verifyBearerToken, verifyHmacSha256 } from "./services/Auth.ts";
import { Files, makeFilesLayer } from "./services/BlobStore.ts";
import { DurableObjectChatStateAdapter, type SqlStorageLike } from "./services/ChatState.ts";
import { redactSensitive } from "./services/Telemetry.ts";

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
  // Security & webhook verification
  NOMADIC_TOKEN?: string;
  WEBHOOK_SECRET?: string;
  // Optional tier-aware LLM config
  LOCAL_MODEL_URL?: string;
  LOCAL_MODEL_NAME?: string;
  CLOUD_MODEL_URL?: string;
  CLOUD_MODEL_NAME?: string;
  CLOUD_API_KEY?: string;
  // Optional outbound Chat SDK / Slack reply delivery
  SLACK_BOT_TOKEN?: string;
  CHAT_REPLY_WEBHOOK_URL?: string;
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
    TeleportAgentDO: DurableObjectNamespace;
    MachineRegistryDO: DurableObjectNamespace;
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

  private filesLayer() {
    return makeFilesLayer({
      r2Binding: this.env?.ARTIFACTS,
      endpoint: this.env?.BLOB_ENDPOINT,
      bucket: this.env?.BLOB_BUCKET,
      region: this.env?.BLOB_REGION ?? "us-east-1",
      accessKeyId: this.env?.BLOB_ACCESS_KEY_ID,
      secretAccessKey: this.env?.BLOB_SECRET_ACCESS_KEY,
    });
  }

  private async postChatReply(channel: string | undefined, threadTs: string | undefined, text: string) {
    if (this.env?.SLACK_BOT_TOKEN && channel) {
      await fetch("https://slack.com/api/chat.postMessage", {
        method: "POST",
        headers: {
          authorization: `Bearer ${this.env.SLACK_BOT_TOKEN}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ channel, thread_ts: threadTs, text }),
      }).catch(() => {});
    } else if (this.env?.CHAT_REPLY_WEBHOOK_URL) {
      await fetch(this.env.CHAT_REPLY_WEBHOOK_URL, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ channel, threadTs, text }),
      }).catch(() => {});
    }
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
      const raw = await request.json().catch(() => null);
      let body: typeof ThreadMessageInput.Type;
      try {
        body = Schema.decodeUnknownSync(ThreadMessageInput)(raw);
      } catch {
        return Response.json({ error: "Invalid message payload (text is required)" }, { status: 400 });
      }
      const sender = body.sender ?? "user";
      const text = body.text.trim();
      if (!text) {
        return Response.json({ error: "text is required" }, { status: 400 });
      }

      const self = this;
      const teleported = this.detectTeleport(tier, platform, threadKey);
      const countBefore = this.state.storage.sql
        .exec(`SELECT COUNT(*) AS cnt FROM thread_messages WHERE role = 'user'`)
        .one();
      const turnCount = Number(countBefore.cnt) + 1;

      const modelLayer = makeLanguageModelLayer({
        tier,
        threadId: threadKey,
        platform,
        leaderNode: getProcessId(),
        teleported,
        turnCount,
        localModelUrl: this.env?.LOCAL_MODEL_URL,
        localModelName: this.env?.LOCAL_MODEL_NAME,
        cloudModelUrl: this.env?.CLOUD_MODEL_URL,
        cloudModelName: this.env?.CLOUD_MODEL_NAME,
        cloudApiKey: this.env?.CLOUD_API_KEY,
      });

      const program = Effect.gen(function* () {
        // Subscribe thread in chat SDK's SQLite StateAdapter (zero Redis!)
        yield* Effect.promise(() => self.chatState!.subscribe(threadKey));
        const subscribed = yield* Effect.promise(() => self.chatState!.isSubscribed(threadKey));

        // Optional attachment uploaded via native `files-sdk/effect` Files service
        let artifactKey: string | null = null;
        if (body.attachment?.name && body.attachment?.content !== undefined) {
          const files = yield* Files;
          const key = `artifacts/${threadKey}/${body.attachment.name}`;
          yield* files.upload(key, body.attachment.content, {
            contentType: body.attachment.contentType ?? "text/plain; charset=utf-8",
          });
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

        const rows = self.state.storage.sql
          .exec(`SELECT role, text FROM thread_messages ORDER BY id ASC LIMIT 30`)
          .toArray();
        const prompt = rows.map((r) => ({
          role: (r.role === "assistant" ? "assistant" : "user") as "user" | "assistant",
          content: String(r.text),
        }));

        // Native `effect/ai` LanguageModel.generateText
        const generated = yield* LanguageModel.generateText({ prompt });
        const replyText = generated.text;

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

        yield* Effect.promise(() => self.postChatReply(body.channel, body.threadTs, replyText));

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
      }).pipe(Effect.provide(Layer.mergeAll(this.filesLayer(), modelLayer)));

      const result = await Effect.runPromise(program);
      return Response.json(result);
    }

    // POST /artifacts — store a file via native `files-sdk/effect`
    if (request.method === "POST" && url.pathname.endsWith("/artifacts")) {
      const raw = await request.json().catch(() => null);
      let body: typeof ArtifactUploadInput.Type;
      try {
        body = Schema.decodeUnknownSync(ArtifactUploadInput)(raw);
      } catch {
        return Response.json({ error: "name and content are required" }, { status: 400 });
      }

      const key = `artifacts/${threadKey}/${body.name}`;
      const program = Effect.gen(function* () {
        const files = yield* Files;
        const res = yield* files.upload(key, body.content, {
          contentType: body.contentType ?? "text/plain; charset=utf-8",
        });
        return { key: res.key, size: res.size };
      }).pipe(Effect.provide(this.filesLayer()));

      const uploaded = await Effect.runPromise(program);
      return Response.json({
        ok: true,
        ...uploaded,
        activeTier: tier,
        leaderNode: getProcessId(),
      });
    }

    // GET /artifacts/:name — read back a file via native `files-sdk/effect`
    if (request.method === "GET" && url.pathname.includes("/artifacts/")) {
      const name = decodeURIComponent(url.pathname.split("/artifacts/")[1] ?? "");
      const key = `artifacts/${threadKey}/${name}`;
      const program = Effect.gen(function* () {
        const files = yield* Files;
        const exists = yield* files.exists(key);
        if (!exists) return null;
        const file = yield* files.download(key);
        const text = yield* file.text;
        return {
          key,
          size: file.size,
          contentType: file.contentType ?? "application/octet-stream",
          text,
        };
      }).pipe(Effect.provide(this.filesLayer()));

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
      const files = yield* Files;
      const listed = yield* files.list({ prefix: `artifacts/${threadKey}/` });
      const artifacts = listed.items.map((f) => f.key);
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
    }).pipe(Effect.provide(this.filesLayer()));

    return Response.json(await Effect.runPromise(snapshotProgram));
  }
}

// ---------------------------------------------------------------------------
// 2. MachineRegistryDO — Multi-Machine Agent Mesh (T3 Connect / Rex Style)
// ---------------------------------------------------------------------------
const HEARTBEAT_TTL_MS = 30_000;

export class MachineRegistryDO {
  private state: DurableObjectState;
  private initialized = false;

  constructor(state: DurableObjectState) {
    this.state = state;
  }

  private ensureSchema() {
    if (this.initialized) return;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS machines (
        machine_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        tier TEXT NOT NULL DEFAULT 'local',
        endpoint TEXT NOT NULL DEFAULT '',
        tags_json TEXT NOT NULL DEFAULT '[]',
        process_id TEXT NOT NULL DEFAULT '',
        last_heartbeat INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE IF NOT EXISTS mesh_tasks (
        id TEXT PRIMARY KEY,
        label TEXT,
        requested_target TEXT,
        required_tag TEXT,
        assigned_machine TEXT NOT NULL,
        fallback_used INTEGER NOT NULL DEFAULT 0,
        command TEXT NOT NULL,
        payload_json TEXT NOT NULL DEFAULT '{}',
        status TEXT NOT NULL DEFAULT 'queued',
        program_status TEXT NOT NULL DEFAULT 'working',
        result_json TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS pairing_codes (
        code TEXT PRIMARY KEY,
        expires_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS task_chunks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id TEXT NOT NULL,
        stream TEXT NOT NULL,
        chunk TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS task_inbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id TEXT NOT NULL,
        sender TEXT NOT NULL,
        message TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS mesh_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        source TEXT NOT NULL DEFAULT 'mesh',
        level TEXT NOT NULL DEFAULT 'info',
        kind TEXT NOT NULL,
        task_id TEXT,
        label TEXT,
        payload_json TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
    `);
    this.initialized = true;
  }

  private resolveTask(ref: string): Record<string, unknown> | undefined {
    const byId = this.state.storage.sql
      .exec(`SELECT * FROM mesh_tasks WHERE id = ?`, ref)
      .toArray();
    if (byId[0]) return byId[0];
    const byLabel = this.state.storage.sql
      .exec(`SELECT * FROM mesh_tasks WHERE label = ? ORDER BY created_at DESC LIMIT 1`, ref)
      .toArray();
    return byLabel[0];
  }

  private emitEvent(
    kind: string,
    taskId: string | null,
    label: string | null,
    payload: Record<string, unknown>,
    opts: { source?: string; level?: "debug" | "info" | "warn" | "error" } = {},
  ) {
    this.state.storage.sql.exec(
      `INSERT INTO mesh_events (source, level, kind, task_id, label, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      opts.source ?? "mesh",
      opts.level ?? "info",
      kind,
      taskId,
      label,
      JSON.stringify(redactSensitive(payload)),
      new Date().toISOString(),
    );
  }

  private listMachines(now: number) {
    return this.state.storage.sql
      .exec(`SELECT * FROM machines ORDER BY name ASC`)
      .toArray()
      .map((r) => {
        const lastHb = Number(r.last_heartbeat);
        const online = now - lastHb <= HEARTBEAT_TTL_MS;
        return {
          machineId: String(r.machine_id),
          name: String(r.name),
          tier: String(r.tier),
          endpoint: String(r.endpoint),
          tags: JSON.parse(String(r.tags_json)) as string[],
          processId: String(r.process_id),
          online,
          lastHeartbeat: new Date(lastHb).toISOString(),
        };
      });
  }

  async fetch(request: Request): Promise<Response> {
    this.ensureSchema();
    const url = new URL(request.url);
    const now = Date.now();
    const entryNode = request.headers.get("x-entry-node") ?? getProcessId();

    // POST /api/machines/pair — mint a 1-time 10-minute pairing code for a new computer
    if (request.method === "POST" && url.pathname.endsWith("/pair")) {
      const code = `pair-${crypto.randomUUID().slice(0, 8)}`;
      const expiresAt = now + 10 * 60_000;
      this.state.storage.sql.exec(
        `INSERT INTO pairing_codes (code, expires_at) VALUES (?, ?)`,
        code,
        expiresAt,
      );
      return Response.json({
        ok: true,
        pairingCode: code,
        expiresAt: new Date(expiresAt).toISOString(),
        leaderNode: getProcessId(),
      });
    }

    // POST /api/machines/register — join or heartbeat a computer into the mesh
    if (request.method === "POST" && url.pathname.endsWith("/register")) {
      const raw = await request.json().catch(() => ({}));
      const b = Schema.decodeUnknownSync(MachineRegisterInput)(raw);
      if (b.pairingCode) {
        const found = this.state.storage.sql
          .exec(`SELECT code, expires_at FROM pairing_codes WHERE code = ?`, b.pairingCode)
          .toArray();
        if (!found[0] || Number(found[0].expires_at) < now) {
          return Response.json({ error: "Invalid or expired pairing code" }, { status: 401 });
        }
        this.state.storage.sql.exec(`DELETE FROM pairing_codes WHERE code = ?`, b.pairingCode);
      }
      const machineId = (b.machineId ?? b.name ?? `machine-${crypto.randomUUID().slice(0, 6)}`).toLowerCase();
      const name = b.name ?? machineId;
      const heartbeat = b.offline ? 0 : now;

      this.state.storage.sql.exec(
        `INSERT OR REPLACE INTO machines (machine_id, name, tier, endpoint, tags_json, process_id, last_heartbeat)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        machineId,
        name,
        b.tier ?? "local",
        b.endpoint ?? "",
        JSON.stringify(b.tags ?? []),
        getProcessId(),
        heartbeat,
      );

      return Response.json({
        ok: true,
        machineId,
        online: !b.offline,
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
      });
    }

    // POST /api/machines/dispatch — targeted (@macbook) or tag-matched (gpu) dispatch with auto-fallback
    if (request.method === "POST" && url.pathname.endsWith("/dispatch")) {
      const raw = await request.json().catch(() => null);
      let b: typeof MachineDispatchInput.Type;
      try {
        b = Schema.decodeUnknownSync(MachineDispatchInput)(raw);
      } catch {
        return Response.json({ error: "command is required" }, { status: 400 });
      }

      const all = this.listMachines(now);
      const online = all.filter((m) => m.online);
      if (online.length === 0) {
        return Response.json({ error: "No online machines in mesh" }, { status: 503 });
      }

      const requested = b.targetMachine?.replace(/^@/, "").toLowerCase();
      let chosen = requested ? online.find((m) => m.machineId === requested || m.name.toLowerCase() === requested) : undefined;
      let fallbackUsed = false;

      if (!chosen && b.requiredTag) {
        chosen = online.find((m) => m.tags.includes(b.requiredTag!));
      }
      if (!chosen) {
        // Fallback to an always-on/cloud machine first, else any online machine
        chosen =
          online.find((m) => m.tags.includes("always-on") || m.tier === "cloud") ??
          online[0]!;
        if (requested || b.requiredTag) fallbackUsed = true;
      }

      const taskId = `task-${crypto.randomUUID().slice(0, 8)}`;
      const label = b.label?.trim() || null;
      const iso = new Date(now).toISOString();
      this.state.storage.sql.exec(
        `INSERT INTO mesh_tasks (id, label, requested_target, required_tag, assigned_machine, fallback_used, command, payload_json, status, program_status, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', 'working', ?, ?)`,
        taskId,
        label,
        requested ?? null,
        b.requiredTag ?? null,
        chosen.machineId,
        fallbackUsed ? 1 : 0,
        b.command,
        JSON.stringify(b.payload ?? {}),
        iso,
        iso,
      );
      this.emitEvent("program.status_changed", taskId, label, {
        state: "working",
        assignedMachine: chosen.machineId,
        command: b.command,
      });

      return Response.json({
        ok: true,
        taskId,
        label,
        assignedMachine: chosen.machineId,
        assignedTier: chosen.tier,
        fallbackUsed,
        programStatus: "working",
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
      });
    }

    // POST /api/machines/:machineId/poll — local sidecar claims next queued task
    if (request.method === "POST" && url.pathname.endsWith("/poll")) {
      const parts = url.pathname.split("/").filter(Boolean);
      const machineId = decodeURIComponent(parts[2] ?? "").toLowerCase();
      // Refresh heartbeat on poll
      this.state.storage.sql.exec(
        `UPDATE machines SET last_heartbeat = ? WHERE machine_id = ?`,
        now,
        machineId,
      );

      const rows = this.state.storage.sql
        .exec(
          `SELECT * FROM mesh_tasks WHERE assigned_machine = ? AND status = 'queued' ORDER BY created_at ASC LIMIT 1`,
          machineId,
        )
        .toArray();
      const task = rows[0];
      if (!task) {
        return Response.json({ task: null, leaderNode: getProcessId() });
      }

      this.state.storage.sql.exec(
        `UPDATE mesh_tasks SET status = 'running', updated_at = ? WHERE id = ?`,
        new Date(now).toISOString(),
        task.id,
      );

      return Response.json({
        task: {
          taskId: String(task.id),
          command: String(task.command),
          payload: JSON.parse(String(task.payload_json)),
          assignedMachine: String(task.assigned_machine),
        },
        leaderNode: getProcessId(),
      });
    }

    // POST /api/machines/tasks/:ref/send — inject input into a running session/task (like `rex send`)
    if (request.method === "POST" && url.pathname.endsWith("/send")) {
      const parts = url.pathname.split("/").filter(Boolean);
      const ref = decodeURIComponent(parts[3] ?? "");
      const task = this.resolveTask(ref);
      if (!task) return Response.json({ error: "Task not found", ref }, { status: 404 });
      const b = Schema.decodeUnknownSync(TaskSendInput)(await request.json().catch(() => null));
      this.state.storage.sql.exec(
        `INSERT INTO task_inbox (task_id, sender, message, created_at) VALUES (?, ?, ?, ?)`,
        String(task.id),
        b.sender ?? "cli",
        b.message,
        new Date(now).toISOString(),
      );
      this.emitEvent("task.input_sent", String(task.id), task.label ? String(task.label) : null, {
        sender: b.sender ?? "cli",
        message: b.message,
      });
      return Response.json({ ok: true, taskId: String(task.id), label: task.label ?? null, leaderNode: getProcessId() });
    }

    // POST /api/machines/tasks/:ref/status — update native program status (working | waiting_on_you | done | failed)
    if (request.method === "POST" && url.pathname.endsWith("/status")) {
      const parts = url.pathname.split("/").filter(Boolean);
      const ref = decodeURIComponent(parts[3] ?? "");
      const task = this.resolveTask(ref);
      if (!task) return Response.json({ error: "Task not found", ref }, { status: 404 });
      const b = Schema.decodeUnknownSync(TaskStatusInput)(await request.json().catch(() => null));
      this.state.storage.sql.exec(
        `UPDATE mesh_tasks SET program_status = ?, updated_at = ? WHERE id = ?`,
        b.programStatus,
        new Date(now).toISOString(),
        String(task.id),
      );
      this.emitEvent(
        "program.status_changed",
        String(task.id),
        task.label ? String(task.label) : null,
        { state: b.programStatus, note: b.note ?? null },
        { level: b.programStatus === "failed" ? "error" : "info" },
      );
      return Response.json({ ok: true, taskId: String(task.id), programStatus: b.programStatus });
    }

    // POST /api/machines/tasks/:ref/chunk — append live streamed stdout/stderr chunk
    if (request.method === "POST" && url.pathname.endsWith("/chunk")) {
      const parts = url.pathname.split("/").filter(Boolean);
      const ref = decodeURIComponent(parts[3] ?? "");
      const task = this.resolveTask(ref);
      const taskId = task ? String(task.id) : ref;
      const raw = await request.json().catch(() => null);
      const b = Schema.decodeUnknownSync(TaskChunkInput)(raw);
      this.state.storage.sql.exec(
        `INSERT INTO task_chunks (task_id, stream, chunk, created_at) VALUES (?, ?, ?, ?)`,
        taskId,
        b.stream ?? "stdout",
        b.chunk ?? "",
        new Date(now).toISOString(),
      );
      return Response.json({ ok: true, taskId, leaderNode: getProcessId() });
    }

    // POST /api/machines/tasks/:ref/complete — sidecar reports output
    if (request.method === "POST" && url.pathname.endsWith("/complete")) {
      const parts = url.pathname.split("/").filter(Boolean);
      const ref = decodeURIComponent(parts[3] ?? "");
      const task = this.resolveTask(ref);
      const taskId = task ? String(task.id) : ref;
      const b = (await request.json().catch(() => ({}))) as {
        status?: "completed" | "failed";
        output?: unknown;
      };
      const finalStatus = b.status ?? "completed";
      const programStatus = finalStatus === "completed" ? "done" : "failed";
      this.state.storage.sql.exec(
        `UPDATE mesh_tasks SET status = ?, program_status = ?, result_json = ?, updated_at = ? WHERE id = ?`,
        finalStatus,
        programStatus,
        JSON.stringify(b.output ?? {}),
        new Date(now).toISOString(),
        taskId,
      );
      this.emitEvent(
        "program.status_changed",
        taskId,
        task?.label ? String(task.label) : null,
        { state: programStatus },
        { level: programStatus === "failed" ? "error" : "info" },
      );
      return Response.json({ ok: true, taskId, programStatus, leaderNode: getProcessId() });
    }

    // POST /api/machines/telemetry — OTel span/log ingestion with recursive credential redaction
    if (request.method === "POST" && url.pathname.endsWith("/telemetry")) {
      const raw = await request.json().catch(() => null);
      let span: typeof TelemetrySpanInput.Type;
      try {
        span = Schema.decodeUnknownSync(TelemetrySpanInput)(raw);
      } catch {
        return Response.json({ error: "Invalid telemetry span payload (name is required)" }, { status: 400 });
      }
      this.emitEvent(
        `otel.${span.name}`,
        span.taskId ?? null,
        span.label ?? null,
        {
          traceId: span.traceId ?? null,
          spanId: span.spanId ?? null,
          durationMs: span.durationMs ?? null,
          attributes: span.attributes ?? {},
        },
        {
          source: span.source ?? "otel",
          level: span.level ?? "info",
        },
      );
      return Response.json({ ok: true, leaderNode: getProcessId() });
    }

    // GET /api/machines/errors?context=5 — d3k-style error evidence with preceding context events
    if (request.method === "GET" && url.pathname.endsWith("/errors")) {
      const contextSize = Math.max(0, Math.min(20, Number(url.searchParams.get("context") ?? "5")));
      const all = this.state.storage.sql
        .exec(`SELECT id, source, level, kind, task_id, label, payload_json, created_at FROM mesh_events ORDER BY id ASC`)
        .toArray()
        .map((e) => ({
          id: Number(e.id),
          source: String(e.source),
          level: String(e.level),
          kind: String(e.kind),
          taskId: e.task_id ? String(e.task_id) : null,
          label: e.label ? String(e.label) : null,
          payload: JSON.parse(String(e.payload_json)),
          createdAt: String(e.created_at),
        }));

      const errors = [];
      for (let i = 0; i < all.length; i++) {
        if (all[i]!.level === "error") {
          errors.push({
            error: all[i],
            context: all.slice(Math.max(0, i - contextSize), i),
          });
        }
      }
      const cursor = all.length > 0 ? all[all.length - 1]!.id : 0;
      return Response.json({ cursor, count: errors.length, errors, leaderNode: getProcessId() });
    }

    // GET /api/machines/events?after=<cursor>&source=...&level=... — filtered cursor timeline
    if (request.method === "GET" && url.pathname.endsWith("/events")) {
      const after = Number(url.searchParams.get("after") ?? "0");
      const source = url.searchParams.get("source");
      const level = url.searchParams.get("level");
      const rows = this.state.storage.sql
        .exec(`SELECT id, source, level, kind, task_id, label, payload_json, created_at FROM mesh_events WHERE id > ? ORDER BY id ASC LIMIT 200`, after)
        .toArray()
        .map((e) => ({
          id: Number(e.id),
          source: String(e.source),
          level: String(e.level),
          kind: String(e.kind),
          taskId: e.task_id ? String(e.task_id) : null,
          label: e.label ? String(e.label) : null,
          payload: JSON.parse(String(e.payload_json)),
          createdAt: String(e.created_at),
        }));
      const nextCursor = rows.length > 0 ? rows[rows.length - 1]!.id : after;
      const filtered = rows.filter(
        (e) => (!source || e.source === source) && (!level || e.level === level),
      );
      return Response.json({ cursor: nextCursor, events: filtered, leaderNode: getProcessId() });
    }

    // GET /api/machines/tasks/:ref — inspect task state by ID or label
    if (request.method === "GET" && url.pathname.startsWith("/api/machines/tasks/")) {
      const ref = decodeURIComponent(url.pathname.slice("/api/machines/tasks/".length));
      const row = this.resolveTask(ref);
      if (!row) return Response.json({ error: "Task not found", ref }, { status: 404 });
      const taskId = String(row.id);
      const chunks = this.state.storage.sql
        .exec(`SELECT stream, chunk, created_at FROM task_chunks WHERE task_id = ? ORDER BY id ASC`, taskId)
        .toArray();
      const inbox = this.state.storage.sql
        .exec(`SELECT id, sender, message, created_at FROM task_inbox WHERE task_id = ? ORDER BY id ASC`, taskId)
        .toArray();
      return Response.json({
        taskId,
        label: row.label ?? null,
        requestedTarget: row.requested_target,
        requiredTag: row.required_tag,
        assignedMachine: String(row.assigned_machine),
        fallbackUsed: Boolean(row.fallback_used),
        command: String(row.command),
        status: String(row.status),
        programStatus: String(row.program_status),
        chunks,
        inbox,
        result: row.result_json ? JSON.parse(String(row.result_json)) : null,
        leaderNode: getProcessId(),
      });
    }

    // GET /api/machines — list all machines in the mesh
    return Response.json({
      machines: this.listMachines(now),
      entryNode,
      leaderNode: getProcessId(),
      forwarded: entryNode !== getProcessId(),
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
          "GET  /api/machines                     (multi-machine mesh)",
          "POST /api/machines/register",
          "POST /api/machines/pair",
          "POST /api/machines/dispatch",
          "POST /api/machines/:id/poll",
          "GET  /api/machines/events",
          "GET  /api/machines/tasks/:ref",
          "POST /api/machines/tasks/:ref/send",
          "POST /api/machines/tasks/:ref/status",
          "POST /api/machines/tasks/:ref/chunk",
          "POST /api/machines/tasks/:ref/complete",
        ],
      });
    }

    // Universal headless `chat` SDK webhook: POST /api/chat/:platform/webhook
    if (segments[0] === "api" && segments[1] === "chat" && segments[2] && segments[3] === "webhook") {
      const platform = decodeURIComponent(segments[2]);
      const rawBody = await request.text();

      // Verify HMAC-SHA256 webhook signature when WEBHOOK_SECRET is configured
      if (env?.WEBHOOK_SECRET) {
        const slackSig = request.headers.get("x-slack-signature");
        const slackTs = request.headers.get("x-slack-request-timestamp") ?? "";
        const genericSig = request.headers.get("x-nomadic-signature");
        const valid = slackSig
          ? await verifyHmacSha256(env.WEBHOOK_SECRET, `v0:${slackTs}:${rawBody}`, slackSig)
          : genericSig
            ? await verifyHmacSha256(env.WEBHOOK_SECRET, rawBody, genericSig)
            : false;
        if (!valid) {
          return Response.json({ error: "Invalid webhook signature" }, { status: 401 });
        }
      }

      const payload = (JSON.parse(rawBody || "{}") ?? {}) as {
        type?: string;
        challenge?: string;
        threadId?: string;
        channel?: string;
        threadTs?: string;
        sender?: string;
        text?: string;
        attachment?: { name: string; content: string; contentType?: string };
      };

      // Slack Events API URL verification handshake
      if (payload.type === "url_verification" && payload.challenge) {
        return Response.json({ challenge: payload.challenge });
      }

      const threadId = payload.threadId ?? payload.threadTs ?? "default";

      // Direct Chat -> Machine dispatch: `/run [@machine] <command>`
      let dispatched: Record<string, unknown> | null = null;
      const text = (payload.text ?? "").trim();
      if (text.startsWith("/run ")) {
        const rest = text.slice(5).trim();
        const match = /^@([a-zA-Z0-9_-]+)\s+(.+)$/.exec(rest);
        const targetMachine = match ? `@${match[1]}` : undefined;
        const command = match ? match[2]! : rest;
        const meshId = ctx.exports.MachineRegistryDO.idFromName("global-mesh");
        const dispatchRes = await ctx.exports.MachineRegistryDO.get(meshId).fetch(
          new Request(new URL("/api/machines/dispatch", url.origin).toString(), {
            method: "POST",
            headers: { "content-type": "application/json", "x-entry-node": getProcessId() },
            body: JSON.stringify({
              label: `thread-${threadId}`,
              targetMachine,
              command,
            }),
          }),
        );
        if (dispatchRes.ok) {
          dispatched = (await dispatchRes.json()) as Record<string, unknown>;
        }
      }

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
      const doRes = await ctx.exports.TeleportAgentDO.get(doId).fetch(rewritten);
      if (!dispatched) return doRes;
      const bodyJson = (await doRes.json()) as Record<string, unknown>;
      return Response.json({ ...bodyJson, dispatched });
    }

    // Bearer token check for all authenticated /api/* routes when NOMADIC_TOKEN is configured
    if (!verifyBearerToken(request, env?.NOMADIC_TOKEN)) {
      return Response.json({ error: "Unauthorized" }, { status: 401 });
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

    if (segments[0] === "api" && segments[1] === "machines") {
      const id = ctx.exports.MachineRegistryDO.idFromName("global-mesh");
      return ctx.exports.MachineRegistryDO.get(id).fetch(forward(request, env));
    }

    return Response.json({ error: "Not Found" }, { status: 404 });
  },
};

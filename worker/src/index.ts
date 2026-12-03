// Cloud-agnostic Durable Objects Worker for workerd clusters & Cloudflare Workers.
// Runs identically on local Docker (Laptop + Cloud Standby), Kubernetes, AWS, Neon, or Cloudflare.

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
  CLOUD_TARGET?: string;
  NODE_ROLE?: string; // "laptop" | "cloud"
  // Optional Neon Postgres HTTP SQL mirror
  NEON_HTTP_SQL_URL?: string;
  NEON_CONNECTION_STRING?: string;
  // Optional outbound phone/chat channels
  TWILIO_ACCOUNT_SID?: string;
  TWILIO_AUTH_TOKEN?: string;
  TWILIO_FROM?: string;
  PHONE_TO?: string;
  RESEND_API_KEY?: string;
  EMAIL_FROM?: string;
  EMAIL_TO?: string;
  CHAT_WEBHOOK_URL?: string;
}

interface SqlStorage {
  exec(query: string, ...bindings: unknown[]): {
    toArray(): Record<string, unknown>[];
    one(): Record<string, unknown>;
  };
}

interface DurableObjectStorage {
  sql: SqlStorage;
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
// 1. CounterDO — Linearizable SQLite Counter & Cross-Node Leader Routing Proof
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
      CREATE TABLE IF NOT EXISTS counter_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        delta INTEGER NOT NULL,
        total INTEGER NOT NULL,
        entry_node TEXT NOT NULL,
        leader_node TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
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

      const row = this.state.storage.sql
        .exec(`SELECT total FROM counter_state WHERE id = 1`)
        .one() as { total: number };
      const nextTotal = Number(row.total) + delta;

      this.state.storage.sql.exec(`UPDATE counter_state SET total = ? WHERE id = 1`, nextTotal);
      this.state.storage.sql.exec(
        `INSERT INTO counter_events (delta, total, entry_node, leader_node, created_at) VALUES (?, ?, ?, ?, ?)`,
        delta,
        nextTotal,
        entryNode,
        getProcessId(),
        new Date().toISOString(),
      );

      return Response.json({
        total: nextTotal,
        delta,
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
        objectId: this.state.id.toString(),
      });
    }

    const row = this.state.storage.sql
      .exec(`SELECT total FROM counter_state WHERE id = 1`)
      .one() as { total: number };
    const recent = this.state.storage.sql
      .exec(
        `SELECT id, delta, total, entry_node, leader_node, created_at FROM counter_events ORDER BY id DESC LIMIT 10`,
      )
      .toArray();

    return Response.json({
      total: Number(row.total),
      entryNode,
      leaderNode: getProcessId(),
      forwarded: entryNode !== getProcessId(),
      objectId: this.state.id.toString(),
      recentEvents: recent,
    });
  }
}

// ---------------------------------------------------------------------------
// 2. AgentSessionDO — Stateful AI Agent Memory, Checkpoints & Durable Alarms
// ---------------------------------------------------------------------------
export class AgentSessionDO {
  private state: DurableObjectState;
  private initialized = false;

  constructor(state: DurableObjectState) {
    this.state = state;
  }

  private ensureSchema() {
    if (this.initialized) return;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        role TEXT NOT NULL,
        content TEXT NOT NULL,
        tool_name TEXT,
        leader_node TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS checkpoints (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        step TEXT NOT NULL,
        state_json TEXT NOT NULL,
        leader_node TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
    `);
    this.initialized = true;
  }

  async alarm(): Promise<void> {
    this.ensureSchema();
    this.state.storage.sql.exec(
      `INSERT INTO messages (role, content, tool_name, leader_node, created_at) VALUES (?, ?, ?, ?, ?)`,
      "system",
      `Durable alarm fired on leader node ${getProcessId()}`,
      "alarm",
      getProcessId(),
      new Date().toISOString(),
    );
  }

  async fetch(request: Request): Promise<Response> {
    this.ensureSchema();
    const url = new URL(request.url);
    const entryNode = request.headers.get("x-entry-node") ?? getProcessId();

    if (request.method === "POST" && url.pathname.endsWith("/message")) {
      const body = (await request.json().catch(() => ({}))) as {
        role?: string;
        content?: string;
        toolName?: string;
      };
      const role = body.role ?? "user";
      const content = body.content ?? "";
      if (!content) {
        return Response.json({ error: "content is required" }, { status: 400 });
      }
      this.state.storage.sql.exec(
        `INSERT INTO messages (role, content, tool_name, leader_node, created_at) VALUES (?, ?, ?, ?, ?)`,
        role,
        content,
        body.toolName ?? null,
        getProcessId(),
        new Date().toISOString(),
      );
      return Response.json({
        ok: true,
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
      });
    }

    if (request.method === "POST" && url.pathname.endsWith("/checkpoint")) {
      const body = (await request.json().catch(() => ({}))) as {
        step?: string;
        state?: unknown;
      };
      const step = body.step ?? "unnamed";
      this.state.storage.sql.exec(
        `INSERT INTO checkpoints (step, state_json, leader_node, created_at) VALUES (?, ?, ?, ?)`,
        step,
        JSON.stringify(body.state ?? {}),
        getProcessId(),
        new Date().toISOString(),
      );
      return Response.json({
        ok: true,
        step,
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
      });
    }

    if (request.method === "POST" && url.pathname.endsWith("/schedule")) {
      const body = (await request.json().catch(() => ({}))) as { delayMs?: number };
      const delayMs = Math.max(500, Math.min(300_000, Number(body.delayMs ?? 3000)));
      const fireAt = Date.now() + delayMs;
      await this.state.storage.setAlarm(fireAt);
      return Response.json({
        ok: true,
        scheduledFor: new Date(fireAt).toISOString(),
        entryNode,
        leaderNode: getProcessId(),
      });
    }

    const messages = this.state.storage.sql
      .exec(`SELECT id, role, content, tool_name, leader_node, created_at FROM messages ORDER BY id ASC`)
      .toArray();
    const checkpoints = this.state.storage.sql
      .exec(`SELECT id, step, state_json, leader_node, created_at FROM checkpoints ORDER BY id ASC`)
      .toArray();
    const nextAlarm = await this.state.storage.getAlarm();

    return Response.json({
      entryNode,
      leaderNode: getProcessId(),
      forwarded: entryNode !== getProcessId(),
      nextAlarm: nextAlarm ? new Date(nextAlarm).toISOString() : null,
      messages,
      checkpoints,
    });
  }
}

// ---------------------------------------------------------------------------
// 3. LockDO — Distributed Mutex (with Fencing Tokens) & Token-Bucket Limiter
// ---------------------------------------------------------------------------
export class LockDO {
  private state: DurableObjectState;
  private initialized = false;

  constructor(state: DurableObjectState) {
    this.state = state;
  }

  private ensureSchema() {
    if (this.initialized) return;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS lock_lease (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        holder TEXT,
        fencing_token INTEGER NOT NULL DEFAULT 0,
        expires_at INTEGER NOT NULL DEFAULT 0
      );
      INSERT OR IGNORE INTO lock_lease (id, holder, fencing_token, expires_at) VALUES (1, NULL, 0, 0);

      CREATE TABLE IF NOT EXISTS rate_bucket (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        tokens REAL NOT NULL DEFAULT 10,
        updated_at INTEGER NOT NULL DEFAULT 0
      );
      INSERT OR IGNORE INTO rate_bucket (id, tokens, updated_at) VALUES (1, 10, 0);
    `);
    this.initialized = true;
  }

  async fetch(request: Request): Promise<Response> {
    this.ensureSchema();
    const url = new URL(request.url);
    const entryNode = request.headers.get("x-entry-node") ?? getProcessId();
    const now = Date.now();

    if (request.method === "POST" && url.pathname.endsWith("/acquire")) {
      const body = (await request.json().catch(() => ({}))) as { holder?: string; ttlMs?: number };
      const holder = body.holder ?? `client-${crypto.randomUUID().slice(0, 6)}`;
      const ttlMs = Math.max(1000, Math.min(300_000, Number(body.ttlMs ?? 15_000)));

      const current = this.state.storage.sql
        .exec(`SELECT holder, fencing_token, expires_at FROM lock_lease WHERE id = 1`)
        .one() as { holder: string | null; fencing_token: number; expires_at: number };

      const expired = Number(current.expires_at) <= now;
      if (current.holder && current.holder !== holder && !expired) {
        return Response.json(
          {
            acquired: false,
            holder: current.holder,
            fencingToken: Number(current.fencing_token),
            expiresInMs: Number(current.expires_at) - now,
            entryNode,
            leaderNode: getProcessId(),
          },
          { status: 409 },
        );
      }

      const nextToken = Number(current.fencing_token) + 1;
      const expiresAt = now + ttlMs;
      this.state.storage.sql.exec(
        `UPDATE lock_lease SET holder = ?, fencing_token = ?, expires_at = ? WHERE id = 1`,
        holder,
        nextToken,
        expiresAt,
      );

      return Response.json({
        acquired: true,
        holder,
        fencingToken: nextToken,
        expiresAt: new Date(expiresAt).toISOString(),
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
      });
    }

    if (request.method === "POST" && url.pathname.endsWith("/release")) {
      const body = (await request.json().catch(() => ({}))) as { holder?: string };
      const current = this.state.storage.sql
        .exec(`SELECT holder, fencing_token FROM lock_lease WHERE id = 1`)
        .one() as { holder: string | null; fencing_token: number };

      if (body.holder && current.holder && current.holder !== body.holder) {
        return Response.json(
          { released: false, reason: "held by another client", holder: current.holder },
          { status: 403 },
        );
      }

      this.state.storage.sql.exec(`UPDATE lock_lease SET holder = NULL, expires_at = 0 WHERE id = 1`);
      return Response.json({
        released: true,
        entryNode,
        leaderNode: getProcessId(),
      });
    }

    if (request.method === "POST" && url.pathname.endsWith("/ratelimit")) {
      const body = (await request.json().catch(() => ({}))) as {
        capacity?: number;
        refillPerSec?: number;
        cost?: number;
      };
      const capacity = Math.max(1, Number(body.capacity ?? 5));
      const refillPerSec = Math.max(0.1, Number(body.refillPerSec ?? 1));
      const cost = Math.max(1, Number(body.cost ?? 1));

      const row = this.state.storage.sql
        .exec(`SELECT tokens, updated_at FROM rate_bucket WHERE id = 1`)
        .one() as { tokens: number; updated_at: number };

      const prevUpdated = Number(row.updated_at);
      const currentTokens =
        prevUpdated === 0
          ? capacity
          : Math.min(capacity, Number(row.tokens) + ((now - prevUpdated) / 1000) * refillPerSec);

      if (currentTokens < cost) {
        this.state.storage.sql.exec(
          `UPDATE rate_bucket SET tokens = ?, updated_at = ? WHERE id = 1`,
          currentTokens,
          now,
        );
        return Response.json(
          {
            allowed: false,
            remaining: Number(currentTokens.toFixed(2)),
            retryAfterMs: Math.ceil(((cost - currentTokens) / refillPerSec) * 1000),
            entryNode,
            leaderNode: getProcessId(),
          },
          { status: 429 },
        );
      }

      const remaining = currentTokens - cost;
      this.state.storage.sql.exec(
        `UPDATE rate_bucket SET tokens = ?, updated_at = ? WHERE id = 1`,
        remaining,
        now,
      );

      return Response.json({
        allowed: true,
        remaining: Number(remaining.toFixed(2)),
        capacity,
        entryNode,
        leaderNode: getProcessId(),
        forwarded: entryNode !== getProcessId(),
      });
    }

    const lease = this.state.storage.sql
      .exec(`SELECT holder, fencing_token, expires_at FROM lock_lease WHERE id = 1`)
      .one();
    return Response.json({ lease, entryNode, leaderNode: getProcessId() });
  }
}

// ---------------------------------------------------------------------------
// 4. TeleportAgentDO — "Close Your Laptop" Local ↔ Cloud Teleporting AI Agent
//    with Realtime WebSockets, Durable Steps, Neon Sync & Phone Messaging
// ---------------------------------------------------------------------------
const MISSION_STEPS = [
  {
    index: 0,
    name: "Plan & Gather Context",
    laptopTools: "local-fs + local-git + local-ollama",
    cloudTools: "github-api + neon-pg + cloud-llm",
  },
  {
    index: 1,
    name: "Run Analysis & Draft Action",
    laptopTools: "local-tests + local-ollama",
    cloudTools: "cloud-sandbox + frontier-llm",
  },
  {
    index: 2,
    name: "Await Phone Approval (SMS / Email / Chat)",
    laptopTools: "phone-bridge (SMS/Email/Chat SDK)",
    cloudTools: "phone-bridge (SMS/Email/Chat SDK)",
  },
  {
    index: 3,
    name: "Execute Approved Action & Archive to Neon",
    laptopTools: "local-commit + neon-sync",
    cloudTools: "cloud-deploy + neon-sync + phone-receipt",
  },
] as const;

export class TeleportAgentDO {
  private state: DurableObjectState;
  private env: Env;
  private initialized = false;

  constructor(state: DurableObjectState, env: Env) {
    this.state = state;
    this.env = env;
  }

  private getCurrentTier(request?: Request): "laptop" | "cloud" {
    const headerTier = request?.headers.get("x-compute-tier");
    if (headerTier === "laptop" || headerTier === "cloud") return headerTier;
    return this.env?.NODE_ROLE === "laptop" ? "laptop" : "cloud";
  }

  private ensureSchema() {
    if (this.initialized) return;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS mission (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        session_id TEXT NOT NULL DEFAULT 'default',
        goal TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'idle',
        current_step INTEGER NOT NULL DEFAULT 0,
        last_tier TEXT NOT NULL DEFAULT 'unknown',
        last_leader TEXT NOT NULL DEFAULT '',
        teleport_count INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL DEFAULT ''
      );
      INSERT OR IGNORE INTO mission (id, status, current_step, last_tier, last_leader, teleport_count, updated_at)
      VALUES (1, 'idle', 0, 'unknown', '', 0, '');

      CREATE TABLE IF NOT EXISTS steps (
        step_index INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        status TEXT NOT NULL,
        executed_on_tier TEXT,
        executed_on_node TEXT,
        capability_profile TEXT,
        output TEXT,
        completed_at TEXT
      );

      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        kind TEXT NOT NULL,
        tier TEXT NOT NULL,
        leader_node TEXT NOT NULL,
        message TEXT NOT NULL,
        created_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS phone_messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        direction TEXT NOT NULL,
        channel TEXT NOT NULL,
        sender TEXT NOT NULL,
        recipient TEXT NOT NULL,
        body TEXT NOT NULL,
        delivery_status TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
    `);
    this.initialized = true;
  }

  private broadcast(payload: Record<string, unknown>) {
    const text = JSON.stringify({ ...payload, ts: new Date().toISOString() });
    for (const ws of this.state.getWebSockets()) {
      try {
        ws.send(text);
      } catch {
        // Ignore closed sockets
      }
    }
  }

  private recordEvent(kind: string, tier: string, message: string) {
    const now = new Date().toISOString();
    this.state.storage.sql.exec(
      `INSERT INTO events (kind, tier, leader_node, message, created_at) VALUES (?, ?, ?, ?, ?)`,
      kind,
      tier,
      getProcessId(),
      message,
      now,
    );
    this.broadcast({ type: "event", kind, tier, leaderNode: getProcessId(), message });
  }

  private async syncToNeon(eventType: string, payload: Record<string, unknown>): Promise<string> {
    if (!this.env?.NEON_HTTP_SQL_URL || !this.env?.NEON_CONNECTION_STRING) {
      return "skipped (NEON_HTTP_SQL_URL not configured)";
    }
    try {
      const res = await fetch(this.env.NEON_HTTP_SQL_URL, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "Neon-Connection-String": this.env.NEON_CONNECTION_STRING,
        },
        body: JSON.stringify({
          query: `INSERT INTO duragob_agent_log (object_id, event_type, leader_node, payload_json, created_at) VALUES ($1, $2, $3, $4, NOW())`,
          params: [this.state.id.toString(), eventType, getProcessId(), JSON.stringify(payload)],
        }),
      });
      return res.ok ? "synced" : `neon-http-${res.status}`;
    } catch {
      return "neon-unreachable";
    }
  }

  private async dispatchPhoneMessage(
    channel: "sms" | "email" | "chat",
    recipient: string,
    body: string,
  ): Promise<string> {
    let deliveryStatus = "simulated-local";

    if (
      channel === "sms" &&
      this.env?.TWILIO_ACCOUNT_SID &&
      this.env?.TWILIO_AUTH_TOKEN &&
      this.env?.TWILIO_FROM
    ) {
      const form = new URLSearchParams({
        To: recipient || this.env.PHONE_TO || "",
        From: this.env.TWILIO_FROM,
        Body: body,
      });
      const auth = btoa(`${this.env.TWILIO_ACCOUNT_SID}:${this.env.TWILIO_AUTH_TOKEN}`);
      const r = await fetch(
        `https://api.twilio.com/2010-04-01/Accounts/${this.env.TWILIO_ACCOUNT_SID}/Messages.json`,
        {
          method: "POST",
          headers: { Authorization: `Basic ${auth}`, "Content-Type": "application/x-www-form-urlencoded" },
          body: form.toString(),
        },
      ).catch(() => null);
      deliveryStatus = r?.ok ? "sent-twilio" : `twilio-err-${r?.status ?? "net"}`;
    } else if (channel === "email" && this.env?.RESEND_API_KEY) {
      const r = await fetch("https://api.resend.com/emails", {
        method: "POST",
        headers: {
          Authorization: `Bearer ${this.env.RESEND_API_KEY}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          from: this.env.EMAIL_FROM ?? "duragob@example.com",
          to: [recipient || this.env.EMAIL_TO || "user@example.com"],
          subject: "[Duragob Agent] Action needed while laptop is away",
          text: body,
        }),
      }).catch(() => null);
      deliveryStatus = r?.ok ? "sent-resend" : `resend-err-${r?.status ?? "net"}`;
    } else if (channel === "chat" && this.env?.CHAT_WEBHOOK_URL) {
      const r = await fetch(this.env.CHAT_WEBHOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ text: body, channel: "duragob", recipient }),
      }).catch(() => null);
      deliveryStatus = r?.ok ? "sent-webhook" : `webhook-err-${r?.status ?? "net"}`;
    }

    const now = new Date().toISOString();
    this.state.storage.sql.exec(
      `INSERT INTO phone_messages (direction, channel, sender, recipient, body, delivery_status, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      "outbound",
      channel,
      `agent@${getProcessId()}`,
      recipient,
      body,
      deliveryStatus,
      now,
    );
    this.broadcast({
      type: "phone_message",
      direction: "outbound",
      channel,
      sender: `agent@${getProcessId()}`,
      recipient,
      body,
      deliveryStatus,
    });
    return deliveryStatus;
  }

  private detectTeleport(tier: "laptop" | "cloud") {
    const m = this.state.storage.sql
      .exec(`SELECT last_tier, last_leader, teleport_count, status FROM mission WHERE id = 1`)
      .one() as { last_tier: string; last_leader: string; teleport_count: number; status: string };

    const pid = getProcessId();
    if (m.last_leader && m.last_leader !== pid) {
      const nextCount = Number(m.teleport_count) + 1;
      this.state.storage.sql.exec(
        `UPDATE mission SET last_tier = ?, last_leader = ?, teleport_count = ?, updated_at = ? WHERE id = 1`,
        tier,
        pid,
        nextCount,
        new Date().toISOString(),
      );
      this.recordEvent(
        "teleport",
        tier,
        `Teleported from ${m.last_tier} (${m.last_leader}) -> ${tier} (${pid}) with SQLite state intact`,
      );
      return true;
    }

    if (m.last_leader !== pid || m.last_tier !== tier) {
      this.state.storage.sql.exec(
        `UPDATE mission SET last_tier = ?, last_leader = ?, updated_at = ? WHERE id = 1`,
        tier,
        pid,
        new Date().toISOString(),
      );
    }
    return false;
  }

  private async advanceStep(tier: "laptop" | "cloud") {
    this.detectTeleport(tier);
    const m = this.state.storage.sql
      .exec(`SELECT goal, status, current_step FROM mission WHERE id = 1`)
      .one() as { goal: string; status: string; current_step: number };

    if (m.status !== "running") return;

    const stepIdx = Number(m.current_step);
    const stepDef = MISSION_STEPS[stepIdx];
    if (!stepDef) {
      this.state.storage.sql.exec(
        `UPDATE mission SET status = 'completed', updated_at = ? WHERE id = 1`,
        new Date().toISOString(),
      );
      return;
    }

    const capProfile = tier === "laptop" ? stepDef.laptopTools : stepDef.cloudTools;
    const now = new Date().toISOString();

    if (stepIdx === 2) {
      // Human-in-the-loop phone approval gate!
      this.state.storage.sql.exec(
        `INSERT OR REPLACE INTO steps (step_index, name, status, executed_on_tier, executed_on_node, capability_profile, output, completed_at)
         VALUES (?, ?, 'waiting_approval', ?, ?, ?, ?, ?)`,
        stepIdx,
        stepDef.name,
        tier,
        getProcessId(),
        capProfile,
        `Paused on ${tier} (${getProcessId()}). Text/email "APPROVE" to continue.`,
        now,
      );
      this.state.storage.sql.exec(
        `UPDATE mission SET status = 'waiting_approval', updated_at = ? WHERE id = 1`,
        now,
      );
      this.recordEvent(
        "approval_requested",
        tier,
        `Step 3 paused for phone approval while running on ${tier} (${getProcessId()})`,
      );
      await this.dispatchPhoneMessage(
        "sms",
        this.env?.PHONE_TO ?? "+15550199",
        `[Duragob on ${tier.toUpperCase()}] Mission "${m.goal}" is ready for sign-off. Reply APPROVE or REJECT.`,
      );
      await this.syncToNeon("approval_requested", { goal: m.goal, tier, step: stepDef.name });
      this.broadcast({ type: "state", state: this.getSnapshot(tier) });
      return;
    }

    const output = `Executed "${stepDef.name}" on ${tier} (${getProcessId()}) using [${capProfile}] for goal: ${m.goal}`;
    this.state.storage.sql.exec(
      `INSERT OR REPLACE INTO steps (step_index, name, status, executed_on_tier, executed_on_node, capability_profile, output, completed_at)
       VALUES (?, ?, 'completed', ?, ?, ?, ?, ?)`,
      stepIdx,
      stepDef.name,
      tier,
      getProcessId(),
      capProfile,
      output,
      now,
    );

    const nextStep = stepIdx + 1;
    const isDone = nextStep >= MISSION_STEPS.length;
    this.state.storage.sql.exec(
      `UPDATE mission SET current_step = ?, status = ?, updated_at = ? WHERE id = 1`,
      nextStep,
      isDone ? "completed" : "running",
      now,
    );

    this.recordEvent("step_completed", tier, output);
    await this.syncToNeon("step_completed", { step: stepDef.name, tier, output });

    if (isDone) {
      await this.dispatchPhoneMessage(
        "email",
        this.env?.EMAIL_TO ?? "you@example.com",
        `[Duragob Complete] Mission "${m.goal}" finished on ${tier.toUpperCase()} (${getProcessId()}). All checkpoints archived.`,
      );
    } else {
      // Schedule next durable step via alarm — survives laptop close + cloud failover!
      await this.state.storage.setAlarm(Date.now() + 2500);
    }

    this.broadcast({ type: "state", state: this.getSnapshot(tier) });
  }

  private getSnapshot(tier: "laptop" | "cloud") {
    const mission = this.state.storage.sql.exec(`SELECT * FROM mission WHERE id = 1`).one();
    const steps = this.state.storage.sql
      .exec(`SELECT * FROM steps ORDER BY step_index ASC`)
      .toArray();
    const events = this.state.storage.sql
      .exec(`SELECT * FROM events ORDER BY id DESC LIMIT 25`)
      .toArray();
    const phoneMessages = this.state.storage.sql
      .exec(`SELECT * FROM phone_messages ORDER BY id ASC`)
      .toArray();

    return {
      activeTier: tier,
      leaderNode: getProcessId(),
      connectedSockets: this.state.getWebSockets().length,
      mission,
      steps,
      events,
      phoneMessages,
    };
  }

  async alarm(): Promise<void> {
    this.ensureSchema();
    const tier = this.getCurrentTier();
    await this.advanceStep(tier);
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    this.ensureSchema();
    const text = typeof message === "string" ? message : new TextDecoder().decode(message);
    if (text === "ping") {
      ws.send(JSON.stringify({ type: "pong", leaderNode: getProcessId() }));
    }
  }

  async webSocketClose(): Promise<void> {
    // Handled cleanly by hibernatable WebSockets
  }

  async fetch(request: Request): Promise<Response> {
    this.ensureSchema();
    const url = new URL(request.url);
    const tier = this.getCurrentTier(request);
    const entryNode = request.headers.get("x-entry-node") ?? getProcessId();

    // Live WebSocket upgrade for real-time streaming
    if (request.headers.get("Upgrade")?.toLowerCase() === "websocket") {
      this.detectTeleport(tier);
      const pair = new WebSocketPair();
      this.state.acceptWebSocket(pair[1]);
      pair[1].send(JSON.stringify({ type: "state", state: this.getSnapshot(tier) }));
      return new Response(null, { status: 101, webSocket: pair[0] } as ResponseInit);
    }

    // Start a new durable teleporting agent mission
    if (request.method === "POST" && url.pathname.endsWith("/start")) {
      const body = (await request.json().catch(() => ({}))) as { goal?: string; autoAdvance?: boolean };
      const goal = body.goal?.trim() || "Audit repo, run checks, and prepare release PR";
      const now = new Date().toISOString();

      this.state.storage.sql.exec(`DELETE FROM steps`);
      this.state.storage.sql.exec(`DELETE FROM events`);
      this.state.storage.sql.exec(`DELETE FROM phone_messages`);

      for (const s of MISSION_STEPS) {
        this.state.storage.sql.exec(
          `INSERT INTO steps (step_index, name, status) VALUES (?, ?, 'pending')`,
          s.index,
          s.name,
        );
      }

      this.state.storage.sql.exec(
        `UPDATE mission SET goal = ?, status = 'running', current_step = 0, last_tier = ?, last_leader = ?, teleport_count = 0, updated_at = ? WHERE id = 1`,
        goal,
        tier,
        getProcessId(),
        now,
      );

      this.recordEvent("mission_started", tier, `Started mission "${goal}" on ${tier} (${getProcessId()})`);
      await this.advanceStep(tier);

      return Response.json({
        ok: true,
        entryNode,
        forwarded: entryNode !== getProcessId(),
        ...this.getSnapshot(tier),
      });
    }

    // Manually advance a step (handy for scripted demos & tests)
    if (request.method === "POST" && url.pathname.endsWith("/step")) {
      await this.advanceStep(tier);
      return Response.json({
        ok: true,
        entryNode,
        forwarded: entryNode !== getProcessId(),
        ...this.getSnapshot(tier),
      });
    }

    // Inbound phone/chat webhook: SMS (Twilio form or JSON), Email, or Chat SDK
    if (request.method === "POST" && url.pathname.includes("/inbound/")) {
      this.detectTeleport(tier);
      const channel = (url.pathname.split("/inbound/")[1] ?? "sms") as "sms" | "email" | "chat";
      const contentType = request.headers.get("content-type") ?? "";

      let sender = "phone-user";
      let text = "";

      if (contentType.includes("application/x-www-form-urlencoded")) {
        const form = new URLSearchParams(await request.text());
        sender = form.get("From") ?? "twilio-sms";
        text = (form.get("Body") ?? "").trim();
      } else {
        const json = (await request.json().catch(() => ({}))) as {
          from?: string;
          sender?: string;
          text?: string;
          body?: string;
        };
        sender = json.from ?? json.sender ?? `${channel}-user`;
        text = (json.text ?? json.body ?? "").trim();
      }

      const now = new Date().toISOString();
      this.state.storage.sql.exec(
        `INSERT INTO phone_messages (direction, channel, sender, recipient, body, delivery_status, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        "inbound",
        channel,
        sender,
        `agent@${getProcessId()}`,
        text,
        "received",
        now,
      );

      this.broadcast({
        type: "phone_message",
        direction: "inbound",
        channel,
        sender,
        body: text,
      });

      const upper = text.toUpperCase();
      const m = this.state.storage.sql
        .exec(`SELECT status, current_step FROM mission WHERE id = 1`)
        .one() as { status: string; current_step: number };

      let reply = `Received on ${tier} (${getProcessId()}): "${text}"`;

      if (m.status === "waiting_approval" && (upper.includes("APPROVE") || upper === "YES" || upper === "Y")) {
        this.state.storage.sql.exec(
          `UPDATE steps SET status = 'completed', output = ?, completed_at = ? WHERE step_index = 2`,
          `Approved via ${channel.toUpperCase()} by ${sender} on ${tier} (${getProcessId()})`,
          now,
        );
        this.state.storage.sql.exec(
          `UPDATE mission SET status = 'running', current_step = 3, updated_at = ? WHERE id = 1`,
          now,
        );
        this.recordEvent("approved_via_phone", tier, `Approved via ${channel} from ${sender} -> resuming Step 4`);
        await this.advanceStep(tier);
        reply = `Approved! Step 4 completed on ${tier.toUpperCase()} (${getProcessId()}).`;
      } else if (m.status === "waiting_approval" && (upper.includes("REJECT") || upper === "NO")) {
        this.state.storage.sql.exec(
          `UPDATE steps SET status = 'rejected', output = ?, completed_at = ? WHERE step_index = 2`,
          `Rejected via ${channel.toUpperCase()} by ${sender}`,
          now,
        );
        this.state.storage.sql.exec(
          `UPDATE mission SET status = 'rejected', updated_at = ? WHERE id = 1`,
          now,
        );
        this.recordEvent("rejected_via_phone", tier, `Mission rejected via ${channel} by ${sender}`);
        reply = `Mission halted per your ${channel} reply.`;
      } else {
        this.recordEvent("phone_instruction", tier, `Inbound ${channel} from ${sender}: "${text}"`);
      }

      await this.syncToNeon("inbound_message", { channel, sender, text, tier });
      this.broadcast({ type: "state", state: this.getSnapshot(tier) });

      if (contentType.includes("application/x-www-form-urlencoded")) {
        return new Response(`<?xml version="1.0" encoding="UTF-8"?><Response><Message>${reply}</Message></Response>`, {
          headers: { "content-type": "text/xml" },
        });
      }

      return Response.json({
        ok: true,
        reply,
        entryNode,
        forwarded: entryNode !== getProcessId(),
        ...this.getSnapshot(tier),
      });
    }

    this.detectTeleport(tier);
    return Response.json({
      entryNode,
      forwarded: entryNode !== getProcessId(),
      ...this.getSnapshot(tier),
    });
  }
}

// ---------------------------------------------------------------------------
// Router & Interactive "Laptop ↔ Cloud + Phone" Dashboard
// ---------------------------------------------------------------------------
function forwardWithEntryNode(request: Request, env: Env): Request {
  const headers = new Headers(request.headers);
  headers.set("x-entry-node", getProcessId());
  if (!headers.has("x-compute-tier")) {
    headers.set("x-compute-tier", env?.NODE_ROLE === "laptop" ? "laptop" : "cloud");
  }
  return new Request(request.url, {
    method: request.method,
    headers,
    body: request.method === "GET" || request.method === "HEAD" ? undefined : request.body,
  });
}

const DASHBOARD_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Duragob — Local ↔ Cloud Teleporting AI Agent</title>
  <style>
    :root { color-scheme: dark; --bg:#0b0f17; --card:#131a26; --border:#263042; --fg:#e6edf3; --muted:#8b9bb4; --accent:#58a6ff; --green:#3fb950; --amber:#d29922; --purple:#a371f7; }
    * { box-sizing: border-box; }
    body { margin:0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background:var(--bg); color:var(--fg); padding:24px; max-width:1080px; margin-inline:auto; }
    header { display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px; margin-bottom:20px; }
    h1 { margin:0; font-size:1.5rem; }
    .sub { margin:4px 0 0; color:var(--muted); font-size:0.9rem; }
    .pill { font-family:ui-monospace,monospace; font-size:12px; padding:5px 10px; border-radius:999px; border:1px solid var(--border); background:#182234; }
    .pill.laptop { border-color:var(--green); color:var(--green); }
    .pill.cloud { border-color:var(--purple); color:var(--purple); }
    .layout { display:grid; grid-template-columns:1.3fr 1fr; gap:18px; }
    @media (max-width: 820px) { .layout { grid-template-columns:1fr; } }
    .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:16px; }
    .card h2 { margin:0 0 12px; font-size:1rem; display:flex; justify-content:space-between; align-items:center; }
    .row { display:flex; gap:8px; margin-bottom:12px; flex-wrap:wrap; }
    input, select { background:var(--bg); border:1px solid var(--border); color:var(--fg); border-radius:8px; padding:8px 10px; font-size:13px; }
    input { flex:1; min-width:140px; }
    button { background:var(--accent); color:#0b0f17; border:none; border-radius:8px; padding:8px 14px; font-weight:600; cursor:pointer; font-size:13px; }
    button.sec { background:#1d2636; color:var(--fg); border:1px solid var(--border); }
    button.approve { background:var(--green); color:#07130a; }
    .step { padding:10px; border:1px solid var(--border); border-radius:8px; margin-bottom:8px; background:var(--bg); }
    .step-top { display:flex; justify-content:space-between; font-size:13px; font-weight:600; }
    .step-meta { font-size:12px; color:var(--muted); margin-top:4px; font-family:ui-monospace,monospace; }
    .badge { font-size:11px; padding:2px 7px; border-radius:999px; font-family:ui-monospace,monospace; }
    .badge.completed { background:#133520; color:var(--green); }
    .badge.waiting_approval { background:#3b2c0c; color:var(--amber); }
    .badge.pending { background:#1c2330; color:var(--muted); }
    .phone { display:flex; flex-direction:column; gap:8px; max-height:300px; overflow:auto; padding:10px; background:var(--bg); border:1px solid var(--border); border-radius:10px; margin-bottom:10px; }
    .bubble { max-width:85%; padding:8px 11px; border-radius:10px; font-size:13px; line-height:1.35; }
    .bubble.outbound { align-self:flex-start; background:#1c2638; border:1px solid var(--border); }
    .bubble.inbound { align-self:flex-end; background:#183a24; border:1px solid #265c37; }
    .bubble .meta { font-size:10px; color:var(--muted); margin-bottom:3px; font-family:ui-monospace,monospace; }
    pre { background:var(--bg); border:1px solid var(--border); border-radius:8px; padding:10px; font-size:11px; max-height:180px; overflow:auto; margin:0; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Duragob — Local ↔ Cloud Teleporting AI Agent</h1>
      <p class="sub">Auto local compute until you close your laptop → seamless cloud takeover via shared S3/R2 + Neon + Phone Messaging</p>
    </div>
    <div style="display:flex;gap:8px;align-items:center;">
      <span class="pill" id="tierPill">connecting...</span>
      <span class="pill" id="wsPill">WS: connecting</span>
    </div>
  </header>

  <div class="layout">
    <div class="card">
      <h2>Durable Agent Mission <span id="teleportBadge" class="badge pending">0 teleports</span></h2>
      <div class="row">
        <input id="sessionId" value="my-agent" style="max-width:130px" />
        <input id="goalInput" value="Audit repo, run checks, and draft release PR" />
        <button onclick="startMission()">Start</button>
        <button class="sec" onclick="refreshState()">Refresh</button>
      </div>
      <div id="stepsBox"></div>
      <h2 style="margin-top:14px">Live Event Log</h2>
      <pre id="eventLog">Waiting for events...</pre>
    </div>

    <div class="card">
      <h2>Phone Bridge (SMS / Email / Chat SDK)</h2>
      <div class="phone" id="phoneBox">
        <div class="bubble outbound"><div class="meta">system</div>Start a mission — when it hits Step 3 (even after your laptop closes!), it will text/email your phone here.</div>
      </div>
      <div class="row">
        <select id="channelSelect">
          <option value="sms">SMS (Twilio)</option>
          <option value="email">Email (Resend/CF)</option>
          <option value="chat">Chat SDK</option>
        </select>
        <input id="phoneInput" placeholder="Reply APPROVE or send an instruction..." />
      </div>
      <div class="row">
        <button class="approve" onclick="sendPhone('APPROVE')">Reply APPROVE</button>
        <button class="sec" onclick="sendPhone()">Send Reply</button>
      </div>
    </div>
  </div>

  <script>
    let ws = null;
    const sid = () => encodeURIComponent(document.getElementById('sessionId').value || 'my-agent');

    function render(data) {
      const pill = document.getElementById('tierPill');
      const tier = data.activeTier || 'cloud';
      pill.className = 'pill ' + tier;
      pill.textContent = (tier === 'laptop' ? '💻 LAPTOP' : '☁️ CLOUD') + ' · node ' + data.leaderNode;

      const tCount = data.mission?.teleport_count ?? 0;
      const tb = document.getElementById('teleportBadge');
      tb.textContent = tCount + (tCount === 1 ? ' teleport' : ' teleports');
      tb.className = 'badge ' + (tCount > 0 ? 'completed' : 'pending');

      const stepsBox = document.getElementById('stepsBox');
      stepsBox.innerHTML = (data.steps || []).map(s => {
        const where = s.executed_on_tier ? (s.executed_on_tier === 'laptop' ? '💻 laptop' : '☁️ cloud') + ' (' + s.executed_on_node + ') · ' + s.capability_profile : 'queued';
        return '<div class="step"><div class="step-top"><span>' + (s.step_index + 1) + '. ' + s.name + '</span><span class="badge ' + s.status + '">' + s.status + '</span></div><div class="step-meta">' + where + '</div></div>';
      }).join('');

      const phoneBox = document.getElementById('phoneBox');
      if (data.phoneMessages && data.phoneMessages.length) {
        phoneBox.innerHTML = data.phoneMessages.map(m =>
          '<div class="bubble ' + m.direction + '"><div class="meta">' + m.direction.toUpperCase() + ' · ' + m.channel.toUpperCase() + ' · ' + m.delivery_status + '</div>' + m.body + '</div>'
        ).join('');
        phoneBox.scrollTop = phoneBox.scrollHeight;
      }

      document.getElementById('eventLog').textContent = (data.events || [])
        .map(e => '[' + e.tier + ':' + e.leader_node + '] ' + e.kind + ' — ' + e.message)
        .join('\\n') || 'No events yet.';
    }

    function connectWS() {
      if (ws) try { ws.close(); } catch {}
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      ws = new WebSocket(proto + '//' + location.host + '/api/teleport/' + sid() + '/ws');
      ws.onopen = () => document.getElementById('wsPill').textContent = 'WS: live';
      ws.onclose = () => {
        document.getElementById('wsPill').textContent = 'WS: reconnecting...';
        setTimeout(connectWS, 1500);
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'state') render(msg.state);
        else refreshState();
      };
    }

    async function refreshState() {
      const r = await fetch('/api/teleport/' + sid());
      if (r.ok) render(await r.json());
    }

    async function startMission() {
      const goal = document.getElementById('goalInput').value;
      const r = await fetch('/api/teleport/' + sid() + '/start', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ goal }),
      });
      if (r.ok) render(await r.json());
    }

    async function sendPhone(overrideText) {
      const channel = document.getElementById('channelSelect').value;
      const input = document.getElementById('phoneInput');
      const text = overrideText || input.value.trim();
      if (!text) return;
      input.value = '';
      const r = await fetch('/api/teleport/' + sid() + '/inbound/' + channel, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ sender: '+1-phone', text }),
      });
      if (r.ok) render(await r.json());
    }

    connectWS();
    refreshState();
  </script>
</body>
</html>`;

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const segments = url.pathname.split("/").filter(Boolean);

    if (url.pathname === "/" && request.method === "GET") {
      return new Response(DASHBOARD_HTML, {
        headers: { "content-type": "text/html; charset=utf-8" },
      });
    }

    if (url.pathname === "/api/node") {
      return Response.json({
        processId: getProcessId(),
        startedAt: getProcessStartedAt(),
        runtime: "workerd",
        role: env?.NODE_ROLE ?? "cloud",
        cloudTarget: env?.CLOUD_TARGET ?? "self-hosted",
      });
    }

    // /api/teleport/:sessionId[/start|/step|/ws|/inbound/:channel]
    if (segments[0] === "api" && segments[1] === "teleport" && segments[2]) {
      const id = ctx.exports.TeleportAgentDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.TeleportAgentDO.get(id).fetch(forwardWithEntryNode(request, env));
    }

    // /api/counter/:name[/increment]
    if (segments[0] === "api" && segments[1] === "counter" && segments[2]) {
      const id = ctx.exports.CounterDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.CounterDO.get(id).fetch(forwardWithEntryNode(request, env));
    }

    // /api/agent/:sessionId[/message|/checkpoint|/schedule]
    if (segments[0] === "api" && segments[1] === "agent" && segments[2]) {
      const id = ctx.exports.AgentSessionDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.AgentSessionDO.get(id).fetch(forwardWithEntryNode(request, env));
    }

    // /api/lock/:resource[/acquire|/release|/ratelimit]
    if (segments[0] === "api" && segments[1] === "lock" && segments[2]) {
      const id = ctx.exports.LockDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.LockDO.get(id).fetch(forwardWithEntryNode(request, env));
    }

    return Response.json(
      {
        error: "Not Found",
        routes: [
          "GET  /",
          "GET  /api/node",
          "GET  /api/teleport/:sessionId",
          "WS   /api/teleport/:sessionId/ws",
          "POST /api/teleport/:sessionId/start",
          "POST /api/teleport/:sessionId/step",
          "POST /api/teleport/:sessionId/inbound/:channel  (sms | email | chat)",
          "GET  /api/counter/:name",
          "POST /api/counter/:name/increment",
          "GET  /api/agent/:sessionId",
          "POST /api/agent/:sessionId/message",
          "POST /api/agent/:sessionId/checkpoint",
          "POST /api/agent/:sessionId/schedule",
          "GET  /api/lock/:resource",
          "POST /api/lock/:resource/acquire",
          "POST /api/lock/:resource/release",
          "POST /api/lock/:resource/ratelimit",
        ],
      },
      { status: 404 },
    );
  },
};

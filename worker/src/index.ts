// Cloud-agnostic Durable Objects Worker for workerd clusters & Cloudflare Workers.
// Runs identically on local Docker, Kubernetes (EKS/GKE/k3s), AWS, Fly, Hetzner, or Cloudflare.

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
  };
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
// Router & Interactive Dashboard
// ---------------------------------------------------------------------------
function forwardWithEntryNode(request: Request): Request {
  const headers = new Headers(request.headers);
  headers.set("x-entry-node", getProcessId());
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
  <title>Duragob — Cloud-Agnostic Durable Objects</title>
  <style>
    :root { color-scheme: dark; --bg:#0d1117; --card:#161b22; --border:#30363d; --fg:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --green:#3fb950; }
    * { box-sizing: border-box; }
    body { margin:0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background:var(--bg); color:var(--fg); padding:24px; max-width:920px; margin-inline:auto; }
    h1 { margin:0 0 6px; font-size:1.6rem; }
    p.sub { margin:0 0 20px; color:var(--muted); }
    .badge { display:inline-block; font-family:ui-monospace,monospace; font-size:12px; padding:3px 8px; border-radius:999px; background:#1f2937; border:1px solid var(--border); color:var(--accent); }
    .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(260px,1fr)); gap:16px; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:16px; }
    .card h2 { margin:0 0 8px; font-size:1.05rem; }
    .row { display:flex; gap:8px; margin-bottom:10px; flex-wrap:wrap; }
    input { background:var(--bg); border:1px solid var(--border); color:var(--fg); border-radius:6px; padding:6px 10px; flex:1; min-width:110px; }
    button { background:var(--accent); color:#0b0f17; border:none; border-radius:6px; padding:6px 12px; font-weight:600; cursor:pointer; }
    button.sec { background:#21262d; color:var(--fg); border:1px solid var(--border); }
    pre { background:var(--bg); border:1px solid var(--border); border-radius:6px; padding:10px; font-size:12px; overflow:auto; max-height:220px; margin:8px 0 0; }
  </style>
</head>
<body>
  <h1>Duragob — Durable Agnostic Object</h1>
  <p class="sub">Self-hosted distributed Durable Objects on <code>workerd</code> + <code>alchemy.run</code>.
    <span class="badge" id="nodeBadge">loading node...</span>
  </p>

  <div class="grid">
    <div class="card">
      <h2>1. Distributed Counter</h2>
      <div class="row">
        <input id="counterName" value="global-counter" />
        <button onclick="incCounter()">+1</button>
        <button class="sec" onclick="readCounter()">Read</button>
      </div>
      <pre id="counterOut">Click +1 to hit this node and route to the DO leader.</pre>
    </div>

    <div class="card">
      <h2>2. AI Agent Session</h2>
      <div class="row">
        <input id="agentId" value="agent-01" />
        <input id="agentMsg" value="Summarize Q4 metrics" />
      </div>
      <div class="row">
        <button onclick="sendMsg()">Append</button>
        <button class="sec" onclick="scheduleAlarm()">Alarm (2s)</button>
        <button class="sec" onclick="readAgent()">Read</button>
      </div>
      <pre id="agentOut">SQLite-backed agent memory + durable alarms.</pre>
    </div>

    <div class="card">
      <h2>3. Mutex &amp; Rate Limiter</h2>
      <div class="row">
        <input id="lockKey" value="deploy-prod" />
        <input id="lockHolder" value="worker-a" />
      </div>
      <div class="row">
        <button onclick="acquireLock()">Acquire</button>
        <button class="sec" onclick="releaseLock()">Release</button>
        <button class="sec" onclick="hitRateLimit()">Rate Limit</button>
      </div>
      <pre id="lockOut">Single-writer fencing tokens &amp; token bucket.</pre>
    </div>
  </div>

  <script>
    fetch('/api/node').then(r=>r.json()).then(d=>{
      document.getElementById('nodeBadge').textContent = 'entry process: ' + d.processId;
    });
    const show = (id, data) => document.getElementById(id).textContent = JSON.stringify(data, null, 2);
    async function incCounter() {
      const name = encodeURIComponent(document.getElementById('counterName').value);
      const r = await fetch('/api/counter/' + name + '/increment', { method:'POST', body: JSON.stringify({ delta: 1 }) });
      show('counterOut', await r.json());
    }
    async function readCounter() {
      const name = encodeURIComponent(document.getElementById('counterName').value);
      show('counterOut', await (await fetch('/api/counter/' + name)).json());
    }
    async function sendMsg() {
      const id = encodeURIComponent(document.getElementById('agentId').value);
      const content = document.getElementById('agentMsg').value;
      await fetch('/api/agent/' + id + '/message', { method:'POST', body: JSON.stringify({ role:'user', content }) });
      readAgent();
    }
    async function scheduleAlarm() {
      const id = encodeURIComponent(document.getElementById('agentId').value);
      show('agentOut', await (await fetch('/api/agent/' + id + '/schedule', { method:'POST', body: JSON.stringify({ delayMs: 2000 }) })).json());
    }
    async function readAgent() {
      const id = encodeURIComponent(document.getElementById('agentId').value);
      show('agentOut', await (await fetch('/api/agent/' + id)).json());
    }
    async function acquireLock() {
      const k = encodeURIComponent(document.getElementById('lockKey').value);
      const holder = document.getElementById('lockHolder').value;
      const r = await fetch('/api/lock/' + k + '/acquire', { method:'POST', body: JSON.stringify({ holder, ttlMs: 15000 }) });
      show('lockOut', { status: r.status, ...(await r.json()) });
    }
    async function releaseLock() {
      const k = encodeURIComponent(document.getElementById('lockKey').value);
      const holder = document.getElementById('lockHolder').value;
      const r = await fetch('/api/lock/' + k + '/release', { method:'POST', body: JSON.stringify({ holder }) });
      show('lockOut', { status: r.status, ...(await r.json()) });
    }
    async function hitRateLimit() {
      const k = encodeURIComponent(document.getElementById('lockKey').value);
      const r = await fetch('/api/lock/' + k + '/ratelimit', { method:'POST', body: JSON.stringify({ capacity: 3, refillPerSec: 0.5 }) });
      show('lockOut', { status: r.status, ...(await r.json()) });
    }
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
        cloudTarget: env?.CLOUD_TARGET ?? "self-hosted",
      });
    }

    // /api/counter/:name[/increment]
    if (segments[0] === "api" && segments[1] === "counter" && segments[2]) {
      const id = ctx.exports.CounterDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.CounterDO.get(id).fetch(forwardWithEntryNode(request));
    }

    // /api/agent/:sessionId[/message|/checkpoint|/schedule]
    if (segments[0] === "api" && segments[1] === "agent" && segments[2]) {
      const id = ctx.exports.AgentSessionDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.AgentSessionDO.get(id).fetch(forwardWithEntryNode(request));
    }

    // /api/lock/:resource[/acquire|/release|/ratelimit]
    if (segments[0] === "api" && segments[1] === "lock" && segments[2]) {
      const id = ctx.exports.LockDO.idFromName(decodeURIComponent(segments[2]));
      return ctx.exports.LockDO.get(id).fetch(forwardWithEntryNode(request));
    }

    return Response.json(
      {
        error: "Not Found",
        routes: [
          "GET  /",
          "GET  /api/node",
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

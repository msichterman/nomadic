// Nomadic Example App: Real-Time Collaborative Todo Board
// Runs locally on workerd (SQLite + Hibernatable WebSockets) and deploys to any
// cloud via Alchemy + workerd clusters with zero code changes.

let _nodeId: string | null = null;
function nodeId(): string {
  if (!_nodeId) _nodeId = crypto.randomUUID().slice(0, 8);
  return _nodeId;
}

interface SqlStorage {
  exec(query: string, ...bindings: unknown[]): {
    toArray(): Record<string, unknown>[];
    one(): Record<string, unknown>;
  };
}

interface DurableObjectState {
  storage: { sql: SqlStorage };
  acceptWebSocket(ws: WebSocket): void;
  getWebSockets(): WebSocket[];
}

interface DurableObjectNamespace {
  idFromName(name: string): unknown;
  get(id: unknown): { fetch(input: Request | string | URL, init?: RequestInit): Promise<Response> };
}

interface ExecutionContext {
  exports: { TodoBoardDO: DurableObjectNamespace };
}

declare class WebSocketPair {
  0: WebSocket;
  1: WebSocket;
}

interface TodoItem {
  id: number;
  title: string;
  done: boolean;
  createdAt: string;
}

export class TodoBoardDO {
  private state: DurableObjectState;
  private initialized = false;

  constructor(state: DurableObjectState) {
    this.state = state;
  }

  private ensureSchema() {
    if (this.initialized) return;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS todos (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        title TEXT NOT NULL,
        done INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL
      );
    `);
    this.initialized = true;
  }

  private listTodos(): TodoItem[] {
    return this.state.storage.sql
      .exec(`SELECT id, title, done, created_at FROM todos ORDER BY id DESC`)
      .toArray()
      .map((r) => ({
        id: Number(r.id),
        title: String(r.title),
        done: Boolean(r.done),
        createdAt: String(r.created_at),
      }));
  }

  private broadcastState() {
    const payload = JSON.stringify({
      type: "sync",
      leaderNode: nodeId(),
      clients: this.state.getWebSockets().length,
      todos: this.listTodos(),
    });
    for (const ws of this.state.getWebSockets()) {
      try {
        ws.send(payload);
      } catch {}
    }
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer) {
    if (message === "ping") {
      ws.send(JSON.stringify({ type: "pong", leaderNode: nodeId() }));
    }
  }

  async webSocketClose() {
    this.broadcastState();
  }

  async fetch(request: Request): Promise<Response> {
    this.ensureSchema();
    const url = new URL(request.url);

    if (request.headers.get("Upgrade")?.toLowerCase() === "websocket") {
      const pair = new WebSocketPair();
      this.state.acceptWebSocket(pair[1]);
      this.broadcastState();
      return new Response(null, { status: 101, webSocket: pair[0] } as ResponseInit);
    }

    if (request.method === "POST" && url.pathname.endsWith("/todos")) {
      const body = (await request.json().catch(() => ({}))) as { title?: string };
      const title = (body.title ?? "").trim();
      if (!title) return Response.json({ error: "title is required" }, { status: 400 });
      this.state.storage.sql.exec(
        `INSERT INTO todos (title, done, created_at) VALUES (?, 0, ?)`,
        title,
        new Date().toISOString(),
      );
      this.broadcastState();
      return Response.json({ ok: true, leaderNode: nodeId(), todos: this.listTodos() }, { status: 201 });
    }

    if (request.method === "PATCH" && url.pathname.includes("/todos/")) {
      const id = Number(url.pathname.split("/todos/")[1]);
      this.state.storage.sql.exec(`UPDATE todos SET done = CASE WHEN done = 1 THEN 0 ELSE 1 END WHERE id = ?`, id);
      this.broadcastState();
      return Response.json({ ok: true, leaderNode: nodeId(), todos: this.listTodos() });
    }

    if (request.method === "DELETE" && url.pathname.includes("/todos/")) {
      const id = Number(url.pathname.split("/todos/")[1]);
      this.state.storage.sql.exec(`DELETE FROM todos WHERE id = ?`, id);
      this.broadcastState();
      return Response.json({ ok: true, leaderNode: nodeId(), todos: this.listTodos() });
    }

    return Response.json({
      leaderNode: nodeId(),
      clients: this.state.getWebSockets().length,
      todos: this.listTodos(),
    });
  }
}

const APP_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Nomadic Live Todo Board</title>
  <style>
    :root { color-scheme: dark; --bg:#0b1120; --card:#111827; --border:#1f2937; --fg:#f1f5f9; --muted:#94a3b8; --accent:#38bdf8; --green:#34d399; }
    * { box-sizing:border-box; }
    body { margin:0; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--fg); padding:32px 16px; max-width:620px; margin-inline:auto; }
    h1 { margin:0 0 6px; font-size:1.5rem; }
    .meta { color:var(--muted); font-size:13px; margin:0 0 20px; display:flex; gap:10px; flex-wrap:wrap; align-items:center; }
    .pill { font-family:ui-monospace,monospace; font-size:11px; padding:3px 9px; border-radius:999px; border:1px solid var(--border); background:#0f172a; color:var(--accent); }
    .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:18px; }
    form { display:flex; gap:8px; margin-bottom:16px; }
    input[type=text] { flex:1; background:var(--bg); border:1px solid var(--border); color:var(--fg); border-radius:8px; padding:10px 12px; font-size:14px; }
    button { background:var(--accent); color:#082f49; border:none; border-radius:8px; padding:10px 16px; font-weight:600; cursor:pointer; }
    ul { list-style:none; margin:0; padding:0; display:flex; flex-direction:column; gap:8px; }
    li { display:flex; align-items:center; gap:10px; padding:10px 12px; background:var(--bg); border:1px solid var(--border); border-radius:8px; }
    li.done span { text-decoration:line-through; color:var(--muted); }
    li span { flex:1; font-size:14px; cursor:pointer; }
    li button.del { background:transparent; color:var(--muted); padding:4px 8px; font-size:12px; }
    li button.del:hover { color:#f87171; }
    .empty { color:var(--muted); text-align:center; padding:24px 0; font-size:14px; }
  </style>
</head>
<body>
  <h1>Nomadic Live Todo Board</h1>
  <div class="meta">
    <span>Open two tabs to watch instant SQLite + WebSocket sync.</span>
    <span class="pill" id="nodePill">connecting...</span>
  </div>
  <div class="card">
    <form id="addForm">
      <input id="todoInput" type="text" placeholder="Add a durable todo..." autocomplete="off" />
      <button type="submit">Add</button>
    </form>
    <ul id="list"><li class="empty">Loading...</li></ul>
  </div>
  <script>
    const board = new URLSearchParams(location.search).get('board') || 'default';
    const apiBase = '/api/boards/' + encodeURIComponent(board);
    const listEl = document.getElementById('list');
    const pillEl = document.getElementById('nodePill');

    function render(data) {
      pillEl.textContent = 'node ' + data.leaderNode + ' | ' + data.clients + ' live';
      if (!data.todos.length) {
        listEl.innerHTML = '<li class="empty">No todos yet. Add one above.</li>';
        return;
      }
      listEl.innerHTML = data.todos.map(t =>
        '<li class="' + (t.done ? 'done' : '') + '">' +
        '<input type="checkbox" ' + (t.done ? 'checked' : '') + ' onchange="toggleTodo(' + t.id + ')" />' +
        '<span onclick="toggleTodo(' + t.id + ')">' + t.title.replace(/</g, '&lt;') + '</span>' +
        '<button class="del" onclick="deleteTodo(' + t.id + ')">Delete</button>' +
        '</li>'
      ).join('');
    }

    async function load() {
      const r = await fetch(apiBase + '/todos');
      if (r.ok) render(await r.json());
    }
    window.toggleTodo = async (id) => {
      await fetch(apiBase + '/todos/' + id, { method: 'PATCH' });
    };
    window.deleteTodo = async (id) => {
      await fetch(apiBase + '/todos/' + id, { method: 'DELETE' });
    };
    document.getElementById('addForm').onsubmit = async (e) => {
      e.preventDefault();
      const input = document.getElementById('todoInput');
      const title = input.value.trim();
      if (!title) return;
      input.value = '';
      await fetch(apiBase + '/todos', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ title }),
      });
    };

    function connect() {
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      const ws = new WebSocket(proto + '//' + location.host + apiBase + '/ws');
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'sync') render(msg);
      };
      ws.onclose = () => setTimeout(connect, 1500);
    }
    connect();
    load();
  </script>
</body>
</html>`;

export default {
  async fetch(request: Request, _env: unknown, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const parts = url.pathname.split("/").filter(Boolean);

    if (url.pathname === "/" && request.method === "GET") {
      return new Response(APP_HTML, { headers: { "content-type": "text/html; charset=utf-8" } });
    }

    // /api/boards/:board/todos[/:id] or /api/boards/:board/ws
    if (parts[0] === "api" && parts[1] === "boards" && parts[2]) {
      const board = decodeURIComponent(parts[2]);
      const id = ctx.exports.TodoBoardDO.idFromName(board);
      return ctx.exports.TodoBoardDO.get(id).fetch(request);
    }

    return Response.json({ error: "Not Found" }, { status: 404 });
  },
};

// Nomadic Example App: Always-On Collaborative Notes
// Each notebook (?space=personal) maps 1:1 to a SQLite Durable Object with
// Hibernatable WebSockets, live cross-tab sync, and revision snapshots.
// Runs locally on workerd and fails over across any cloud via Alchemy + workerd clusters.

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
  exports: { NotesSpaceDO: DurableObjectNamespace };
}

declare class WebSocketPair {
  0: WebSocket;
  1: WebSocket;
}

interface NoteRecord {
  id: string;
  title: string;
  body: string;
  version: number;
  updatedAt: string;
}

interface RevisionRecord {
  id: number;
  noteId: string;
  title: string;
  body: string;
  version: number;
  savedAt: string;
}

export class NotesSpaceDO {
  private state: DurableObjectState;
  private initialized = false;

  constructor(state: DurableObjectState) {
    this.state = state;
  }

  private ensureSchema() {
    if (this.initialized) return;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS notes (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        body TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 1,
        updated_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS note_revisions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        note_id TEXT NOT NULL,
        title TEXT NOT NULL,
        body TEXT NOT NULL,
        version INTEGER NOT NULL,
        saved_at TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_revisions_note ON note_revisions(note_id, id DESC);
    `);

    const countRow = this.state.storage.sql.exec(`SELECT COUNT(*) AS count FROM notes`).one();
    if (Number(countRow.count ?? 0) === 0) {
      const now = new Date().toISOString();
      this.state.storage.sql.exec(
        `INSERT INTO notes (id, title, body, version, updated_at) VALUES (?, ?, ?, 1, ?)`,
        "welcome",
        "Welcome to Always-On Notes",
        [
          "# Always-On Notes",
          "",
          "Everything you type here is stored in a SQLite Durable Object and synced in real time over WebSockets.",
          "",
          "Try this:",
          "- Open this URL in a second browser tab and edit side-by-side.",
          "- Restart the server: your notes and revision snapshots survive intact.",
          "- Switch spaces with ?space=work or ?space=scratchpad in the URL.",
        ].join("\n"),
        now,
      );
    }
    this.initialized = true;
  }

  private listNotes(): NoteRecord[] {
    return this.state.storage.sql
      .exec(`SELECT id, title, body, version, updated_at FROM notes ORDER BY updated_at DESC`)
      .toArray()
      .map((r) => ({
        id: String(r.id),
        title: String(r.title),
        body: String(r.body),
        version: Number(r.version),
        updatedAt: String(r.updated_at),
      }));
  }

  private getNote(id: string): NoteRecord | null {
    const rows = this.state.storage.sql
      .exec(`SELECT id, title, body, version, updated_at FROM notes WHERE id = ?`, id)
      .toArray();
    if (rows.length === 0) return null;
    const r = rows[0]!;
    return {
      id: String(r.id),
      title: String(r.title),
      body: String(r.body),
      version: Number(r.version),
      updatedAt: String(r.updated_at),
    };
  }

  private listRevisions(noteId: string): RevisionRecord[] {
    return this.state.storage.sql
      .exec(
        `SELECT id, note_id, title, body, version, saved_at FROM note_revisions WHERE note_id = ? ORDER BY id DESC LIMIT 25`,
        noteId,
      )
      .toArray()
      .map((r) => ({
        id: Number(r.id),
        noteId: String(r.note_id),
        title: String(r.title),
        body: String(r.body),
        version: Number(r.version),
        savedAt: String(r.saved_at),
      }));
  }

  private broadcastState(updatedNoteId?: string) {
    const payload = JSON.stringify({
      type: "sync",
      leaderNode: nodeId(),
      clients: this.state.getWebSockets().length,
      updatedNoteId: updatedNoteId ?? null,
      notes: this.listNotes(),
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
    const parts = url.pathname.split("/").filter(Boolean);
    // Expected paths:
    // /api/spaces/:space/ws
    // /api/spaces/:space/notes
    // /api/spaces/:space/notes/:id
    // /api/spaces/:space/notes/:id/revisions

    if (request.headers.get("Upgrade")?.toLowerCase() === "websocket") {
      const pair = new WebSocketPair();
      this.state.acceptWebSocket(pair[1]);
      this.broadcastState();
      return new Response(null, { status: 101, webSocket: pair[0] } as ResponseInit);
    }

    const noteId = parts[4] ? decodeURIComponent(parts[4]) : null;
    const subAction = parts[5] ?? null;

    if (request.method === "GET" && parts[3] === "notes" && !noteId) {
      return Response.json({
        leaderNode: nodeId(),
        clients: this.state.getWebSockets().length,
        notes: this.listNotes(),
      });
    }

    if (request.method === "POST" && parts[3] === "notes" && !noteId) {
      const body = (await request.json().catch(() => ({}))) as {
        id?: string;
        title?: string;
        body?: string;
      };
      const id = (body.id ?? "").trim() || crypto.randomUUID().slice(0, 8);
      const title = (body.title ?? "Untitled Note").trim() || "Untitled Note";
      const content = body.body ?? "";
      const now = new Date().toISOString();
      this.state.storage.sql.exec(
        `INSERT INTO notes (id, title, body, version, updated_at) VALUES (?, ?, ?, 1, ?)`,
        id,
        title,
        content,
        now,
      );
      const note = this.getNote(id);
      this.broadcastState(id);
      return Response.json({ ok: true, leaderNode: nodeId(), note, notes: this.listNotes() }, { status: 201 });
    }

    if (request.method === "PUT" && parts[3] === "notes" && noteId && !subAction) {
      const existing = this.getNote(noteId);
      if (!existing) return Response.json({ error: "Note not found" }, { status: 404 });

      const body = (await request.json().catch(() => ({}))) as {
        title?: string;
        body?: string;
        snapshot?: boolean;
      };
      const nextTitle = body.title !== undefined ? body.title : existing.title;
      const nextBody = body.body !== undefined ? body.body : existing.body;
      const nextVersion = existing.version + 1;
      const now = new Date().toISOString();

      if (body.snapshot) {
        this.state.storage.sql.exec(
          `INSERT INTO note_revisions (note_id, title, body, version, saved_at) VALUES (?, ?, ?, ?, ?)`,
          existing.id,
          existing.title,
          existing.body,
          existing.version,
          now,
        );
      }

      this.state.storage.sql.exec(
        `UPDATE notes SET title = ?, body = ?, version = ?, updated_at = ? WHERE id = ?`,
        nextTitle,
        nextBody,
        nextVersion,
        now,
        noteId,
      );

      const note = this.getNote(noteId);
      this.broadcastState(noteId);
      return Response.json({ ok: true, leaderNode: nodeId(), note, notes: this.listNotes() });
    }

    if (request.method === "DELETE" && parts[3] === "notes" && noteId && !subAction) {
      this.state.storage.sql.exec(`DELETE FROM notes WHERE id = ?`, noteId);
      this.state.storage.sql.exec(`DELETE FROM note_revisions WHERE note_id = ?`, noteId);
      this.broadcastState(noteId);
      return Response.json({ ok: true, leaderNode: nodeId(), notes: this.listNotes() });
    }

    if (request.method === "GET" && parts[3] === "notes" && noteId && subAction === "revisions") {
      return Response.json({
        leaderNode: nodeId(),
        noteId,
        revisions: this.listRevisions(noteId),
      });
    }

    if (request.method === "POST" && parts[3] === "notes" && noteId && subAction === "revisions") {
      const existing = this.getNote(noteId);
      if (!existing) return Response.json({ error: "Note not found" }, { status: 404 });
      const now = new Date().toISOString();
      this.state.storage.sql.exec(
        `INSERT INTO note_revisions (note_id, title, body, version, saved_at) VALUES (?, ?, ?, ?, ?)`,
        existing.id,
        existing.title,
        existing.body,
        existing.version,
        now,
      );
      return Response.json(
        { ok: true, leaderNode: nodeId(), revisions: this.listRevisions(noteId) },
        { status: 201 },
      );
    }

    return Response.json({ error: "Not Found" }, { status: 404 });
  }
}

const APP_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Nomadic Always-On Notes</title>
  <style>
    :root { color-scheme: dark; --bg:#0b1120; --panel:#111827; --border:#1f2937; --fg:#f1f5f9; --muted:#94a3b8; --accent:#38bdf8; --green:#34d399; }
    * { box-sizing:border-box; }
    body { margin:0; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--fg); height:100vh; display:flex; flex-direction:column; }
    header { display:flex; align-items:center; justify-content:space-between; gap:12px; padding:12px 18px; border-bottom:1px solid var(--border); background:var(--panel); }
    header h1 { margin:0; font-size:15px; font-weight:600; display:flex; align-items:center; gap:8px; }
    .pills { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
    .pill { font-family:ui-monospace,monospace; font-size:11px; padding:3px 9px; border-radius:999px; border:1px solid var(--border); background:#0f172a; color:var(--accent); }
    .pill.saved { color:var(--green); }
    .layout { flex:1; display:grid; grid-template-columns:250px 1fr; min-height:0; }
    aside { border-right:1px solid var(--border); background:var(--panel); display:flex; flex-direction:column; min-height:0; }
    .side-top { padding:12px; border-bottom:1px solid var(--border); display:flex; gap:8px; }
    .side-top input { flex:1; min-width:0; background:var(--bg); border:1px solid var(--border); color:var(--fg); border-radius:7px; padding:7px 9px; font-size:13px; }
    button { background:var(--accent); color:#082f49; border:none; border-radius:7px; padding:7px 11px; font-size:12px; font-weight:600; cursor:pointer; }
    button.ghost { background:transparent; color:var(--muted); border:1px solid var(--border); }
    button.ghost:hover { color:var(--fg); border-color:#334155; }
    button.danger:hover { color:#f87171; border-color:#7f1d1d; }
    .note-list { flex:1; overflow:auto; padding:8px; display:flex; flex-direction:column; gap:6px; }
    .note-item { padding:10px; border-radius:8px; border:1px solid transparent; cursor:pointer; background:transparent; text-align:left; color:var(--fg); }
    .note-item:hover { background:#0f172a; }
    .note-item.active { background:#0f172a; border-color:var(--accent); }
    .note-item .t { font-size:13px; font-weight:600; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
    .note-item .m { font-size:11px; color:var(--muted); margin-top:3px; font-family:ui-monospace,monospace; }
    main { display:flex; flex-direction:column; min-height:0; padding:18px 22px; gap:12px; }
    .editor-bar { display:flex; gap:10px; align-items:center; }
    .title-input { flex:1; background:transparent; border:none; border-bottom:1px solid var(--border); color:var(--fg); font-size:20px; font-weight:600; padding:6px 0; outline:none; }
    .title-input:focus { border-bottom-color:var(--accent); }
    textarea { flex:1; width:100%; resize:none; background:var(--panel); border:1px solid var(--border); border-radius:10px; color:var(--fg); padding:16px; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:13.5px; line-height:1.6; outline:none; }
    textarea:focus { border-color:var(--accent); }
    .revisions { display:flex; gap:8px; align-items:center; flex-wrap:wrap; font-size:12px; color:var(--muted); }
    .rev-btn { font-family:ui-monospace,monospace; font-size:11px; padding:3px 8px; }
    @media (max-width: 720px) { .layout { grid-template-columns:1fr; } aside { max-height:190px; border-right:none; border-bottom:1px solid var(--border); } }
  </style>
</head>
<body>
  <header>
    <h1>Nomadic Always-On Notes <span class="pill" id="spacePill"></span></h1>
    <div class="pills">
      <span class="pill saved" id="savePill">synced</span>
      <span class="pill" id="nodePill">connecting...</span>
    </div>
  </header>
  <div class="layout">
    <aside>
      <div class="side-top">
        <input id="filterInput" type="text" placeholder="Filter notes..." />
        <button id="newBtn" type="button">+ New</button>
      </div>
      <div class="note-list" id="noteList"></div>
    </aside>
    <main>
      <div class="editor-bar">
        <input id="titleInput" class="title-input" type="text" placeholder="Note title..." />
        <button id="snapBtn" class="ghost" type="button">Save Snapshot</button>
        <button id="delBtn" class="ghost danger" type="button">Delete</button>
      </div>
      <textarea id="bodyInput" placeholder="Start typing... autosaves to SQLite and syncs to every open tab."></textarea>
      <div class="revisions" id="revBar">Snapshots: none yet</div>
    </main>
  </div>
  <script>
    const space = new URLSearchParams(location.search).get('space') || 'personal';
    const apiBase = '/api/spaces/' + encodeURIComponent(space);
    document.getElementById('spacePill').textContent = 'space:' + space;

    let notes = [];
    let activeId = null;
    let saveTimer = null;
    let dirty = false;

    const noteListEl = document.getElementById('noteList');
    const titleEl = document.getElementById('titleInput');
    const bodyEl = document.getElementById('bodyInput');
    const filterEl = document.getElementById('filterInput');
    const nodePill = document.getElementById('nodePill');
    const savePill = document.getElementById('savePill');
    const revBar = document.getElementById('revBar');

    function renderSidebar() {
      const q = filterEl.value.trim().toLowerCase();
      const visible = notes.filter(n => !q || n.title.toLowerCase().includes(q) || n.body.toLowerCase().includes(q));
      noteListEl.innerHTML = visible.map(n =>
        '<button type="button" class="note-item ' + (n.id === activeId ? 'active' : '') + '" onclick="selectNote(' + JSON.stringify(n.id) + ')">' +
          '<div class="t">' + n.title.replace(/</g, '&lt;') + '</div>' +
          '<div class="m">v' + n.version + ' | ' + new Date(n.updatedAt).toLocaleTimeString() + '</div>' +
        '</button>'
      ).join('');
    }

    function loadIntoEditor(note) {
      if (!note) {
        titleEl.value = '';
        bodyEl.value = '';
        revBar.textContent = 'Snapshots: select or create a note';
        return;
      }
      titleEl.value = note.title;
      bodyEl.value = note.body;
      loadRevisions(note.id);
    }

    async function loadRevisions(id) {
      const r = await fetch(apiBase + '/notes/' + encodeURIComponent(id) + '/revisions');
      if (!r.ok) return;
      const data = await r.json();
      if (!data.revisions.length) {
        revBar.textContent = 'Snapshots: none yet (click Save Snapshot to bookmark a version)';
        return;
      }
      revBar.innerHTML = '<span>Snapshots (click to restore):</span>' + data.revisions.slice(0, 6).map(rev =>
        '<button type="button" class="ghost rev-btn" onclick="restoreRev(' + rev.id + ')">v' + rev.version + ' (' + new Date(rev.savedAt).toLocaleTimeString() + ')</button>'
      ).join('');
      window._revs = data.revisions;
    }

    window.restoreRev = async (revId) => {
      const rev = (window._revs || []).find(r => r.id === revId);
      if (!rev || !activeId) return;
      titleEl.value = rev.title;
      bodyEl.value = rev.body;
      await persistActive(false);
    };

    window.selectNote = (id) => {
      activeId = id;
      dirty = false;
      renderSidebar();
      loadIntoEditor(notes.find(n => n.id === id) || null);
    };

    function applySync(data) {
      nodePill.textContent = 'node ' + data.leaderNode + ' | ' + data.clients + ' live';
      notes = data.notes || [];
      if (!activeId && notes.length) activeId = notes[0].id;
      if (activeId && !notes.some(n => n.id === activeId)) activeId = notes[0] ? notes[0].id : null;
      renderSidebar();
      const current = notes.find(n => n.id === activeId) || null;
      if (!dirty && current) {
        if (titleEl.value !== current.title) titleEl.value = current.title;
        if (bodyEl.value !== current.body) bodyEl.value = current.body;
      }
    }

    async function persistActive(snapshot) {
      if (!activeId) return;
      savePill.textContent = 'saving...';
      const r = await fetch(apiBase + '/notes/' + encodeURIComponent(activeId), {
        method: 'PUT',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ title: titleEl.value, body: bodyEl.value, snapshot }),
      });
      if (r.ok) {
        dirty = false;
        savePill.textContent = 'synced';
        if (snapshot) loadRevisions(activeId);
      }
    }

    function scheduleSave() {
      dirty = true;
      savePill.textContent = 'typing...';
      clearTimeout(saveTimer);
      saveTimer = setTimeout(() => persistActive(false), 300);
    }

    titleEl.addEventListener('input', scheduleSave);
    bodyEl.addEventListener('input', scheduleSave);
    filterEl.addEventListener('input', renderSidebar);

    document.getElementById('newBtn').onclick = async () => {
      const r = await fetch(apiBase + '/notes', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ title: 'Untitled Note', body: '' }),
      });
      if (r.ok) {
        const data = await r.json();
        notes = data.notes;
        selectNote(data.note.id);
        titleEl.focus();
        titleEl.select();
      }
    };

    document.getElementById('snapBtn').onclick = async () => {
      if (!activeId) return;
      await fetch(apiBase + '/notes/' + encodeURIComponent(activeId) + '/revisions', { method: 'POST' });
      loadRevisions(activeId);
    };

    document.getElementById('delBtn').onclick = async () => {
      if (!activeId) return;
      await fetch(apiBase + '/notes/' + encodeURIComponent(activeId), { method: 'DELETE' });
      activeId = null;
      dirty = false;
    };

    async function init() {
      const r = await fetch(apiBase + '/notes');
      if (r.ok) {
        const data = await r.json();
        applySync(data);
        if (activeId) loadRevisions(activeId);
      }
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      function connect() {
        const ws = new WebSocket(proto + '//' + location.host + apiBase + '/ws');
        ws.onmessage = (ev) => {
          const msg = JSON.parse(ev.data);
          if (msg.type === 'sync') applySync(msg);
        };
        ws.onclose = () => setTimeout(connect, 1500);
      }
      connect();
    }
    init();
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

    // /api/spaces/:space/notes[/:id[/revisions]] or /api/spaces/:space/ws
    if (parts[0] === "api" && parts[1] === "spaces" && parts[2]) {
      const space = decodeURIComponent(parts[2]);
      const id = ctx.exports.NotesSpaceDO.idFromName(space);
      return ctx.exports.NotesSpaceDO.get(id).fetch(request);
    }

    return Response.json({ error: "Not Found" }, { status: 404 });
  },
};

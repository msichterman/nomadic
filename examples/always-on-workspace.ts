/**
 * Nomadic Always-On Workspace Demo (`bun run demo`)
 *
 * Runs the real Nomadic stack locally with zero Docker required:
 *   1. Bundles `worker/src/index.ts` with `bun build`
 *   2. Launches the real `workerd` runtime (`TeleportAgentDO` + `MachineRegistryDO` + `files-sdk`)
 *   3. Launches `relay/connect-relay.ts` on :8787 (laptop :8788 -> cloud :8789 failover)
 *   4. Connects `scripts/nomadic-join.ts` (@macbook --allow-exec) so `/run` executes real commands
 *   5. Serves an interactive Always-On Notes + Immortal Agent + Failover Control UI on :8790
 *
 * Click "Put Laptop to Sleep" in the browser to kill the real laptop workerd process and
 * watch connect-relay automatically fail over to the cloud standby node while your notes,
 * chat history, and OTel telemetry stay intact.
 */

import { spawn, type Subprocess } from "bun";
import { randomBytes } from "node:crypto";
import os from "node:os";
import { resolve } from "node:path";
import QRCode from "qrcode";
import { timingSafeEqual } from "../worker/src/services/Auth";

function detectPhoneUrl(port: number): { url: string; kind: "custom" | "tailscale" | "lan" | "local" } {
  if (process.env.DEMO_PUBLIC_URL) {
    return { url: process.env.DEMO_PUBLIC_URL, kind: "custom" };
  }
  const ifaces = os.networkInterfaces();
  let tailscaleIp: string | null = null;
  let preferredLanIp: string | null = null;
  let fallbackIp: string | null = null;

  for (const [name, list] of Object.entries(ifaces)) {
    for (const addr of list ?? []) {
      if (addr.family !== "IPv4" || addr.internal) continue;
      const parts = addr.address.split(".").map(Number);
      if (parts[0] === 100 && parts[1]! >= 64 && parts[1]! <= 127) {
        tailscaleIp = addr.address;
      } else if (/^(en|eth|wlan|wl)/i.test(name) && !preferredLanIp) {
        preferredLanIp = addr.address;
      } else if (!/^(bridge|docker|veth|utun|lo)/i.test(name) && !fallbackIp) {
        fallbackIp = addr.address;
      }
    }
  }

  if (tailscaleIp) return { url: `http://${tailscaleIp}:${port}`, kind: "tailscale" };
  if (preferredLanIp) return { url: `http://${preferredLanIp}:${port}`, kind: "lan" };
  if (fallbackIp) return { url: `http://${fallbackIp}:${port}`, kind: "lan" };
  return { url: `http://localhost:${port}`, kind: "local" };
}

const ROOT = resolve(import.meta.dir, "..");
const RELAY_PORT = Number(process.env.DEMO_RELAY_PORT ?? "8787");
const LAPTOP_PORT = Number(process.env.DEMO_LAPTOP_PORT ?? "8788");
const CLOUD_PORT = Number(process.env.DEMO_CLOUD_PORT ?? "8789");
const UI_PORT = Number(process.env.DEMO_UI_PORT ?? "8790");
const NO_TUNNEL = process.argv.includes("--no-tunnel") || process.env.DEMO_NO_TUNNEL === "1";
const USE_TUNNEL = !NO_TUNNEL && Bun.which("cloudflared") !== null;

const RELAY_URL = `http://127.0.0.1:${RELAY_PORT}`;
const WORKERD_BIN = resolve(ROOT, "node_modules/.bin/workerd");
const PAIR_TOKEN = randomBytes(12).toString("base64url");
const SESSION_TOKEN = randomBytes(24).toString("base64url");

/**
 * Render a high-contrast black-on-white terminal QR code with a 2-module white
 * quiet zone so phone cameras lock onto it reliably in dark or light terminals.
 */
function renderTerminalQr(text: string): string {
  const qr = QRCode.create(text, { errorCorrectionLevel: "L" });
  const size = qr.modules.size;
  const data = qr.modules.data;
  const margin = 2;
  const total = size + margin * 2;
  const isDark = (x: number, y: number): boolean => {
    const mx = x - margin;
    const my = y - margin;
    if (mx < 0 || my < 0 || mx >= size || my >= size) return false;
    return Boolean(data[my * size + mx]);
  };

  // Foreground black (30) on bright white background (107)
  const RESET = "\x1b[0m";
  const BW = "\x1b[30;107m";
  const lines: string[] = [];
  for (let y = 0; y < total; y += 2) {
    let line = BW;
    for (let x = 0; x < total; x++) {
      const top = isDark(x, y);
      const bot = y + 1 < total ? isDark(x, y + 1) : false;
      if (top && bot) line += "█";
      else if (top && !bot) line += "▀";
      else if (!top && bot) line += "▄";
      else line += " ";
    }
    lines.push(line + RESET);
  }
  return lines.join("\n");
}

let activeTier: "laptop" | "cloud" = "laptop";
let workerdProc: Subprocess | null = null;
let relayProc: Subprocess | null = null;
let sidecarProc: Subprocess | null = null;
let tunnelProc: Subprocess | null = null;
let switching = false;

async function startCloudflaredTunnel(localPort: number): Promise<string> {
  const proc = spawn(["cloudflared", "tunnel", "--no-autoupdate", "--url", `http://127.0.0.1:${localPort}`], {
    stdout: "ignore",
    stderr: "pipe",
  });
  tunnelProc = proc;
  const reader = proc.stderr.getReader();
  const dec = new TextDecoder();
  let buf = "";
  let tunnelUrl: string | null = null;
  let registered = false;
  const deadline = Date.now() + 25_000;
  while (Date.now() < deadline && !(tunnelUrl && registered)) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += dec.decode(value);
    if (!tunnelUrl) {
      const match = buf.match(/https:\/\/[a-z0-9-]+\.trycloudflare\.com/i);
      if (match) tunnelUrl = match[0];
    }
    if (buf.includes("Registered tunnel connection")) {
      registered = true;
    }
  }
  if (!tunnelUrl) {
    throw new Error("Timed out waiting for cloudflared tunnel URL. Ensure `cloudflared` is installed.");
  }
  // Drain remaining stderr in background so the pipe never blocks
  void (async () => {
    try {
      while (!(await reader.read()).done) {}
    } catch {}
  })();
  return tunnelUrl;
}

async function runAsync(cmd: string[]): Promise<{ exitCode: number; stdout: string }> {
  const proc = spawn(cmd, { stdout: "pipe", stderr: "ignore" });
  const stdout = await new Response(proc.stdout).text();
  const exitCode = await proc.exited;
  return { exitCode, stdout };
}

async function waitForPublicTunnel(tunnelBase: string, timeoutMs = 25_000): Promise<void> {
  const host = new URL(tunnelBase).host;
  const deadline = Date.now() + timeoutMs;

  // 1. Wait for both Cloudflare (1.1.1.1) and Google (8.8.8.8) DNS BEFORE probing HTTPS
  //    so phones on any carrier/Wi-Fi resolve immediately and we never poison macOS NXDOMAIN cache.
  let edgeIp: string | null = null;
  if (Bun.which("dig")) {
    while (Date.now() < deadline) {
      const [cf, gg] = await Promise.all([
        runAsync(["dig", "+short", "@1.1.1.1", "A", host]),
        runAsync(["dig", "+short", "@8.8.8.8", "A", host]),
      ]);
      const cfIp = cf.stdout.trim().split(/\s+/).find((s) => /^\d+\.\d+\.\d+\.\d+$/.test(s));
      const ggIp = gg.stdout.trim().split(/\s+/).find((s) => /^\d+\.\d+\.\d+\.\d+$/.test(s));
      if (cfIp && ggIp) {
        edgeIp = cfIp;
        break;
      }
      await Bun.sleep(500);
    }
  } else {
    await Bun.sleep(3000);
  }

  // 2. Verify real end-to-end TLS + Cloudflare edge -> cloudflared -> local Bun.serve
  //    Must be async (never spawnSync!) so Bun.serve stays responsive to answer /_tunnel_ready.
  if (edgeIp && Bun.which("curl")) {
    while (Date.now() < deadline) {
      const res = await runAsync([
        "curl",
        "-fsS",
        "--max-time",
        "4",
        "--resolve",
        `${host}:443:${edgeIp}`,
        `${tunnelBase}/_tunnel_ready`,
      ]);
      if (res.exitCode === 0 && res.stdout.trim() === "ok") return;
      await Bun.sleep(500);
    }
  } else {
    while (Date.now() < deadline) {
      try {
        const r = await fetch(`${tunnelBase}/_tunnel_ready`);
        if (r.ok) return;
      } catch {}
      await Bun.sleep(500);
    }
  }
  throw new Error(`Tunnel ${tunnelBase} did not become publicly reachable in time.`);
}
function getCookie(request: Request, name: string): string | null {
  const raw = request.headers.get("cookie") ?? "";
  for (const part of raw.split(";")) {
    const [k, ...rest] = part.trim().split("=");
    if (k === name) return rest.join("=");
  }
  return null;
}

function isLocalDirectRequest(request: Request, remoteAddress: string | undefined): boolean {
  if (request.headers.get("cf-connecting-ip") || request.headers.get("x-forwarded-for")) {
    return false;
  }
  return !remoteAddress || remoteAddress === "127.0.0.1" || remoteAddress === "::1" || remoteAddress === "::ffff:127.0.0.1";
}

async function waitForHttp(url: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {}
    await Bun.sleep(120);
  }
  throw new Error(`Timed out waiting for ${url}`);
}

async function stopWorkerd(): Promise<void> {
  if (!workerdProc) return;
  const proc = workerdProc;
  workerdProc = null;
  try {
    proc.kill("SIGTERM");
    await proc.exited;
  } catch {}
}

async function startWorkerd(tier: "laptop" | "cloud"): Promise<void> {
  const port = tier === "laptop" ? LAPTOP_PORT : CLOUD_PORT;
  workerdProc = spawn([WORKERD_BIN, "serve", "--experimental", "./worker", "-s", `http=127.0.0.1:${port}`], {
    cwd: ROOT,
    stdout: "ignore",
    stderr: "pipe",
  });
  await waitForHttp(`http://127.0.0.1:${port}/`);
  activeTier = tier;
}

async function switchTier(target: "laptop" | "cloud"): Promise<{ tier: string; port: number }> {
  if (switching) {
    throw new Error("Failover already in progress");
  }
  switching = true;
  try {
    if (activeTier !== target || !workerdProc) {
      await stopWorkerd();
      await startWorkerd(target);
    }
    return { tier: activeTier, port: activeTier === "laptop" ? LAPTOP_PORT : CLOUD_PORT };
  } finally {
    switching = false;
  }
}

async function proxyRelay(path: string, init?: RequestInit): Promise<{
  status: number;
  route: string;
  data: unknown;
}> {
  const res = await fetch(`${RELAY_URL}${path}`, init);
  const route = res.headers.get("x-compute-tier") ?? activeTier;
  const text = await res.text();
  let data: unknown = text;
  try {
    data = JSON.parse(text);
  } catch {}
  return { status: res.status, route, data };
}

const UI_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Nomadic Always-On Workspace</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #0b1120;
      --panel: #111827;
      --panel2: #0f172a;
      --border: #1f2937;
      --fg: #f1f5f9;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --green: #34d399;
      --amber: #fbbf24;
      --purple: #a78bfa;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: ui-sans-serif, system-ui, -apple-system, sans-serif;
      background: var(--bg);
      color: var(--fg);
      min-height: 100vh;
      display: flex;
      flex-direction: column;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 12px 20px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
      flex-wrap: wrap;
    }
    .brand { display: flex; align-items: center; gap: 10px; }
    .brand h1 { margin: 0; font-size: 15px; font-weight: 600; }
    .controls { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .pill {
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 11px;
      padding: 4px 10px;
      border-radius: 999px;
      border: 1px solid var(--border);
      background: var(--panel2);
      color: var(--muted);
    }
    .pill.laptop { color: var(--green); border-color: #065f46; }
    .pill.cloud { color: var(--amber); border-color: #78350f; }
    .pill.node { color: var(--accent); }
    button {
      background: var(--accent);
      color: #082f49;
      border: none;
      border-radius: 7px;
      padding: 7px 12px;
      font-size: 12px;
      font-weight: 600;
      cursor: pointer;
    }
    button:disabled { opacity: 0.5; cursor: wait; }
    button.sleep { background: #f59e0b; color: #1c1917; }
    button.wake { background: #34d399; color: #052e16; }
    button.ghost {
      background: transparent;
      color: var(--muted);
      border: 1px solid var(--border);
    }
    button.ghost:hover { color: var(--fg); border-color: #334155; }
    .grid {
      flex: 1;
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 14px;
      padding: 14px 20px;
      min-height: 0;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      display: flex;
      flex-direction: column;
      min-height: 430px;
      overflow: hidden;
    }
    .card-head {
      padding: 12px 14px;
      border-bottom: 1px solid var(--border);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
    }
    .card-head h2 { margin: 0; font-size: 13px; font-weight: 600; }
    .sub { font-size: 11px; color: var(--muted); font-family: ui-monospace, monospace; }
    textarea {
      flex: 1;
      width: 100%;
      border: none;
      background: var(--panel2);
      color: var(--fg);
      padding: 14px;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 13px;
      line-height: 1.6;
      resize: none;
      outline: none;
    }
    .chat-log {
      flex: 1;
      overflow: auto;
      padding: 12px 14px;
      display: flex;
      flex-direction: column;
      gap: 10px;
      background: var(--panel2);
    }
    .msg {
      padding: 9px 11px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--panel);
      font-size: 13px;
      line-height: 1.5;
    }
    .msg.user { border-color: #1e3a5f; }
    .msg-meta {
      display: flex;
      gap: 8px;
      font-size: 11px;
      color: var(--muted);
      font-family: ui-monospace, monospace;
      margin-bottom: 4px;
    }
    .msg pre {
      margin: 6px 0 0;
      padding: 8px;
      border-radius: 6px;
      background: #020617;
      color: #e2e8f0;
      font-size: 11.5px;
      overflow-x: auto;
      white-space: pre-wrap;
    }
    .quick-bar {
      padding: 8px 12px;
      border-top: 1px solid var(--border);
      display: flex;
      gap: 6px;
      flex-wrap: wrap;
      align-items: center;
      background: var(--panel);
    }
    .chat-form {
      display: flex;
      gap: 8px;
      padding: 10px 12px;
      border-top: 1px solid var(--border);
      background: var(--panel);
    }
    .chat-form input {
      flex: 1;
      background: var(--bg);
      border: 1px solid var(--border);
      color: var(--fg);
      border-radius: 7px;
      padding: 8px 10px;
      font-size: 13px;
      outline: none;
    }
    .telemetry {
      margin: 0 20px 16px;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 10px 14px;
    }
    .telemetry-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 8px;
    }
    .telemetry-head h3 { margin: 0; font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
    .events {
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 11.5px;
      color: var(--muted);
      display: flex;
      flex-direction: column;
      gap: 4px;
      max-height: 110px;
      overflow: auto;
    }
    .ev-line { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .ev-type { color: var(--purple); }
    .modal-backdrop {
      position: fixed;
      inset: 0;
      background: rgba(2, 6, 23, 0.78);
      display: none;
      align-items: center;
      justify-content: center;
      padding: 16px;
      z-index: 50;
    }
    .modal-backdrop.open { display: flex; }
    .modal {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 20px;
      max-width: 340px;
      width: 100%;
      text-align: center;
    }
    .modal h3 { margin: 0 0 6px; font-size: 15px; }
    .modal p { margin: 0 0 14px; font-size: 12px; color: var(--muted); }
    .qr-box {
      background: #ffffff;
      border-radius: 10px;
      padding: 12px;
      display: inline-block;
      margin-bottom: 12px;
    }
    .qr-box svg { display: block; width: 210px; height: 210px; }
    .qr-url {
      font-family: ui-monospace, monospace;
      font-size: 12px;
      color: var(--accent);
      word-break: break-all;
      margin-bottom: 14px;
    }
    @media (max-width: 860px) { .grid { grid-template-columns: 1fr; } }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <h1>Nomadic Always-On Workspace</h1>
      <span class="pill laptop" id="routePill">route: connecting...</span>
      <span class="pill node" id="nodePill">leader: ...</span>
      <span class="pill" id="meshPill">mesh: ...</span>
    </div>
    <div class="controls">
      <button id="qrBtn" class="ghost" type="button">Connect Phone (QR)</button>
      <button id="toggleTierBtn" class="sleep" type="button">Put Laptop to Sleep</button>
    </div>
  </header>

  <div class="grid">
    <section class="card">
      <div class="card-head">
        <h2>Always-On Notes (files-sdk + DO SQLite)</h2>
        <span class="sub" id="noteStatus">loading...</span>
      </div>
      <textarea id="noteEditor" placeholder="Type notes here. Saved via files-sdk on TeleportAgentDO and preserved across laptop-to-cloud failover."></textarea>
    </section>

    <section class="card">
      <div class="card-head">
        <h2>Immortal Agent Thread + /run @macbook</h2>
        <span class="sub" id="threadStatus">thread: workspace</span>
      </div>
      <div class="chat-log" id="chatLog"></div>
      <div class="quick-bar">
        <span class="sub">Quick /run:</span>
        <button type="button" class="ghost" data-cmd="/run @macbook git status -sb">git status</button>
        <button type="button" class="ghost" data-cmd="/run @macbook uname -a">uname -a</button>
        <button type="button" class="ghost" data-cmd="/run @macbook bun --version">bun --version</button>
      </div>
      <form class="chat-form" id="chatForm">
        <input id="chatInput" type="text" placeholder="Message agent or type /run @macbook <command>..." autocomplete="off" />
        <button type="submit">Send</button>
      </form>
    </section>
  </div>

  <section class="telemetry">
    <div class="telemetry-head">
      <h3>Live MachineRegistryDO Telemetry & Task Events</h3>
      <span class="sub" id="evCount">0 events</span>
    </div>
    <div class="events" id="eventsList">Waiting for events...</div>
  </section>

  <div class="modal-backdrop" id="qrModal">
    <div class="modal">
      <h3>Connect from your phone</h3>
      <p id="qrDesc">Scan with your camera on the same Wi-Fi or Tailscale network.</p>
      <div class="qr-box" id="qrBox">Loading QR...</div>
      <div class="qr-url" id="qrUrl"></div>
      <button id="qrCloseBtn" class="ghost" type="button">Close</button>
    </div>
  </div>

  <script>
    const routePill = document.getElementById('routePill');
    const nodePill = document.getElementById('nodePill');
    const meshPill = document.getElementById('meshPill');
    const toggleTierBtn = document.getElementById('toggleTierBtn');
    const noteEditor = document.getElementById('noteEditor');
    const noteStatus = document.getElementById('noteStatus');
    const chatLog = document.getElementById('chatLog');
    const chatForm = document.getElementById('chatForm');
    const chatInput = document.getElementById('chatInput');
    const eventsList = document.getElementById('eventsList');
    const evCount = document.getElementById('evCount');

    let currentTier = 'laptop';
    let noteTimer = null;
    let noteDirty = false;
    const taskOutputs = new Map();

    function escapeHtml(s) {
      return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    }

    function updateTierUI(tier, leader) {
      currentTier = tier;
      routePill.textContent = 'route: ' + tier + (tier === 'laptop' ? ' (:8788)' : ' (:8789)');
      routePill.className = 'pill ' + tier;
      if (leader) nodePill.textContent = 'leader: ' + leader;
      toggleTierBtn.textContent = tier === 'laptop' ? 'Put Laptop to Sleep' : 'Wake Laptop';
      toggleTierBtn.className = tier === 'laptop' ? 'sleep' : 'wake';
    }

    async function loadState() {
      const r = await fetch('/api/workspace/state');
      if (!r.ok) return;
      const data = await r.json();
      updateTierUI(data.route || data.tier, data.leaderNode);

      const onlineMachines = (data.machines || []).filter(m => m.online).map(m => '@' + m.machineId);
      meshPill.textContent = 'mesh: ' + (onlineMachines.length ? onlineMachines.join(', ') : 'connecting...');

      if (!noteDirty && typeof data.note === 'string') {
        noteEditor.value = data.note;
        noteStatus.textContent = 'synced via ' + (data.route || data.tier);
      }

      const msgs = data.messages || [];
      chatLog.innerHTML = msgs.length
        ? msgs.map(m => {
            const extra = taskOutputs.get(m.id);
            return '<div class="msg ' + escapeHtml(m.role) + '">' +
              '<div class="msg-meta"><span>' + escapeHtml(m.role) + '</span><span>node:' + escapeHtml(m.node || '?') + '</span><span>' + escapeHtml(m.tier || '') + '</span></div>' +
              '<div>' + escapeHtml(m.text) + '</div>' +
              (extra ? '<pre>' + escapeHtml(extra) + '</pre>' : '') +
            '</div>';
          }).join('')
        : '<div class="sub">No messages yet. Try clicking a Quick /run button or sending a message.</div>';
      chatLog.scrollTop = chatLog.scrollHeight;

      const evs = (data.events || []).slice(-12).reverse();
      evCount.textContent = (data.events || []).length + ' events';
      eventsList.innerHTML = evs.length
        ? evs.map(e => '<div class="ev-line"><span class="ev-type">' + escapeHtml(e.type) + '</span> [' + escapeHtml(e.source || 'mesh') + '] ' + escapeHtml(JSON.stringify(e.data || {})) + '</div>').join('')
        : 'No telemetry events yet. Run a command to see live OTel and task events.';
    }

    async function saveNote() {
      noteStatus.textContent = 'saving...';
      const r = await fetch('/api/workspace/note', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ content: noteEditor.value }),
      });
      if (r.ok) {
        const res = await r.json();
        noteDirty = false;
        updateTierUI(res.route || currentTier, res.leaderNode);
        noteStatus.textContent = 'saved on ' + (res.route || currentTier) + ' at ' + new Date().toLocaleTimeString();
      }
    }

    noteEditor.addEventListener('input', () => {
      noteDirty = true;
      noteStatus.textContent = 'editing...';
      clearTimeout(noteTimer);
      noteTimer = setTimeout(saveNote, 350);
    });

    async function sendMessage(text) {
      if (!text.trim()) return;
      const r = await fetch('/api/workspace/chat', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ text }),
      });
      if (!r.ok) return;
      const res = await r.json();
      updateTierUI(res.route || currentTier, res.leaderNode);
      await loadState();

      if (res.dispatched && res.dispatched.taskId) {
        const taskId = res.dispatched.taskId;
        for (let i = 0; i < 20; i++) {
          await new Promise(ok => setTimeout(ok, 300));
          const tr = await fetch('/api/workspace/tasks/' + encodeURIComponent(taskId));
          if (!tr.ok) break;
          const t = await tr.json();
          if (t && t.taskId) {
            const chunkText = (t.chunks || []).map(c => c.chunk).join('');
            const resText = t.result ? (t.result.stdout || t.result.output || JSON.stringify(t.result)) : '';
            const out = '$ ' + t.command + ' [' + t.programStatus + ' on @' + t.assignedMachine + ']\\n' + (chunkText || resText || '(running...)');
            const latestMsg = (await (await fetch('/api/workspace/state')).json()).messages.at(-1);
            if (latestMsg) taskOutputs.set(latestMsg.id, out);
            await loadState();
            if (t.status === 'completed' || t.status === 'failed') break;
          }
        }
      }
    }

    chatForm.addEventListener('submit', async (e) => {
      e.preventDefault();
      const text = chatInput.value;
      chatInput.value = '';
      await sendMessage(text);
    });

    document.querySelectorAll('button[data-cmd]').forEach(btn => {
      btn.addEventListener('click', () => sendMessage(btn.dataset.cmd));
    });

    toggleTierBtn.addEventListener('click', async () => {
      const target = currentTier === 'laptop' ? 'cloud' : 'laptop';
      toggleTierBtn.disabled = true;
      toggleTierBtn.textContent = target === 'cloud' ? 'Failing over to cloud...' : 'Waking laptop...';
      try {
        await fetch('/api/workspace/tier', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ tier: target }),
        });
        await loadState();
      } finally {
        toggleTierBtn.disabled = false;
      }
    });

    const qrBtn = document.getElementById('qrBtn');
    const qrModal = document.getElementById('qrModal');
    const qrBox = document.getElementById('qrBox');
    const qrUrl = document.getElementById('qrUrl');
    const qrDesc = document.getElementById('qrDesc');
    const qrCloseBtn = document.getElementById('qrCloseBtn');

    qrBtn.addEventListener('click', async () => {
      qrModal.classList.add('open');
      const r = await fetch('/api/workspace/qr');
      if (r.ok) {
        const data = await r.json();
        qrBox.innerHTML = data.svg;
        qrUrl.textContent = data.url;
        if (data.kind === 'tunnel') {
          qrDesc.textContent = 'Scan from anywhere (5G / LTE / any network). Includes a secure pairing token.';
        }
      }
    });
    qrCloseBtn.addEventListener('click', () => qrModal.classList.remove('open'));
    qrModal.addEventListener('click', (e) => {
      if (e.target === qrModal) qrModal.classList.remove('open');
    });

    loadState();
    setInterval(loadState, 3000);
  </script>
</body>
</html>`;

async function main() {
  // 1. Bundle the real Nomadic Worker with `bun build`
  const build = spawn(
    ["bun", "build", "worker/src/index.ts", "--target=browser", "--format=esm", "--outfile=worker/dist/worker.js"],
    { cwd: ROOT, stdout: "inherit", stderr: "inherit" },
  );
  if ((await build.exited) !== 0) {
    throw new Error("Failed to bundle worker/src/index.ts with bun build");
  }

  // 2. Start laptop workerd node
  await startWorkerd("laptop");

  // 3. Start Connect Relay (laptop :8788 -> cloud :8789 failover)
  relayProc = spawn(["bun", "run", "relay/connect-relay.ts"], {
    cwd: ROOT,
    env: {
      ...process.env,
      RELAY_PORT: String(RELAY_PORT),
      LAPTOP_URL: `http://127.0.0.1:${LAPTOP_PORT}`,
      LAPTOP_READY_URL: `http://127.0.0.1:${LAPTOP_PORT}/api/node`,
      CLOUD_1_URL: `http://127.0.0.1:${CLOUD_PORT}`,
      CLOUD_1_READY_URL: `http://127.0.0.1:${CLOUD_PORT}/api/node`,
      CLOUD_2_URL: `http://127.0.0.1:${CLOUD_PORT}`,
      CLOUD_2_READY_URL: `http://127.0.0.1:${CLOUD_PORT}/api/node`,
    },
    stdout: "ignore",
    stderr: "pipe",
  });
  await waitForHttp(`${RELAY_URL}/_connect/status`);

  // 4. Seed initial note if missing
  const existingNote = await proxyRelay("/api/threads/workspace/artifacts/workspace-notes.md?platform=slack");
  if (existingNote.status === 404) {
    await proxyRelay("/api/threads/workspace/artifacts?platform=slack", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        name: "workspace-notes.md",
        contentType: "text/markdown",
        content: [
          "# Always-On Nomadic Notes",
          "",
          "This note is stored via files-sdk inside TeleportAgentDO.",
          "",
          "Try the failover demo:",
          "1. Edit this note or click a Quick /run button on the right.",
          "2. Click 'Put Laptop to Sleep' in the top-right bar.",
          "3. Watch the route pill switch from laptop (:8788) to cloud (:8789) with a new DO leader ID while your note and thread stay live.",
        ].join("\n"),
      }),
    });
  }

  // 5. Connect local machine executor sidecar (@macbook)
  sidecarProc = spawn(
    ["bun", "run", "scripts/nomadic-join.ts", "--hub", RELAY_URL, "--name", "macbook", "--tags", "macos,local", "--allow-exec"],
    { cwd: ROOT, stdout: "ignore", stderr: "pipe" },
  );

  // 6. Start Workspace UI + Control Plane FIRST so the origin is listening before cloudflared connects
  let phoneEndpoint: { url: string; kind: "tunnel" | "custom" | "tailscale" | "lan" | "local" } = detectPhoneUrl(UI_PORT);
  let qrSvg = await QRCode.toString(phoneEndpoint.url, { type: "svg", margin: 2, errorCorrectionLevel: "L" });

  const server = Bun.serve({
    port: UI_PORT,
    hostname: USE_TUNNEL ? "127.0.0.1" : "0.0.0.0",
    async fetch(request, srv) {
      const url = new URL(request.url);

      if (url.pathname === "/_tunnel_ready") {
        return new Response("ok", { status: 200 });
      }

      // In tunnel mode, require either localhost or a paired session cookie
      if (USE_TUNNEL) {
        const remote = srv.requestIP(request)?.address;
        const pairParam = url.searchParams.get("p") ?? url.searchParams.get("pair");
        if (pairParam && timingSafeEqual(pairParam, PAIR_TOKEN)) {
          const isHttps = request.headers.get("x-forwarded-proto") === "https";
          return new Response(null, {
            status: 302,
            headers: {
              location: "/",
              "set-cookie": `nomadic_session=${SESSION_TOKEN}; Path=/; HttpOnly; SameSite=Lax${isHttps ? "; Secure" : ""}`,
            },
          });
        }
        const cookie = getCookie(request, "nomadic_session");
        const authorized =
          isLocalDirectRequest(request, remote) ||
          (cookie !== null && timingSafeEqual(cookie, SESSION_TOKEN));
        if (!authorized) {
          return new Response("Unauthorized: scan the QR code from your Nomadic terminal to pair this device.", {
            status: 401,
            headers: { "content-type": "text/plain; charset=utf-8" },
          });
        }
      }

      if (url.pathname === "/" && (request.method === "GET" || request.method === "HEAD")) {
        return new Response(request.method === "HEAD" ? null : UI_HTML, {
          headers: { "content-type": "text/html; charset=utf-8" },
        });
      }

      if (url.pathname === "/api/workspace/qr" && request.method === "GET") {
        return Response.json({
          url: phoneEndpoint.url,
          kind: phoneEndpoint.kind,
          svg: qrSvg,
        });
      }

      if (url.pathname === "/api/workspace/state" && request.method === "GET") {
        const [threadRes, noteRes, machinesRes, eventsRes] = await Promise.all([
          proxyRelay("/api/threads/workspace?platform=slack"),
          proxyRelay("/api/threads/workspace/artifacts/workspace-notes.md?platform=slack"),
          proxyRelay("/api/machines"),
          proxyRelay("/api/machines/events"),
        ]);

        const threadData = (threadRes.data ?? {}) as {
          leaderNode?: string;
          messages?: unknown[];
        };
        const machinesData = (machinesRes.data ?? {}) as { machines?: unknown[] };
        const eventsData = (eventsRes.data ?? {}) as { events?: unknown[] };

        const noteContent =
          noteRes.status === 200
            ? typeof noteRes.data === "object" && noteRes.data !== null && "text" in noteRes.data
              ? String((noteRes.data as { text?: string }).text ?? "")
              : String(noteRes.data ?? "")
            : "";

        return Response.json({
          tier: activeTier,
          route: threadRes.route,
          leaderNode: threadData.leaderNode ?? null,
          note: noteContent,
          messages: threadData.messages ?? [],
          machines: machinesData.machines ?? [],
          events: eventsData.events ?? [],
        });
      }

      if (url.pathname === "/api/workspace/note" && request.method === "POST") {
        const body = (await request.json().catch(() => ({}))) as { content?: string };
        const saved = await proxyRelay("/api/threads/workspace/artifacts?platform=slack", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            name: "workspace-notes.md",
            contentType: "text/markdown",
            content: body.content ?? "",
          }),
        });
        const data = (saved.data ?? {}) as Record<string, unknown>;
        return Response.json({ ok: saved.status < 300, route: saved.route, ...data }, { status: saved.status });
      }

      if (url.pathname === "/api/workspace/chat" && request.method === "POST") {
        const body = (await request.json().catch(() => ({}))) as { text?: string };
        const sent = await proxyRelay("/api/chat/slack/webhook", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            threadId: "workspace",
            sender: "you",
            text: body.text ?? "",
          }),
        });
        const data = (sent.data ?? {}) as Record<string, unknown>;
        return Response.json({ ok: sent.status < 300, route: sent.route, ...data }, { status: sent.status });
      }

      if (url.pathname.startsWith("/api/workspace/tasks/") && request.method === "GET") {
        const taskId = url.pathname.slice("/api/workspace/tasks/".length);
        const res = await proxyRelay(`/api/machines/tasks/${encodeURIComponent(taskId)}`);
        return Response.json(res.data, { status: res.status });
      }

      if (url.pathname === "/api/workspace/tier" && request.method === "POST") {
        const body = (await request.json().catch(() => ({}))) as { tier?: "laptop" | "cloud" };
        const target = body.tier === "cloud" ? "cloud" : "laptop";
        const result = await switchTier(target);
        return Response.json({ ok: true, ...result });
      }

      return Response.json({ error: "Not Found" }, { status: 404 });
    },
  });

  const cleanup = async () => {
    server.stop(true);
    try { tunnelProc?.kill("SIGTERM"); } catch {}
    try { sidecarProc?.kill("SIGTERM"); } catch {}
    try { relayProc?.kill("SIGTERM"); } catch {}
    await stopWorkerd();
    process.exit(0);
  };
  process.on("SIGINT", cleanup);
  process.on("SIGTERM", cleanup);

  if (USE_TUNNEL) {
    console.log("Starting Cloudflare Quick Tunnel and waiting for public DNS/HTTPS readiness...");
    try {
      const tunnelBase = await startCloudflaredTunnel(UI_PORT).catch(async () => {
        await Bun.sleep(1500);
        return startCloudflaredTunnel(UI_PORT);
      });
      await waitForPublicTunnel(tunnelBase);
      phoneEndpoint = { url: `${tunnelBase}/?p=${PAIR_TOKEN}`, kind: "tunnel" };
      qrSvg = await QRCode.toString(phoneEndpoint.url, { type: "svg", margin: 2, errorCorrectionLevel: "L" });
    } catch (err) {
      console.warn(`Tunnel unavailable (${String(err)}), falling back to ${phoneEndpoint.url}`);
      try { tunnelProc?.kill("SIGTERM"); } catch {}
      tunnelProc = null;
    }
  }
  const qrTerminal = renderTerminalQr(phoneEndpoint.url);

  console.log("");
  console.log(`Nomadic Always-On Workspace ready:`);
  console.log(`  Local:   http://localhost:${UI_PORT}`);
  console.log(`  Phone:   ${phoneEndpoint.url} (${phoneEndpoint.kind})`);
  console.log(`  Relay:   ${RELAY_URL}`);
  console.log(`  Active:  laptop (http://127.0.0.1:${LAPTOP_PORT}) -> cloud failover (http://127.0.0.1:${CLOUD_PORT})`);
  console.log(`  Sidecar: @macbook (--allow-exec)`);
  console.log("");
  console.log(
    USE_TUNNEL
      ? "Scan from your phone from ANY network (5G/LTE, no Wi-Fi or Tailscale needed):"
      : "Scan from your phone (same Wi-Fi or Tailscale; install cloudflared for automatic HTTPS tunnel):",
  );
  console.log(qrTerminal);
  console.log("Press Ctrl+C to stop.");
}

main().catch(async (err) => {
  console.error(err);
  try { tunnelProc?.kill("SIGTERM"); } catch {}
  try { sidecarProc?.kill("SIGTERM"); } catch {}
  try { relayProc?.kill("SIGTERM"); } catch {}
  await stopWorkerd();
  process.exit(1);
});

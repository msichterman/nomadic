import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { spawn, type ChildProcess } from "node:child_process";
import { rmSync } from "node:fs";
import { timingSafeEqual, verifyBearerToken, verifyHmacSha256 } from "../worker/src/services/Auth.ts";
import { redactSensitive } from "../worker/src/services/Telemetry.ts";

const PORT = 18887;
const HUB = `http://localhost:${PORT}`;

let workerdProc: ChildProcess | null = null;

async function runCli(args: string[], extraEnv: Record<string, string> = {}) {
  const proc = Bun.spawn(["bun", "run", "scripts/nomadic-cli.ts", ...args], {
    env: { ...process.env, NOMADIC_HUB: HUB, ...extraEnv },
    stdout: "pipe",
    stderr: "pipe",
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { stdout: stdout.trim(), stderr: stderr.trim(), exitCode };
}

beforeAll(async () => {
  const build = Bun.spawnSync(["bun", "run", "build:worker"]);
  if (build.exitCode !== 0) {
    throw new Error(`Worker build failed: ${new TextDecoder().decode(build.stderr)}`);
  }

  rmSync("worker/.wrangler", { recursive: true, force: true });
  workerdProc = spawn(
    "bunx",
    ["workerd", "serve", "--experimental", "./worker", "-s", `http=localhost:${PORT}`],
    { stdio: "ignore" },
  );

  for (let i = 0; i < 40; i++) {
    try {
      const r = await fetch(`${HUB}/api/node`);
      if (r.ok) return;
    } catch {}
    await Bun.sleep(150);
  }
  throw new Error("workerd failed to start for test suite");
});

afterAll(() => {
  workerdProc?.kill("SIGTERM");
  rmSync("worker/.wrangler", { recursive: true, force: true });
});

describe("Unit: Auth & Telemetry Redaction", () => {
  test("timingSafeEqual & verifyBearerToken", () => {
    expect(timingSafeEqual("abc", "abc")).toBe(true);
    expect(timingSafeEqual("abc", "abd")).toBe(false);
    expect(timingSafeEqual("abc", "abcd")).toBe(false);

    const openReq = new Request("http://localhost/api/machines");
    expect(verifyBearerToken(openReq, undefined)).toBe(true);
    expect(verifyBearerToken(openReq, "secret-123")).toBe(false);

    const headerReq = new Request("http://localhost/api/machines", {
      headers: { authorization: "Bearer secret-123" },
    });
    expect(verifyBearerToken(headerReq, "secret-123")).toBe(true);

    const wsReq = new Request("http://localhost/api/threads/t1/ws?token=secret-123");
    expect(verifyBearerToken(wsReq, "secret-123")).toBe(true);
  });

  test("verifyHmacSha256 validates Slack and generic signatures", async () => {
    const secret = "whsec_test_key";
    const payload = "v0:1700000000:{\"text\":\"hello\"}";
    const enc = new TextEncoder();
    const key = await crypto.subtle.importKey(
      "raw",
      enc.encode(secret),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"],
    );
    const sigHex = Array.from(new Uint8Array(await crypto.subtle.sign("HMAC", key, enc.encode(payload))))
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");

    expect(await verifyHmacSha256(secret, payload, `v0=${sigHex}`)).toBe(true);
    expect(await verifyHmacSha256(secret, payload, `sha256=${sigHex}`)).toBe(true);
    expect(await verifyHmacSha256(secret, `${payload}!`, `v0=${sigHex}`)).toBe(false);
  });

  test("redactSensitive recursively scrubs secrets and Bearer tokens", () => {
    const input = {
      path: "/api/checkout",
      headers: {
        Authorization: "Bearer super_secret_jwt",
        cookie: "session=xyz",
        "x-request-id": "req-1",
      },
      nested: { apiKey: "sk_live_123", ok: "visible" },
    };
    const redacted = redactSensitive(input) as typeof input;
    expect(redacted.headers.Authorization).toBe("[REDACTED]");
    expect(redacted.headers.cookie).toBe("[REDACTED]");
    expect(redacted.headers["x-request-id"]).toBe("req-1");
    expect(redacted.nested.apiKey).toBe("[REDACTED]");
    expect(redacted.nested.ok).toBe("visible");
  });
});

describe("Scenario 1: Pairing, Replay Protection & Chat-to-Machine Dispatch", () => {
  test("one-time pairing code works once and rejects replay with 401", async () => {
    const pairRes = (await (await fetch(`${HUB}/api/machines/pair`, { method: "POST" })).json()) as {
      pairingCode: string;
    };
    expect(pairRes.pairingCode).toMatch(/^pair-/);

    const first = await fetch(`${HUB}/api/machines/register`, {
      method: "POST",
      body: JSON.stringify({
        machineId: "macbook",
        name: "MacBook Pro",
        tier: "local",
        tags: ["macos", "repo"],
        pairingCode: pairRes.pairingCode,
      }),
    });
    expect(first.status).toBe(200);

    const replay = await fetch(`${HUB}/api/machines/register`, {
      method: "POST",
      body: JSON.stringify({
        machineId: "attacker",
        pairingCode: pairRes.pairingCode,
      }),
    });
    expect(replay.status).toBe(401);
  });

  test("Slack /run @gpu-rig dispatches to MachineRegistryDO & falls back when @macbook is offline", async () => {
    await fetch(`${HUB}/api/machines/register`, {
      method: "POST",
      body: JSON.stringify({ machineId: "gpu-rig", name: "RTX 4090", tier: "local", tags: ["linux", "gpu"] }),
    });
    await fetch(`${HUB}/api/machines/register`, {
      method: "POST",
      body: JSON.stringify({ machineId: "cloud-standby", name: "Cloud VM", tier: "cloud", tags: ["always-on"] }),
    });

    // Slack URL verification handshake
    const challenge = (await (
      await fetch(`${HUB}/api/chat/slack/webhook`, {
        method: "POST",
        body: JSON.stringify({ type: "url_verification", challenge: "nomadic-challenge" }),
      })
    ).json()) as { challenge: string };
    expect(challenge.challenge).toBe("nomadic-challenge");

    // Chat -> Machine direct dispatch
    const chatRes = (await (
      await fetch(`${HUB}/api/chat/slack/webhook`, {
        method: "POST",
        body: JSON.stringify({
          threadId: "C01-eval",
          sender: "matt@slack",
          text: "/run @gpu-rig echo eval-ok",
        }),
      })
    ).json()) as {
      ok: boolean;
      subscribed: boolean;
      dispatched: { taskId: string; assignedMachine: string; fallbackUsed: boolean };
    };
    expect(chatRes.ok).toBe(true);
    expect(chatRes.subscribed).toBe(true);
    expect(chatRes.dispatched.assignedMachine).toBe("gpu-rig");
    expect(chatRes.dispatched.fallbackUsed).toBe(false);

    // Mark @macbook offline -> targeted /run @macbook falls back to @cloud-standby
    await fetch(`${HUB}/api/machines/register`, {
      method: "POST",
      body: JSON.stringify({ machineId: "macbook", offline: true }),
    });
    const fallbackRes = (await (
      await fetch(`${HUB}/api/chat/slack/webhook`, {
        method: "POST",
        body: JSON.stringify({
          threadId: "C01-fallback",
          sender: "matt@phone",
          text: "/run @macbook pnpm test",
        }),
      })
    ).json()) as {
      dispatched: { assignedMachine: string; fallbackUsed: boolean };
    };
    expect(fallbackRes.dispatched.assignedMachine).toBe("cloud-standby");
    expect(fallbackRes.dispatched.fallbackUsed).toBe(true);
  });
});

describe("Scenario 2: d3k-Style OTel Feedback Loop, Redaction & Error Context", () => {
  test("ingests OTel spans, redacts secrets, and returns error with preceding context", async () => {
    await fetch(`${HUB}/api/machines/telemetry`, {
      method: "POST",
      body: JSON.stringify({
        source: "server",
        level: "info",
        name: "http.request",
        traceId: "tr-01",
        durationMs: 14,
        attributes: { path: "/checkout", apiKey: "sk_secret_999", note: "Bearer leaked_tok" },
      }),
    });
    await fetch(`${HUB}/api/machines/telemetry`, {
      method: "POST",
      body: JSON.stringify({
        source: "server",
        level: "error",
        name: "db.timeout",
        traceId: "tr-01",
        durationMs: 5002,
        attributes: { query: "SELECT * FROM orders", password: "db_password_123" },
      }),
    });

    const errRes = (await (await fetch(`${HUB}/api/machines/errors?context=3`)).json()) as {
      count: number;
      errors: Array<{
        error: { kind: string; payload: { attributes: { password: string } } };
        context: Array<{ kind: string; payload: { attributes?: { apiKey?: string; note?: string } } }>;
      }>;
    };
    expect(errRes.count).toBeGreaterThanOrEqual(1);
    const dbErr = errRes.errors.find((e) => e.error.kind === "otel.db.timeout");
    expect(dbErr).toBeDefined();
    expect(dbErr!.error.payload.attributes.password).toBe("[REDACTED]");

    const prevSpan = dbErr!.context.find((c) => c.kind === "otel.http.request");
    expect(prevSpan).toBeDefined();
    expect(prevSpan!.payload.attributes?.apiKey).toBe("[REDACTED]");
    expect(prevSpan!.payload.attributes?.note).toBe("Bearer [REDACTED]");

    // Also verify CLI `nomadic errors --json`
    const cliErr = await runCli(["errors", "--context", "2", "--json"]);
    expect(cliErr.exitCode).toBe(0);
    expect(cliErr.stdout).toContain("otel.db.timeout");
  });
});

describe("Scenario 3: Rex-Style CLI Verbs & Encrypted Per-Account Login Vault", () => {
  test("run, send, capture, wait, and events work end-to-end via effect/cli", async () => {
    const runOut = await runCli(["run", "--label", "ci", "--machine", "@cloud-standby", "--detach", "pnpm test"]);
    expect(runOut.exitCode).toBe(0);
    expect(runOut.stdout).toContain("ci");

    const sendOut = await runCli(["send", "ci", "focus on auth.test.ts"]);
    expect(sendOut.exitCode).toBe(0);

    await fetch(`${HUB}/api/machines/tasks/ci/chunk`, {
      method: "POST",
      body: JSON.stringify({ stream: "stdout", chunk: "PASS 12/12 specs\n" }),
    });
    await fetch(`${HUB}/api/machines/tasks/ci/complete`, {
      method: "POST",
      body: JSON.stringify({ status: "completed", output: { exitCode: 0 } }),
    });

    const cap = await runCli(["capture", "ci"]);
    expect(cap.exitCode).toBe(0);
    expect(cap.stdout).toContain("PASS 12/12 specs");

    const wait = await runCli(["wait", "ci"]);
    expect(wait.exitCode).toBe(0);
    expect(wait.stdout).toContain("ci: done");

    const evs = await runCli(["events", "--source", "mesh"]);
    expect(evs.exitCode).toBe(0);
    expect(evs.stdout).toContain("task.input_sent");
  });

  test("AES-256-GCM vault stores ciphertext in files-sdk and decrypts only with right key", async () => {
    const setRes = await runCli(
      ["vault", "set", "work", "stripe_key", "sk_live_nomadic_99"],
      { NOMADIC_VAULT_KEY: "correct-horse-battery" },
    );
    expect(setRes.exitCode).toBe(0);

    // Raw object stored in files-sdk MUST be encrypted (never contain plaintext)
    const rawBlob = (await (
      await fetch(`${HUB}/api/threads/vault-work/artifacts/stripe_key.enc.json`)
    ).json()) as { text: string };
    expect(rawBlob.text).toContain("AES-256-GCM");
    expect(rawBlob.text).not.toContain("sk_live_nomadic_99");

    // Decrypt with correct key
    const getOk = await runCli(
      ["vault", "get", "work", "stripe_key"],
      { NOMADIC_VAULT_KEY: "correct-horse-battery" },
    );
    expect(getOk.exitCode).toBe(0);
    expect(getOk.stdout).toBe("sk_live_nomadic_99");

    // Wrong key fails cleanly
    const getBad = await runCli(
      ["vault", "get", "work", "stripe_key"],
      { NOMADIC_VAULT_KEY: "wrong-passphrase" },
    );
    expect(getBad.exitCode).not.toBe(0);
  });
});

describe("Scenario 4: Live Effect Sidecar (nomadic-join --allow-exec) & Connect Relay Failover", () => {
  test("live nomadic-join sidecar executes real shell command and streams stdout to nomadic run", async () => {
    const sidecar = spawn(
      "bun",
      ["run", "scripts/nomadic-join.ts", "--name", "live-exec", "--tags", "local,sh", "--hub", HUB, "--allow-exec"],
      { stdio: "ignore" },
    );

    try {
      // Wait for @live-exec to appear online in MachineRegistryDO
      let online = false;
      for (let i = 0; i < 30; i++) {
        const res = (await (await fetch(`${HUB}/api/machines`)).json()) as {
          machines: Array<{ machineId: string; online: boolean }>;
        };
        if (res.machines.some((m) => m.machineId === "live-exec" && m.online)) {
          online = true;
          break;
        }
        await Bun.sleep(150);
      }
      expect(online).toBe(true);

      const res = await runCli([
        "run",
        "--label",
        "live-sh",
        "--machine",
        "@live-exec",
        "echo nomadic-effect-stream-ok",
      ]);
      expect(res.exitCode).toBe(0);
      expect(res.stdout).toContain("nomadic-effect-stream-ok");
    } finally {
      sidecar.kill("SIGINT");
    }
  });

  test("live Connect Relay automatically fails over to cloud node when laptop is unreachable", async () => {
    const relayPort = 18890;
    const relay = spawn("bun", ["run", "relay/connect-relay.ts"], {
      env: {
        ...process.env,
        RELAY_PORT: String(relayPort),
        LAPTOP_URL: "http://localhost:19999",
        LAPTOP_READY_URL: "http://localhost:19999/ready",
        CLOUD_1_URL: HUB,
        CLOUD_1_READY_URL: `${HUB}/api/node`,
        CLOUD_2_URL: HUB,
        CLOUD_2_READY_URL: `${HUB}/api/node`,
      },
      stdio: "ignore",
    });

    try {
      let statusRes: Response | null = null;
      for (let i = 0; i < 30; i++) {
        try {
          const r = await fetch(`http://localhost:${relayPort}/_connect/status`);
          if (r.ok) {
            statusRes = r;
            break;
          }
        } catch {}
        await Bun.sleep(150);
      }
      expect(statusRes).not.toBeNull();
      const status = (await statusRes!.json()) as { activeTier: string };
      expect(status.activeTier).toBe("cloud");

      const proxied = await fetch(`http://localhost:${relayPort}/api/node`);
      expect(proxied.ok).toBe(true);
      expect(proxied.headers.get("x-compute-tier")).toBe("cloud");
      const nodeInfo = (await proxied.json()) as { name: string };
      expect(nodeInfo.name).toBe("nomadic");
    } finally {
      relay.kill("SIGTERM");
    }
  });
});

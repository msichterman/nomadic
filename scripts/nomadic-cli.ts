#!/usr/bin/env bun
/**
 * Nomadic Durable CLI Executor & Per-Account Encrypted Login Vault (`bun run nomadic`).
 *
 * Usage:
 *   # Run a durable CLI command across your mesh (streams live stdout chunks):
 *   bun run nomadic -- pnpm dev
 *   bun run nomadic -- --machine @macbook claude "fix failing tests"
 *   bun run nomadic -- --tag gpu ollama run qwen3 "summarize diff"
 *
 *   # Store / retrieve encrypted per-account logins in files-sdk object storage:
 *   NOMADIC_VAULT_KEY=my-secret bun run nomadic -- vault set personal github_token ghp_xxx
 *   NOMADIC_VAULT_KEY=my-secret bun run nomadic -- vault get personal github_token
 */

const hub = process.env.NOMADIC_HUB ?? "http://localhost:8780";
const token = process.env.NOMADIC_TOKEN ?? "";

function authHeaders(): Record<string, string> {
  const h: Record<string, string> = { "content-type": "application/json" };
  if (token) h.authorization = `Bearer ${token}`;
  return h;
}

async function deriveVaultKey(passphrase: string): Promise<CryptoKey> {
  const enc = new TextEncoder();
  const hash = await crypto.subtle.digest("SHA-256", enc.encode(passphrase));
  return crypto.subtle.importKey("raw", hash, { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
}

async function encryptSecret(passphrase: string, plaintext: string): Promise<string> {
  const key = await deriveVaultKey(passphrase);
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ct = await crypto.subtle.encrypt(
    { name: "AES-GCM", iv },
    key,
    new TextEncoder().encode(plaintext),
  );
  return JSON.stringify({
    alg: "AES-256-GCM",
    iv: Buffer.from(iv).toString("base64"),
    ct: Buffer.from(ct).toString("base64"),
  });
}

async function decryptSecret(passphrase: string, envelopeJson: string): Promise<string> {
  const env = JSON.parse(envelopeJson) as { iv: string; ct: string };
  const key = await deriveVaultKey(passphrase);
  const pt = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv: Buffer.from(env.iv, "base64") },
    key,
    Buffer.from(env.ct, "base64"),
  );
  return new TextDecoder().decode(pt);
}

async function handleVault(args: string[]) {
  const [action, account, keyName, value] = args;
  const passphrase = process.env.NOMADIC_VAULT_KEY;
  if (!passphrase) {
    throw new Error("Set NOMADIC_VAULT_KEY to encrypt/decrypt per-account logins");
  }
  if (!account || !keyName) {
    throw new Error("Usage: nomadic vault <set|get> <account> <key> [value]");
  }

  const threadId = `vault-${account}`;
  if (action === "set") {
    if (value === undefined) throw new Error("Value required for vault set");
    const encrypted = await encryptSecret(passphrase, value);
    const res = await fetch(`${hub}/api/threads/${encodeURIComponent(threadId)}/artifacts`, {
      method: "POST",
      headers: authHeaders(),
      body: JSON.stringify({
        name: `${keyName}.enc.json`,
        content: encrypted,
        contentType: "application/json",
      }),
    });
    if (!res.ok) throw new Error(`Vault write failed (${res.status}): ${await res.text()}`);
    console.log(`✓ Stored encrypted login "${keyName}" for account "${account}" in files-sdk object storage`);
    return;
  }

  if (action === "get") {
    const res = await fetch(
      `${hub}/api/threads/${encodeURIComponent(threadId)}/artifacts/${encodeURIComponent(`${keyName}.enc.json`)}`,
      { headers: authHeaders() },
    );
    if (!res.ok) throw new Error(`Vault read failed (${res.status}): ${await res.text()}`);
    const data = (await res.json()) as { text: string };
    const plaintext = await decryptSecret(passphrase, data.text);
    console.log(plaintext);
    return;
  }

  throw new Error(`Unknown vault action "${action}". Use "set" or "get".`);
}

async function runExecutor(args: string[]) {
  let targetMachine: string | undefined;
  let requiredTag: string | undefined;
  const cmdParts: string[] = [];

  for (let i = 0; i < args.length; i++) {
    if (args[i] === "--machine" && args[i + 1]) {
      targetMachine = args[++i];
    } else if (args[i] === "--tag" && args[i + 1]) {
      requiredTag = args[++i];
    } else {
      cmdParts.push(args[i]!);
    }
  }

  const command = cmdParts.join(" ").trim();
  if (!command) {
    console.log("Usage:");
    console.log("  bun run nomadic -- [--machine @name] [--tag gpu] <command...>");
    console.log("  bun run nomadic -- vault <set|get> <account> <key> [value]");
    process.exit(1);
  }

  const dispatchRes = await fetch(`${hub}/api/machines/dispatch`, {
    method: "POST",
    headers: authHeaders(),
    body: JSON.stringify({ targetMachine, requiredTag, command }),
  });
  if (!dispatchRes.ok) {
    throw new Error(`Dispatch failed (${dispatchRes.status}): ${await dispatchRes.text()}`);
  }
  const dispatched = (await dispatchRes.json()) as {
    taskId: string;
    assignedMachine: string;
    fallbackUsed: boolean;
  };
  console.log(
    `→ Dispatched ${dispatched.taskId} to @${dispatched.assignedMachine}${dispatched.fallbackUsed ? " (fallback)" : ""}: ${command}`,
  );

  // Stream live chunks until task completes
  let printedChunks = 0;
  while (true) {
    const res = await fetch(`${hub}/api/machines/tasks/${dispatched.taskId}`, {
      headers: authHeaders(),
    });
    if (res.ok) {
      const task = (await res.json()) as {
        status: string;
        chunks?: Array<{ stream: string; chunk: string }>;
        result?: unknown;
      };
      const chunks = task.chunks ?? [];
      while (printedChunks < chunks.length) {
        const c = chunks[printedChunks++]!;
        process.stdout.write(c.chunk);
      }
      if (task.status === "completed" || task.status === "failed") {
        console.log(`\n✓ Task ${dispatched.taskId} ${task.status}`);
        process.exit(task.status === "completed" ? 0 : 1);
      }
    }
    await Bun.sleep(500);
  }
}

async function main() {
  const args = process.argv.slice(2);
  if (args[0] === "vault") {
    await handleVault(args.slice(1));
  } else {
    await runExecutor(args);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

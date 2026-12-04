#!/usr/bin/env bun
/**
 * Nomadic Tailscale + R2/S3 native node launcher (`bun run up`).
 *
 * Auto-detects this machine's Tailscale IPv4 (100.64.x.x) and starts a real
 * workerd cluster node on `--cluster-addr <tailscale-ip>:7000` backed by your
 * shared Cloudflare R2 / AWS S3 / GCS bucket.
 */

import { execSync, spawn } from "node:child_process";

function detectTailscaleIp(): string | null {
  try {
    return execSync("tailscale ip -4", { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] })
      .trim()
      .split("\n")[0] || null;
  } catch {
    return null;
  }
}

const clusterIp = process.env.CLUSTER_IP ?? detectTailscaleIp() ?? "127.0.0.1";
const httpPort = process.env.PORT ?? "8787";
const bucket = process.env.WORKERD_CLUSTER_BUCKET;

if (!bucket) {
  console.log("Nomadic Tailscale + R2/S3 Launcher");
  console.log(`Detected cluster IP: ${clusterIp}`);
  console.log("\nSet these env vars to join a live cross-machine workerd cluster:");
  console.log("  export AWS_ENDPOINT_URL=https://<ACCOUNT_ID>.r2.cloudflarestorage.com");
  console.log("  export AWS_REGION=auto");
  console.log("  export AWS_ACCESS_KEY_ID=...");
  console.log("  export AWS_SECRET_ACCESS_KEY=...");
  console.log("  export WORKERD_CLUSTER_BUCKET=s3://<BUCKET>/nomadic");
  console.log("  export WORKERD_CLUSTER_KEY=$(openssl rand -hex 32)");
  console.log("\nStarting single-node local workerd instead (no bucket configured)...");
  const child = spawn("bunx", ["workerd", "serve", "--experimental", "./worker", "-s", `http=localhost:${httpPort}`], {
    stdio: "inherit",
  });
  child.on("exit", (code) => process.exit(code ?? 0));
} else {
  console.log(`Starting Nomadic workerd cluster node on ${clusterIp}:7000 (HTTP :${httpPort})...`);
  console.log(`Shared cluster bucket: ${bucket}`);
  const child = spawn(
    "bunx",
    [
      "workerd",
      "serve",
      "--experimental",
      "./worker",
      "--cluster-addr",
      `${clusterIp}:7000`,
      "-s",
      `http=0.0.0.0:${httpPort}`,
    ],
    { stdio: "inherit" },
  );
  child.on("exit", (code) => process.exit(code ?? 0));
}

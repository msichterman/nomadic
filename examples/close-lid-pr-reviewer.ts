#!/usr/bin/env bun
/**
 * Example 1: Close-Your-Lid Git PR Reviewer
 *
 * Reads your REAL local git repository (branch, recent commits, working diff)
 * using `effect/process` ChildProcessSpawner on the `laptop` tier, uploads the
 * real diff bundle into `files-sdk` object storage bound to an immortal Slack
 * thread, then continues the review from the `cloud` tier (as if you closed
 * your laptop lid and replied from your phone).
 *
 * Run against `bun run dev` or a 3-node Docker cluster:
 *   NOMADIC_HUB=http://localhost:8787 bun run examples/close-lid-pr-reviewer.ts
 */

import { BunRuntime, BunServices } from "@effect/platform-bun";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as Schema from "effect/Schema";

class ReviewerError extends Schema.TaggedError<ReviewerError>()("ReviewerError", {
  message: Schema.String,
}) {}

const postJson = Effect.fn("Reviewer.postJson")(function* <T>(
  url: string,
  body: unknown,
  headers: Record<string, string> = {},
) {
  const res = yield* Effect.tryPromise({
    try: () =>
      fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json", ...headers },
        body: JSON.stringify(body),
      }),
    catch: (e) => new ReviewerError({ message: String(e) }),
  });
  if (!res.ok) {
    const text = yield* Effect.promise(() => res.text());
    return yield* new ReviewerError({ message: `HTTP ${res.status}: ${text}` });
  }
  return (yield* Effect.promise(() => res.json())) as T;
});

const program = Effect.gen(function* () {
  const hub = yield* Config.String("NOMADIC_HUB").pipe(Config.withDefault("http://localhost:8787"));
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  // 1. Collect REAL local git context on the laptop tier
  const branch = yield* spawner
    .string(ChildProcess.make("git", ["rev-parse", "--abbrev-ref", "HEAD"]))
    .pipe(Effect.map((s) => s.trim()), Effect.catch(() => Effect.succeed("unknown")));

  const recentCommits = yield* spawner
    .string(ChildProcess.make("git", ["log", "-n", "5", "--oneline"]))
    .pipe(Effect.map((s) => s.trim()), Effect.catch(() => Effect.succeed("(no commits)")));

  const diffStat = yield* spawner
    .string(ChildProcess.make("git", ["diff", "--stat", "HEAD~1..HEAD"]))
    .pipe(Effect.map((s) => s.trim()), Effect.catch(() => Effect.succeed("(initial commit)")));

  const diffBundle = [
    `# Git Context Snapshot`,
    `Branch: ${branch}`,
    ``,
    `## Recent Commits`,
    recentCommits,
    ``,
    `## Last Commit Diff Stat`,
    diffStat,
  ].join("\n");

  const threadId = `pr-${branch}-${Date.now()}`;
  yield* Console.log(`[LAPTOP] Captured real git snapshot from branch "${branch}" (${diffBundle.length} bytes)`);

  // 2. Start immortal Slack thread on LAPTOP and upload the real diff via files-sdk
  const turn1 = yield* postJson<{
    reply: string;
    subscribed: boolean;
    artifactKey: string;
  }>(
    `${hub}/api/chat/slack/webhook`,
    {
      threadId,
      sender: "dev@macbook",
      text: `Review branch ${branch} before I close my laptop`,
      attachment: {
        name: "git-context.md",
        content: diffBundle,
        contentType: "text/markdown",
      },
    },
    { "x-compute-tier": "laptop" },
  );
  yield* Console.log(`[LAPTOP] Thread subscribed=${turn1.subscribed}, uploaded=${turn1.artifactKey}`);

  // 3. Register a cloud standby machine, then reply from phone on CLOUD tier
  yield* postJson(`${hub}/api/machines/register`, {
    machineId: "cloud-reviewer",
    name: "Cloud Standby",
    tier: "cloud",
    tags: ["linux", "always-on"],
  });

  yield* Console.log(`\n[PHONE -> CLOUD] Laptop closed. Continuing review in thread "${threadId}"...`);
  const turn2 = yield* postJson<{
    reply: string;
    turnCount: number;
    dispatched?: { taskId: string; assignedMachine: string };
  }>(
    `${hub}/api/chat/slack/webhook`,
    {
      threadId,
      sender: "dev@phone",
      text: `/run @cloud-reviewer bun run typecheck`,
    },
    { "x-compute-tier": "cloud" },
  );
  yield* Console.log(`[CLOUD] Turn #${turn2.turnCount} dispatched=${turn2.dispatched?.taskId} -> @${turn2.dispatched?.assignedMachine}`);

  // 4. Download the laptop's real git snapshot from files-sdk on the cloud tier
  const artifact = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(
        `${hub}/api/threads/${encodeURIComponent(threadId)}/artifacts/git-context.md?platform=slack`,
        { headers: { "x-compute-tier": "cloud" } },
      );
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      return (await r.json()) as { key: string; size: number; text: string };
    },
    catch: (e) => new ReviewerError({ message: String(e) }),
  });

  const firstLines = artifact.text.split("\n").slice(0, 5).join("\n");
  yield* Console.log(`\n[CLOUD] Downloaded real laptop git artifact (${artifact.size} bytes):\n${firstLines}`);
});

program.pipe(Effect.provide(BunServices.layer), BunRuntime.runMain);

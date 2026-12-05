#!/usr/bin/env bun
/**
 * Example 1: Immortal Slack Thread with files-sdk Artifact Handoff
 *
 * Run against local dev (`bun run dev`) or a 3-node cluster (`bun run deploy:yes`):
 *   NOMADIC_HUB=http://localhost:8787 bun run examples/immortal-slack-thread.ts
 */

import { BunRuntime } from "@effect/platform-bun";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

class ExampleError extends Schema.TaggedError<ExampleError>()("ExampleError", {
  message: Schema.String,
}) {}

const postJson = Effect.fn("Example.postJson")(function* <T>(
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
    catch: (e) => new ExampleError({ message: String(e) }),
  });
  if (!res.ok) {
    const text = yield* Effect.promise(() => res.text());
    return yield* new ExampleError({ message: `HTTP ${res.status}: ${text}` });
  }
  return (yield* Effect.promise(() => res.json())) as T;
});

const program = Effect.gen(function* () {
  const hub = yield* Config.String("NOMADIC_HUB").pipe(Config.withDefault("http://localhost:8787"));
  const threadId = `demo-slack-${Date.now()}`;

  yield* Console.log(`1. Posting turn #1 to Slack thread "${threadId}" on laptop tier with files-sdk attachment...`);
  const turn1 = yield* postJson<{
    reply: string;
    subscribed: boolean;
    artifactKey: string;
  }>(
    `${hub}/api/chat/slack/webhook`,
    {
      threadId,
      sender: "alice@slack",
      text: "Check p99 latency in checkout and attach the trace",
      attachment: {
        name: "checkout-trace.txt",
        content: "p99=138ms route=/api/checkout captured=laptop",
        contentType: "text/plain",
      },
    },
    { "x-compute-tier": "laptop" },
  );
  yield* Console.log(`   Reply: ${turn1.reply}`);
  yield* Console.log(`   Subscribed: ${turn1.subscribed}, Artifact: ${turn1.artifactKey}`);

  yield* Console.log(`\n2. Continuing the same thread from phone on cloud tier...`);
  const turn2 = yield* postJson<{ reply: string; turnCount: number }>(
    `${hub}/api/chat/slack/webhook`,
    {
      threadId,
      sender: "alice@phone",
      text: "Looks good, prepare the patch.",
    },
    { "x-compute-tier": "cloud" },
  );
  yield* Console.log(`   Reply: ${turn2.reply} (turnCount=${turn2.turnCount})`);

  yield* Console.log(`\n3. Reading back the files-sdk artifact from the thread...`);
  const artifact = yield* Effect.tryPromise({
    try: async () => {
      const r = await fetch(`${hub}/api/threads/${encodeURIComponent(threadId)}/artifacts/checkout-trace.txt?platform=slack`);
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      return (await r.json()) as { key: string; text: string };
    },
    catch: (e) => new ExampleError({ message: String(e) }),
  });
  yield* Console.log(`   Downloaded ${artifact.key}: "${artifact.text}"`);
});

BunRuntime.runMain(program);

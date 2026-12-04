import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { AiError, LanguageModel } from "effect/ai";

export interface TierModelConfig {
  readonly tier: "laptop" | "cloud";
  readonly threadId: string;
  readonly platform: string;
  readonly leaderNode: string;
  readonly teleported: boolean;
  readonly turnCount: number;
  /** OpenAI-compatible endpoint for laptop tier (e.g. Ollama / LM Studio). */
  readonly localModelUrl?: string;
  readonly localModelName?: string;
  /** OpenAI-compatible endpoint for cloud tier (e.g. Gemini / OpenAI / OpenRouter). */
  readonly cloudModelUrl?: string;
  readonly cloudModelName?: string;
  readonly cloudApiKey?: string;
}

async function callOpenAiCompatible(
  endpoint: string,
  model: string,
  messages: Array<{ role: string; content: string }>,
  apiKey?: string,
): Promise<string> {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (apiKey) headers.authorization = `Bearer ${apiKey}`;

  const res = await fetch(endpoint, {
    method: "POST",
    headers,
    body: JSON.stringify({ model, messages, temperature: 0.2 }),
  });
  if (!res.ok) {
    throw new Error(`Model HTTP ${res.status}: ${await res.text()}`);
  }
  const data = (await res.json()) as {
    choices?: Array<{ message?: { content?: string } }>;
  };
  return data.choices?.[0]?.message?.content?.trim() ?? "";
}

/**
 * Native `effect/ai` `LanguageModel` Layer for Nomadic.
 *
 * Because it provides `LanguageModel.LanguageModel`, any `@effect/ai-*` provider
 * Layer (Anthropic, OpenAI, Google, Ollama) can replace this in 1 line.
 */
export const makeLanguageModelLayer = (cfg: TierModelConfig) =>
  Layer.effect(
    LanguageModel.LanguageModel,
    LanguageModel.make({
      generateText: (options) =>
        Effect.tryPromise({
          try: async () => {
            const messages = options.prompt.content.map((m) => ({
              role: m.role,
              content:
                typeof m.content === "string"
                  ? m.content
                  : m.content
                      .map((p) => ("text" in p && typeof p.text === "string" ? p.text : ""))
                      .join(""),
            }));

            let text: string;
            if (cfg.tier === "laptop" && cfg.localModelUrl) {
              text = await callOpenAiCompatible(
                cfg.localModelUrl,
                cfg.localModelName ?? "qwen3:8b",
                messages,
              );
            } else if (cfg.tier === "cloud" && cfg.cloudModelUrl && cfg.cloudApiKey) {
              text = await callOpenAiCompatible(
                cfg.cloudModelUrl,
                cfg.cloudModelName ?? "gemini-2.5-pro",
                messages,
                cfg.cloudApiKey,
              );
            } else {
              const lastUser = [...messages].reverse().find((m) => m.role === "user")?.content ?? "";
              const prefix = cfg.teleported
                ? `[${cfg.tier.toUpperCase()} ${cfg.leaderNode} · teleported]`
                : `[${cfg.tier.toUpperCase()} ${cfg.leaderNode}]`;
              text = `${prefix} ${cfg.teleported ? "Resumed" : "Handled"} ${cfg.platform} thread "${cfg.threadId}" (turn #${cfg.turnCount}): "${lastUser}"`;
            }

            return [
              { type: "text" as const, text },
              {
                type: "finish" as const,
                reason: "stop" as const,
                usage: {
                  inputTokens: { total: undefined, uncached: undefined, cacheRead: undefined, cacheWrite: undefined },
                  outputTokens: { total: undefined, text: undefined, reasoning: undefined },
                },
              },
            ];
          },
          catch: (cause) =>
            AiError.make({
              module: "Nomadic",
              method: "generateText",
              reason: new AiError.UnknownError({ description: String(cause) }),
            }),
        }),
      streamText: () => Stream.empty,
    }),
  );

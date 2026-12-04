import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

export class ModelError extends Data.TaggedError("ModelError")<{
  readonly tier: "laptop" | "cloud";
  readonly cause: unknown;
}> {}

export interface ChatTurn {
  readonly role: "system" | "user" | "assistant";
  readonly content: string;
}

export interface ModelReply {
  readonly text: string;
  readonly model: string;
  readonly provider: string;
}

export interface AgentModelService {
  readonly generate: (input: {
    readonly tier: "laptop" | "cloud";
    readonly threadId: string;
    readonly platform: string;
    readonly leaderNode: string;
    readonly teleported: boolean;
    readonly history: ReadonlyArray<ChatTurn>;
  }) => Effect.Effect<ModelReply, ModelError>;
}

export class AgentModel extends Context.Service<AgentModel, AgentModelService>()(
  "Nomadic/AgentModel",
) {}

export interface TierModelConfig {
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
  history: ReadonlyArray<ChatTurn>,
  apiKey?: string,
): Promise<string> {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (apiKey) headers.authorization = `Bearer ${apiKey}`;

  const res = await fetch(endpoint, {
    method: "POST",
    headers,
    body: JSON.stringify({
      model,
      messages: history,
      temperature: 0.2,
    }),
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
 * Tier-aware Effect Layer for Nomadic's agent brain:
 *  - On `laptop`: uses local OpenAI-compatible model (Ollama/MLX) when configured
 *  - On `cloud`:  uses frontier cloud model (Gemini/Claude/OpenAI) when configured
 *  - Fallback:    clean deterministic reply when no API keys are configured
 */
export const makeAgentModelLayer = (cfg: TierModelConfig) =>
  Layer.succeed(AgentModel, {
    generate: ({ tier, threadId, platform, leaderNode, teleported, history }) =>
      Effect.tryPromise({
        try: async () => {
          if (tier === "laptop" && cfg.localModelUrl) {
            const model = cfg.localModelName ?? "qwen3:8b";
            const text = await callOpenAiCompatible(cfg.localModelUrl, model, history);
            return { text, model, provider: "local-openai-compat" };
          }
          if (tier === "cloud" && cfg.cloudModelUrl && cfg.cloudApiKey) {
            const model = cfg.cloudModelName ?? "gemini-2.5-pro";
            const text = await callOpenAiCompatible(
              cfg.cloudModelUrl,
              model,
              history,
              cfg.cloudApiKey,
            );
            return { text, model, provider: "cloud-openai-compat" };
          }

          const lastUser = [...history].reverse().find((m) => m.role === "user")?.content ?? "";
          const turnCount = history.filter((m) => m.role === "user").length;
          const prefix = teleported
            ? `[${tier.toUpperCase()} ${leaderNode} · teleported]`
            : `[${tier.toUpperCase()} ${leaderNode}]`;
          return {
            text: `${prefix} ${teleported ? "Resumed" : "Handled"} ${platform} thread "${threadId}" (turn #${turnCount}): "${lastUser}"`,
            model: tier === "laptop" ? "local-default" : "cloud-default",
            provider: "deterministic-fallback",
          };
        },
        catch: (cause) => new ModelError({ tier, cause }),
      }),
  });

import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import { defaultClusterConfig, type WorkerdClusterConfig } from "./types.ts";

/**
 * Cloudflare target for Duragob:
 *
 * Provisions an R2 bucket with full conditional-write support (`If-None-Match`
 * and `If-Match`) that can back a self-hosted workerd cluster on ANY compute
 * provider (Hetzner, Fly, Bare Metal, K8s) with zero egress fees — OR serves
 * as the Cloudflare companion when deploying `worker/wrangler.jsonc` natively
 * to Cloudflare's global edge via `wrangler deploy`.
 */
export const deployCloudflareBacking = (
  config: Partial<WorkerdClusterConfig> = {},
) =>
  Effect.gen(function* () {
    const cfg = { ...defaultClusterConfig, ...config };

    const clusterKey = yield* Alchemy.Random("ClusterKey", { bytes: 32 });
    const r2Bucket = yield* Cloudflare.R2.Bucket("duragob-do-state");

    return {
      target: "cloudflare" as const,
      bucketName: r2Bucket.bucketName,
      workerdClusterBucket: r2Bucket.bucketName.pipe(
        (name) => `s3://${name}/${cfg.bucketPrefix}`,
      ),
      clusterKeyRef: clusterKey.text,
    };
  });

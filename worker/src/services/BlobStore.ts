import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { Files } from "files-sdk";
import { memory } from "files-sdk/memory";
import { r2 } from "files-sdk/r2";
import { s3Fetch } from "files-sdk/s3-fetch";

export class BlobStoreError extends Data.TaggedError("BlobStoreError")<{
  readonly op: string;
  readonly key: string;
  readonly cause: unknown;
}> {}

export interface BlobEntry {
  readonly key: string;
  readonly size: number;
  readonly contentType: string;
  readonly text: string;
}

export interface BlobStoreService {
  readonly put: (
    key: string,
    body: string | Uint8Array,
    contentType?: string,
  ) => Effect.Effect<{ key: string; size: number }, BlobStoreError>;
  readonly get: (key: string) => Effect.Effect<BlobEntry | null, BlobStoreError>;
  readonly list: (prefix: string) => Effect.Effect<string[], BlobStoreError>;
}

export class BlobStore extends Context.Service<BlobStore, BlobStoreService>()("Nomadic/BlobStore") {}

export interface BlobStoreConfig {
  /** Native Workers/workerd R2Bucket binding (replicated to cluster bucket automatically). */
  readonly r2Binding?: unknown;
  /** Optional external S3-compatible endpoint (R2, S3, GCS, Tigris) via files-sdk/s3-fetch. */
  readonly endpoint?: string;
  readonly bucket?: string;
  readonly region?: string;
  readonly accessKeyId?: string;
  readonly secretAccessKey?: string;
}

/**
 * Effect Layer backed by `files-sdk`.
 *
 * Priority:
 *  1. `files-sdk/r2` over `env.ARTIFACTS` (replicated across the entire workerd cluster
 *     via the shared RustFS / R2 / S3 / GCS cluster bucket with zero extra credentials!)
 *  2. `files-sdk/s3-fetch` for any external S3-compatible endpoint
 *  3. `files-sdk/memory` for zero-config unit tests
 */
export const makeBlobStoreLayer = (cfg: BlobStoreConfig) => {
  const client = cfg.r2Binding
    ? new Files({ adapter: r2({ binding: cfg.r2Binding as never }) })
    : cfg.endpoint && cfg.bucket && cfg.accessKeyId && cfg.secretAccessKey
      ? new Files({
          adapter: s3Fetch({
            endpoint: cfg.endpoint,
            bucket: cfg.bucket,
            region: cfg.region ?? "us-east-1",
            accessKeyId: cfg.accessKeyId,
            secretAccessKey: cfg.secretAccessKey,
            forcePathStyle: true,
          }),
        })
      : new Files({ adapter: memory() });

  return Layer.succeed(BlobStore, {
    put: (key, body, contentType = "text/plain; charset=utf-8") =>
      Effect.tryPromise({
        try: async () => {
          const result = await client.upload(key, body, { contentType });
          return { key: result.key, size: result.size };
        },
        catch: (cause) => new BlobStoreError({ op: "put", key, cause }),
      }),

    get: (key) =>
      Effect.tryPromise({
        try: async () => {
          const exists = await client.exists(key);
          if (!exists) return null;
          const file = await client.download(key);
          const text = await file.text();
          return {
            key,
            size: file.size,
            contentType: file.contentType ?? "application/octet-stream",
            text,
          };
        },
        catch: (cause) => new BlobStoreError({ op: "get", key, cause }),
      }),

    list: (prefix) =>
      Effect.tryPromise({
        try: async () => {
          const res = await client.list({ prefix });
          return res.items.map((f) => f.key);
        },
        catch: (cause) => new BlobStoreError({ op: "list", key: prefix, cause }),
      }),
  });
};

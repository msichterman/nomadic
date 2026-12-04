import { Files } from "files-sdk/effect";
import { memory } from "files-sdk/memory";
import { r2 } from "files-sdk/r2";
import { s3Fetch } from "files-sdk/s3-fetch";

export { Files };

export interface FilesLayerConfig {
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
 * Native `files-sdk/effect` Layer (`Files.layer`).
 *
 * Priority:
 *  1. `files-sdk/r2` over `env.ARTIFACTS` (replicated across the workerd cluster bucket)
 *  2. `files-sdk/s3-fetch` for any external S3-compatible endpoint
 *  3. `files-sdk/memory` for zero-config tests
 */
export const makeFilesLayer = (cfg: FilesLayerConfig) =>
  cfg.r2Binding
    ? Files.layer({ adapter: r2({ binding: cfg.r2Binding as never }) })
    : cfg.endpoint && cfg.bucket && cfg.accessKeyId && cfg.secretAccessKey
      ? Files.layer({
          adapter: s3Fetch({
            endpoint: cfg.endpoint,
            bucket: cfg.bucket,
            region: cfg.region ?? "us-east-1",
            accessKeyId: cfg.accessKeyId,
            secretAccessKey: cfg.secretAccessKey,
            forcePathStyle: true,
          }),
        })
      : Files.layer({ adapter: memory() });

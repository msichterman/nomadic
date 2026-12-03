import * as Alchemy from "alchemy";
import * as Neon from "@alchemy.run/neon";
import * as Effect from "effect/Effect";
import { defaultClusterConfig, type WorkerdClusterConfig } from "./types.ts";

/**
 * Neon Cloud target for Duragob:
 *
 * Provisions:
 *  - Neon Postgres (`Neon.Project`) for globally queryable agent transcripts,
 *    audit logs, and phone/email -> agent session mappings.
 *  - Branch-local S3-compatible object storage (`Neon.Bucket`) alongside the
 *    Postgres branch.
 *  - Stable `Alchemy.Random` 32-byte hex `WORKERD_CLUSTER_KEY`.
 */
export const deployNeonCloud = (config: Partial<WorkerdClusterConfig> = {}) =>
  Effect.gen(function* () {
    const cfg = { ...defaultClusterConfig, ...config };

    const clusterKey = yield* Alchemy.Random("ClusterKey", { bytes: 32 });
    const project = yield* Neon.Project("duragob");
    const bucket = yield* Neon.Bucket("duragob-state", { project });

    return {
      target: "neon" as const,
      projectId: project.projectId,
      defaultBranchId: project.defaultBranchId,
      databaseName: project.databaseName,
      bucketName: bucket.bucketName,
      bucketPrefix: cfg.bucketPrefix,
      clusterKeyRef: clusterKey.text,
    };
  });

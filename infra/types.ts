export type CloudTarget = "docker" | "kubernetes" | "aws" | "cloudflare" | "neon";

export interface WorkerdClusterConfig {
  /** Number of workerd cluster nodes to run. Default: 3 */
  nodeCount: number;
  /** Prefix inside the object store bucket isolating this cluster's DO state. */
  bucketPrefix: string;
  /** Path to the workerd project directory containing wrangler.jsonc + Dockerfile. */
  workerDir: string;
}

export const defaultClusterConfig: WorkerdClusterConfig = {
  nodeCount: 3,
  bucketPrefix: "duragob",
  workerDir: "./worker",
};

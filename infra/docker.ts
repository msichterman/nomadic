import * as Alchemy from "alchemy";
import * as Docker from "@alchemy.run/docker";
import * as Effect from "effect/Effect";
import { defaultClusterConfig, type WorkerdClusterConfig } from "./types.ts";

/**
 * Local multi-node workerd Durable Object cluster provisioned by Alchemy + Docker.
 *
 * Architecture:
 *  - Private RFC1918 Docker network (10.77.0.0/24) so workerd accepts node IPs
 *    for its unencrypted port-7000 cluster mesh.
 *  - RustFS (S3-compatible object store with full If-None-Match / If-Match
 *    conditional write support) at 10.77.0.10:9000.
 *  - One-shot bucket initializer creating `s3://cluster`.
 *  - N workerd nodes (10.77.0.11..1N) sharing `s3://cluster/<prefix>` and a
 *    stable 32-byte hex `WORKERD_CLUSTER_KEY` managed by `Alchemy.Random`.
 */
export const deployDockerCluster = (
  config: Partial<WorkerdClusterConfig> = {},
) =>
  Effect.gen(function* () {
    const cfg = { ...defaultClusterConfig, ...config };

    // Stable secrets persisted in Alchemy state across redeploys.
    const clusterKey = yield* Alchemy.Random("ClusterKey", { bytes: 32 });
    const s3AccessKey = yield* Alchemy.Random("S3AccessKey", { bytes: 12 });
    const s3SecretKey = yield* Alchemy.Random("S3SecretKey", { bytes: 24 });

    // Private network with fixed subnet so each workerd node has a deterministic
    // RFC1918 IP for `--cluster-advertise`.
    const network = yield* Docker.Network("nomadic-net", {
      ipam: {
        config: [{ subnet: "10.77.0.0/24", gateway: "10.77.0.1" }],
      },
    });

    // S3-compatible object store (RustFS) backing workerd leases, leader records,
    // SQLite WAL frames, and snapshots.
    const rustfsData = yield* Docker.Volume("rustfs-data");

    const rustfs = yield* Docker.Container("rustfs", {
      image: "docker.io/rustfs/rustfs:1.0.6",
      environment: {
        RUSTFS_ACCESS_KEY: s3AccessKey.text,
        RUSTFS_SECRET_KEY: s3SecretKey.text,
        RUSTFS_OBS_LOG_DIRECTORY: "",
        RUSTFS_CONSOLE_ENABLE: "false",
        RUSTFS_CHECK_UPDATE: "false",
      },
      networks: [
        {
          name: network.name,
          aliases: ["rustfs"],
          ipv4Address: "10.77.0.10",
        },
      ],
      ports: [{ external: 19000, internal: 9000 }],
      volumes: [{ hostPath: rustfsData.name, containerPath: "/data" }],
      restart: "unless-stopped",
      start: true,
    });

    // Create the `cluster` bucket in RustFS using AWS SigV4 (idempotent).
    const bucketInit = yield* Docker.Container("rustfs-bucket-init", {
      image: "docker.io/curlimages/curl:8.23.0",
      entrypoint: "/bin/sh",
      command: [
        "-c",
        'curl --fail --silent --show-error --retry 30 --retry-delay 1 --retry-all-errors --aws-sigv4 "aws:amz:us-east-1:s3" --user "$ACCESS_KEY:$SECRET_KEY" -X PUT http://rustfs:9000/cluster || true',
      ],
      environment: {
        ACCESS_KEY: s3AccessKey.text,
        SECRET_KEY: s3SecretKey.text,
        RUSTFS_CONTAINER: rustfs.name,
      },
      networks: [{ name: network.name }],
      restart: "no",
      start: true,
    });

    // Build the cloud-agnostic workerd image containing wrangler.jsonc + dist/worker.js.
    const workerImage = yield* Docker.Image("nomadic-worker", {
      name: "nomadic-worker",
      tag: "latest",
      build: {
        context: cfg.workerDir,
        dockerfile: "Dockerfile",
      },
    });

    // Launch N workerd cluster nodes on the private network.
    const nodes: Array<{
      id: string;
      containerName: unknown;
      privateIp: string;
      httpUrl: string;
      readyUrl: string;
    }> = [];

    for (let i = 1; i <= cfg.nodeCount; i++) {
      const privateIp = `10.77.0.${10 + i}`;
      const httpPort = 8780 + i;
      const clusterPort = 17000 + i;

      const nodeData = yield* Docker.Volume(`workerd-data-${i}`);

      const node = yield* Docker.Container(`workerd-${i}`, {
        image: workerImage,
        command: [
          "--experimental",
          "--data-dir=/data",
          "--cluster-addr=0.0.0.0:7000",
          `--cluster-advertise=${privateIp}:7000`,
        ],
        environment: {
          AWS_ENDPOINT_URL: "http://rustfs:9000",
          AWS_REGION: "us-east-1",
          AWS_ACCESS_KEY_ID: s3AccessKey.text,
          AWS_SECRET_ACCESS_KEY: s3SecretKey.text,
          WORKERD_CLUSTER_BUCKET: `s3://cluster/${cfg.bucketPrefix}`,
          WORKERD_CLUSTER_KEY: clusterKey.text,
          WORKERD_CLUSTER_STOP_TIMEOUT_MS: "5000",
          NODE_ROLE: i === 1 ? "laptop" : "cloud",
          // Reference rustfs + bucketInit so Alchemy creates them first.
          NOMADIC_STORAGE_CONTAINER: rustfs.name,
          NOMADIC_BUCKET_INIT: bucketInit.name,
        },
        networks: [
          {
            name: network.name,
            aliases: [`workerd-${i}`],
            ipv4Address: privateIp,
          },
        ],
        ports: [
          { external: httpPort, internal: 8787 },
          { external: clusterPort, internal: 7000 },
        ],
        volumes: [{ hostPath: nodeData.name, containerPath: "/data" }],
        // workerd requires a supervisor that restarts fenced nodes.
        restart: "unless-stopped",
        stopTimeout: "15 seconds",
        start: true,
      });

      nodes.push({
        id: `workerd-${i}`,
        containerName: node.name,
        privateIp,
        httpUrl: `http://localhost:${httpPort}`,
        readyUrl: `http://localhost:${clusterPort}/ready`,
      });
    }

    return {
      target: "docker" as const,
      bucket: `s3://cluster/${cfg.bucketPrefix}`,
      s3Endpoint: "http://localhost:19000",
      network: network.name,
      nodes,
    };
  });

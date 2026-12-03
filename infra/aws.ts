import * as Alchemy from "alchemy";
import * as AWS from "@alchemy.run/aws";
import * as Effect from "effect/Effect";
import { defaultClusterConfig, type WorkerdClusterConfig } from "./types.ts";

/**
 * AWS storage & cluster configuration for running workerd Durable Objects
 * inside your own AWS account (EKS, ECS/Fargate, or EC2 private VPC).
 *
 * Amazon S3 natively supports all four workerd cluster guarantees:
 *  - Conditional create (`If-None-Match: *`)
 *  - Conditional overwrite (`If-Match`)
 *  - Strong read-after-write consistency
 *  - Strong list-after-write consistency
 */
export const deployAwsClusterFoundation = (
  config: Partial<WorkerdClusterConfig> = {},
) =>
  Effect.gen(function* () {
    const cfg = { ...defaultClusterConfig, ...config };

    const clusterKey = yield* Alchemy.Random("ClusterKey", { bytes: 32 });
    const stateBucket = yield* AWS.S3.Bucket("nomadic-do-state", {
      forceDestroy: true,
    });

    return {
      target: "aws" as const,
      bucketName: stateBucket.bucketName,
      workerdClusterBucket: stateBucket.bucketName.pipe(
        (name) => `s3://${name}/${cfg.bucketPrefix}`,
      ),
      clusterKeyRef: clusterKey.text,
      nodeArgs: [
        "--experimental",
        "--data-dir=/data",
        "--cluster-addr=0.0.0.0:7000",
        "--cluster-advertise=<VPC_PRIVATE_IP>:7000",
      ],
    };
  });

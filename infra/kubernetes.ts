import * as Alchemy from "alchemy";
import * as Kubernetes from "@alchemy.run/kubernetes";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import { defaultClusterConfig, type WorkerdClusterConfig } from "./types.ts";

/**
 * Cloud-agnostic Kubernetes deployment of a workerd Durable Object cluster.
 *
 * Works on EKS (with S3), GKE (with GCS `gs://...`), AKS, k3s, or local Kind.
 * Uses Pod IPs for `--cluster-addr=$(POD_IP):7000`, isolates port 7000 with a
 * NetworkPolicy, and configures readiness probes against `:7000/ready`.
 */
export const deployKubernetesCluster = (
  config: Partial<WorkerdClusterConfig> = {},
) =>
  Effect.gen(function* () {
    const cfg = { ...defaultClusterConfig, ...config };

    const cluster = Kubernetes.KubeConfig();
    const clusterKey = yield* Alchemy.Random("ClusterKey", { bytes: 32 });
    const namespaceName = yield* Config.String("K8S_NAMESPACE").pipe(
      Config.withDefault("duragob"),
    );
    const imageRef = yield* Config.String("WORKERD_IMAGE").pipe(
      Config.withDefault("ghcr.io/msichterman/durable-agnostic-object:latest"),
    );
    const bucketUrl = yield* Config.String("WORKERD_CLUSTER_BUCKET").pipe(
      Config.withDefault(`s3://duragob-cluster/${cfg.bucketPrefix}`),
    );
    const awsEndpointUrl = yield* Config.String("AWS_ENDPOINT_URL").pipe(
      Config.withDefault(""),
    );

    const ns = yield* Kubernetes.Manifest("namespace", {
      cluster,
      manifest: {
        apiVersion: "v1",
        kind: "Namespace",
        metadata: { name: namespaceName },
      },
    });

    const clusterSecret = yield* Kubernetes.Manifest("cluster-secret", {
      cluster,
      manifest: {
        apiVersion: "v1",
        kind: "Secret",
        metadata: {
          name: "workerd-cluster",
          namespace: namespaceName,
        },
        type: "Opaque",
        stringData: {
          key: clusterKey.text as unknown as string,
        },
      },
    });

    const envList: Array<Record<string, unknown>> = [
      {
        name: "POD_IP",
        valueFrom: { fieldRef: { fieldPath: "status.podIP" } },
      },
      { name: "WORKERD_CLUSTER_KEY_FILE", value: "/etc/workerd-cluster/key" },
      { name: "WORKERD_CLUSTER_BUCKET", value: bucketUrl },
      { name: "WORKERD_SHUTDOWN_DELAY_MS", value: "20000" },
      { name: "WORKERD_CLUSTER_STOP_TIMEOUT_MS", value: "8000" },
    ];
    if (awsEndpointUrl) {
      envList.push({ name: "AWS_ENDPOINT_URL", value: awsEndpointUrl });
    }

    const deployment = yield* Kubernetes.Manifest("workerd-deployment", {
      cluster,
      manifest: {
        apiVersion: "apps/v1",
        kind: "Deployment",
        metadata: {
          name: "duragob-workerd",
          namespace: namespaceName,
        },
        spec: {
          replicas: cfg.nodeCount,
          minReadySeconds: 10,
          strategy: {
            type: "RollingUpdate",
            rollingUpdate: { maxSurge: 1, maxUnavailable: 0 },
          },
          selector: { matchLabels: { app: "duragob-workerd" } },
          template: {
            metadata: { labels: { app: "duragob-workerd" } },
            spec: {
              terminationGracePeriodSeconds: 40,
              securityContext: {
                runAsNonRoot: true,
                runAsUser: 65532,
                runAsGroup: 65532,
                fsGroup: 65532,
              },
              containers: [
                {
                  name: "workerd",
                  image: imageRef,
                  args: [
                    "--experimental",
                    "--cluster-addr=$(POD_IP):7000",
                    "--data-dir=/data",
                  ],
                  ports: [
                    { name: "http", containerPort: 8787 },
                    { name: "cluster", containerPort: 7000 },
                  ],
                  env: envList,
                  readinessProbe: {
                    httpGet: { path: "/ready", port: "cluster" },
                    periodSeconds: 2,
                  },
                  volumeMounts: [
                    { name: "data", mountPath: "/data" },
                    {
                      name: "cluster-key",
                      mountPath: "/etc/workerd-cluster",
                      readOnly: true,
                    },
                  ],
                },
              ],
              volumes: [
                { name: "data", emptyDir: {} },
                {
                  name: "cluster-key",
                  secret: { secretName: "workerd-cluster" },
                },
              ],
            },
          },
        },
      },
    });

    const service = yield* Kubernetes.Manifest("workerd-service", {
      cluster,
      manifest: {
        apiVersion: "v1",
        kind: "Service",
        metadata: {
          name: "duragob-workerd",
          namespace: namespaceName,
        },
        spec: {
          selector: { app: "duragob-workerd" },
          ports: [{ name: "http", port: 80, targetPort: 8787 }],
        },
      },
    });

    const netpol = yield* Kubernetes.Manifest("workerd-netpol", {
      cluster,
      manifest: {
        apiVersion: "networking.k8s.io/v1",
        kind: "NetworkPolicy",
        metadata: {
          name: "duragob-cluster-port",
          namespace: namespaceName,
        },
        spec: {
          podSelector: { matchLabels: { app: "duragob-workerd" } },
          policyTypes: ["Ingress"],
          ingress: [
            { ports: [{ port: 8787 }] },
            {
              from: [{ podSelector: { matchLabels: { app: "duragob-workerd" } } }],
              ports: [{ port: 7000 }],
            },
          ],
        },
      },
    });

    return {
      target: "kubernetes" as const,
      namespace: ns.name,
      secret: clusterSecret.name,
      deployment: deployment.name,
      service: service.name,
      networkPolicy: netpol.name,
      bucket: bucketUrl,
    };
  });

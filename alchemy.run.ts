import * as Alchemy from "alchemy";
import * as AWS from "@alchemy.run/aws";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Docker from "@alchemy.run/docker";
import * as Kubernetes from "@alchemy.run/kubernetes";
import * as Layer from "effect/Layer";
import { deployAwsClusterFoundation } from "./infra/aws.ts";
import { deployCloudflareBacking } from "./infra/cloudflare.ts";
import { deployDockerCluster } from "./infra/docker.ts";
import { deployKubernetesCluster } from "./infra/kubernetes.ts";
import type { CloudTarget } from "./infra/types.ts";

const target = (process.env.TARGET ?? "docker") as CloudTarget;
const nodeCount = Number(process.env.NODE_COUNT ?? "3");

function createStack() {
  switch (target) {
    case "kubernetes":
      return Alchemy.Stack(
        "Nomadic",
        {
          providers: Layer.mergeAll(
            Kubernetes.providers(),
            Alchemy.RandomProvider(),
          ),
          state: Alchemy.localState(),
        },
        deployKubernetesCluster({ nodeCount }),
      );
    case "aws":
      return Alchemy.Stack(
        "Nomadic",
        {
          providers: Layer.mergeAll(AWS.providers(), Alchemy.RandomProvider()),
          state: Alchemy.localState(),
        },
        deployAwsClusterFoundation({ nodeCount }),
      );
    case "cloudflare":
      return Alchemy.Stack(
        "Nomadic",
        {
          providers: Layer.mergeAll(
            Cloudflare.providers(),
            Alchemy.RandomProvider(),
          ),
          state: Alchemy.localState(),
        },
        deployCloudflareBacking({ nodeCount }),
      );
    case "docker":
    default:
      return Alchemy.Stack(
        "Nomadic",
        {
          providers: Layer.mergeAll(
            Docker.providers(),
            Alchemy.RandomProvider(),
          ),
          state: Alchemy.localState(),
        },
        deployDockerCluster({ nodeCount }),
      );
  }
}

export default createStack();

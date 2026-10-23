# Whispers router deployment

This independent Pulumi project declares the router and owns namespace `whispers` on Kubernetes context `pantheon`.
Its stack is `prod`; it uses the operator's current Pulumi backend and account.
It never builds or publishes images.

## Configuration

`Pulumi.prod.yaml` supplies `kubernetes:context: pantheon`, `whispers:namespace: whispers`, an immutable image digest, and explicit CPU/RAM budgets.
The program rejects other contexts and namespaces.
Before manual deployment, review these required string keys through the operator's normal Pulumi configuration process:

| Key | Accepted value |
| --- | --- |
| `whispers:image` | `cr.holdenitdown.net/rfhold/whispers@sha256:<64 lowercase hex digits>` |
| `whispers:cpuRequest` | Positive cores, up to three decimal places, or integer millicores such as `100m` |
| `whispers:cpuLimit` | Same CPU syntax; at least the request |
| `whispers:memoryRequest` | Positive integer bytes or integer `k`, `M`, `G`, `T`, `P`, `E`, `Ki`, `Mi`, `Gi`, `Ti`, `Pi`, `Ei` units |
| `whispers:memoryLimit` | Same memory syntax; at least the request |

The program and project schema supply no image or CPU/RAM budget defaults; the prod stack records explicit deployment choices.
The quantity examples describe syntax, not capacity recommendations.
Choose budgets from workload measurements and host capacity before deployment.
The memory validator intentionally rejects fractional quantities and exponent notation.

## Ownership and prerequisites

This project is the sole namespace owner and sets `retainOnDelete: true`.
The model projects only reference namespace `whispers`; they never declare it.
Before any apply, confirm namespace ownership through the approved infrastructure process.
If the namespace already exists, stop until the owner approves an explicit ownership transfer or import.
This program performs no adoption, import, namespace lookup, or StackReference.
Namespace retention also means a later recreation requires an explicit ownership decision.

The target requires node `mars`, the shared `ingress/default-gateway`, compatible Gateway API CRDs, and network-policy enforcement.
The gateway must accept `whispers.holdenitdown.net` through its current TLS listener.
This project creates no gateway, certificate, external authentication, or public LoadBalancer.
The router tolerates `workload-type=gpu-inference:NoSchedule`, but uses the ordinary runtime without GPU access or NVIDIA environment variables.

## Resources and model contract

| Kubernetes resource | Name | Scope |
| --- | --- | --- |
| Namespace | `whispers` | Retained; this project alone owns it |
| Deployment | `whispers` | One replica on `mars` |
| ConfigMap | `whispers-config` | Read-only `/etc/whispers/config.yaml` |
| ClusterIP Service | `whispers` | TCP `50051`, native gRPC with `kubernetes.io/h2c` |
| HTTPRoute | `whispers` | `whispers.holdenitdown.net`, `/`, request timeout `0s` |
| NetworkPolicy | `whispers-network` | Router ingress and egress |

Router pod selectors use `app.kubernetes.io/name=whispers` and `app.kubernetes.io/part-of=whispers`.
Each model project must supply a same-namespace Service and pod labels:

| Service | Port | Required pod labels | Router model selector |
| --- | --- | --- | --- |
| `kyutai-stt` | TCP `50051` | `app.kubernetes.io/name=kyutai-stt`, `app.kubernetes.io/part-of=whispers` | `kyutai-stt-2.6b-en` |
| `kyutai-tts` | TCP `50051` | `app.kubernetes.io/name=kyutai-tts`, `app.kubernetes.io/part-of=whispers` | `kyutai-tts-1.6b-en-fr` |

Model ingress policies must permit the router labels on TCP `50051`.
Router ingress permits only namespace `ingress` on TCP `50051`.
Router egress permits these model labels in the same namespace, namespace `kube-system` DNS on UDP/TCP `53`, and destination-unrestricted TCP `4318`.
The DNS rule follows the sibling projects' namespace-scoped convention.

The router binds `0.0.0.0:50051` and mounts no model artifacts.
Exec probes use `whispers-server health --endpoint http://127.0.0.1:50051`, whose source imposes a three-second timeout.
Probe timeouts allow five seconds.
Readiness confirms router initialization, not model health or inference capacity.
Health and reflection share the routed gRPC listener without additional application authentication.
The pod uses UID/GID `65532`, a read-only root filesystem, and a bounded `64Mi` writable `/tmp` volume.
`TOKIO_WORKER_THREADS=2` bounds Tokio workers on the Altra host.
The termination grace period is 30 seconds; application shutdown has a ten-second budget.
The serve Deployment exports OTLP traces, metrics, and logs to `https://telemetry.holdenitdown.net:4318` through `http/protobuf`.
Its service name is `whispers`; the validated stack name supplies the deployment environment (`prod` for production).
The downward API supplies namespace, pod name, and pod UID.
The [telemetry contract](../../../docs/telemetry.md) defines identity, privacy, and the TCP4318 destination-selector limitation.
No stack image or resource-budget default changes.

## Local checks

From this directory, run:

```sh
bun install --frozen-lockfile
bun run build
bun test
git diff --check -- .
```

These checks use Pulumi mocks, not the Pulumi CLI or a cluster.
They do not establish live gateway attachment, image compatibility, host capacity, backend readiness, or successful inference.

# Manual deployment

This guide describes operator-controlled deployment to `pantheon`, with three independent Pulumi projects and no CI workflow.
Commands below publish images and change cluster resources only when an operator explicitly runs them.
Local builds and mock tests do not establish live GPU readiness, artifact availability, or cluster security.

**The `expresso-happy` voice uses CC BY-NC 4.0: non-commercial use only.**
The STT and TTS models use CC BY 4.0.
Review [STT provenance](../services/kyutai-stt/PROVENANCE.md) and [TTS artifact licenses](../services/kyutai-tts/README.md#artifacts-and-licenses) before deployment or redistribution.

## Sources and ownership

| Project | Authority |
| --- | --- |
| [whispers](../infra/pulumi/whispers/index.ts) | Sole namespace owner, router, configuration, Service, HTTPRoute, and router NetworkPolicy |
| [kyutai-stt](../infra/pulumi/kyutai-stt/index.ts) | STT static PV/PVC, configuration, policies, and either a preparation Job or a Deployment |
| [kyutai-tts](../infra/pulumi/kyutai-tts/index.ts) | TTS static PV/PVC, configuration, policies, and either a preparation Job or a Deployment |

Each project uses stack `prod`, Kubernetes context `pantheon`, and namespace `whispers`.
The router owns namespace logical name `whispers-namespace` with `retainOnDelete: true`.
Model projects reference that namespace through `Namespace.get`; they do not create it.
No cross-project StackReference coordinates deployment order.
Deploy the router project before either model project.

The projects create fixed Kubernetes names.
If a namespace, PV, PVC, or workload already exists outside the selected stack, stop before an update.
Inspect its owner and Pulumi state before any deliberate import or migration.
Do not silently adopt resources or create another namespace owner.
Imports require a separate ownership decision; this guide supplies no automatic import procedure.

## Operator preflight

Complete these checks manually before deployment; source configuration does not prove any live prerequisite.

- Confirm the current Pulumi backend and account with `pulumi whoami -v`.
- Confirm the intended `prod` stack in each project through `pulumi stack ls`.
- Confirm cluster identity, credentials, and permissions for kubeconfig context `pantheon`.
- Confirm that `mars` uses Linux ARM64/SBSA on the Ampere Altra M128.
- Confirm that its RTX A6000 has 48 GB VRAM and Ampere compute capability 8.6, not Ada.
- Confirm a native NVIDIA SBSA driver version of at least `570.124.06` for CUDA 12.8.1.
- Confirm NVIDIA Container Toolkit and the `nvidia` RuntimeClass handler on Mars.
- Confirm node labels `kubernetes.io/hostname=mars` and `rholden.dev/gpu=cuda`.
- Confirm the `workload-type=gpu-inference:NoSchedule` taint and policy compatibility.
- Confirm the node's NFS client support and access to `mars.holdenitdown.net:/export/models`.
- Confirm registry push permission for the operator and pull permission for the node runtime.
- Confirm DNS resolution for the registry, NFS server, model download hosts, and `whispers.holdenitdown.net`.
- Confirm Gateway API support, the `ingress/default-gateway` listener, namespace attachment rules, HTTP/2 support, and its TLS certificate.
- Confirm CNI NetworkPolicy enforcement and the actual DNS namespace/labels.
- Establish access controls before the router HTTPRoute becomes reachable; the application supplies no authentication.
- Reserve explicit host CPU, RAM, NFS capacity, and shared VRAM headroom from workload measurements.
- Confirm that preparation and inference budgets fit other Mars workloads.

All pods select Mars and tolerate its GPU taint.
The router uses the ordinary runtime; model pods also require `rholden.dev/gpu=cuda` and `runtimeClassName: nvidia`.
Model pods set `NVIDIA_VISIBLE_DEVICES=all`, `NVIDIA_DRIVER_CAPABILITIES=compute,utility`, and explicit `device = "cuda:0"`.
They deliberately omit both `nvidia.com/gpu` requests and limits to share the GPU.
This configuration provides no device-plugin reservation, exclusivity, or VRAM isolation.
Neither model falls back to CPU.
All three projects set `TOKIO_WORKER_THREADS=2` to avoid excessive async worker counts on the 128-core host.

Combined GPU startup, VRAM capacity, latency, throughput, and audio quality require checks on the target host.
Image builds and CPU RSS do not establish those properties.
Read the [GPU requirements](../README.md#gpu-host-requirements) before any GPU execution.

## Telemetry deployment checks

The [telemetry contract](telemetry.md) owns signal configuration, privacy limits, network-policy limitations, and the approved post-deployment smoke procedure.
All three serve Deployments export traces, metrics, and logs to `https://telemetry.holdenitdown.net:4318` through `http/protobuf`.
Each uses fixed namespace identity `whispers` and its unique service name.
The validated stack name supplies `deployment.environment.name`; stack `prod` emits `prod` without another stack configuration key.
The downward API supplies `K8S_NAMESPACE`, `K8S_POD_NAME`, and `K8S_POD_UID`.
Artifact preparation Jobs receive no exporter configuration; all phase and artifact-verification gates remain necessary.

Before an approved update:

- Confirm that each immutable image includes the shared telemetry implementation.
- Confirm collector DNS and TLS trust from each service's network path.
- Review the serve policy's destination-unrestricted TCP4318 egress and cluster DNS rule.
- Confirm that policy enforcement and load-balancer translation permit the actual collector path.
- Preserve preparation-only HTTPS egress, resource budgets, security contexts, and artifact gates.

The public collector hostname does not prove a Kubernetes namespace or pod selector.
Native NetworkPolicy cannot match an FQDN; the telemetry exception opens only TCP4318, not TCP443 or TCP4040.
A source check does not prove live ingestion or Grafana trace-to-log links.
After deployment, request separate approval for the content-safe Kuri-to-Whispers Tempo/Loki smoke in the telemetry contract.
Do not substitute deterministic fixture results for that live check.

## Publish immutable ARM64 images

Run publication commands only after approval for the registry destination.
Use Docker Buildx with an ARM64 builder and registry credentials.
From the repository root, supply an operator-chosen release tag:

```bash
: "${RELEASE_TAG:?Set a unique release tag}"
docker buildx build --platform linux/arm64 --target runtime \
  --tag "cr.holdenitdown.net/rfhold/whispers:$RELEASE_TAG" --push .
docker buildx build --platform linux/arm64 \
  -f docker/kyutai-stt/Dockerfile.cuda \
  --tag "cr.holdenitdown.net/rfhold/kyutai-stt:$RELEASE_TAG" --push .
docker buildx build --platform linux/arm64 \
  -f docker/kyutai-tts/Dockerfile.cuda \
  --tag "cr.holdenitdown.net/rfhold/kyutai-tts:$RELEASE_TAG" --push .
for image in whispers kyutai-stt kyutai-tts; do
  docker buildx imagetools inspect "cr.holdenitdown.net/rfhold/$image:$RELEASE_TAG"
done
```

Capture each registry manifest digest from the inspection output, not a local image ID or configuration digest.
For a manifest index, confirm that its selected image supports `linux/arm64`.
Set `ROUTER_IMAGE`, `STT_IMAGE`, and `TTS_IMAGE` to the corresponding immutable references.
Each reference must match `cr.holdenitdown.net/rfhold/NAME@sha256:` plus exactly 64 lowercase hexadecimal digits.
Valid names are `whispers`, `kyutai-stt`, and `kyutai-tts`, respectively.
Pulumi validates these repository-specific references; it never builds or publishes images.
Keep prior immutable references for rollback.

## Select stacks and configure the router

Use the current approved Pulumi backend/account; this guide does not choose an organization or backend URL.
Install each project's frozen Bun dependencies through the [contributor commands](../CONTRIBUTING.md#validate).
Use the Pulumi CLI with its Node.js/Bun prerequisites available.

From the repository root, inspect each project's stack list:

```bash
for project in whispers kyutai-stt kyutai-tts; do
  (cd "infra/pulumi/$project" && pulumi stack ls)
done
```

For each project, select its approved `prod` stack with `pulumi stack select prod` from that project's directory.
If the stack does not exist, confirm its account/backend destination before `pulumi stack init prod`.
Do not select another project's similarly named stack.
The committed `Pulumi.prod.yaml` files set context `pantheon` and namespace `whispers`.
The policies reject other values; inspect the effective configuration before every update.

Supply explicit router budgets; the project provides no resource defaults:

```bash
(
  set -eu
  cd infra/pulumi/whispers
  pulumi config set kubernetes:context pantheon --stack prod
  pulumi config set namespace whispers --stack prod
  pulumi config set image "${ROUTER_IMAGE:?Set the router registry digest reference}" --stack prod
  pulumi config set cpuRequest "${ROUTER_CPU_REQUEST:?Set the router CPU request}" --stack prod
  pulumi config set cpuLimit "${ROUTER_CPU_LIMIT:?Set the router CPU limit}" --stack prod
  pulumi config set memoryRequest "${ROUTER_MEMORY_REQUEST:?Set the router memory request}" --stack prod
  pulumi config set memoryLimit "${ROUTER_MEMORY_LIMIT:?Set the router memory limit}" --stack prod
  pulumi config --stack prod
)
```

CPU quantities accept positive cores with at most three decimal places, or integer millicores.
Memory and storage accept positive integer bytes or integer SI/binary units.
Every request must remain at or below its corresponding limit.

Preview the router update:

```bash
(cd infra/pulumi/whispers && pulumi preview --stack prod --diff)
```

Review namespace ownership, immutable image, budgets, Mars placement, and route exposure.
After approval of that exact preview, apply it:

```bash
(cd infra/pulumi/whispers && pulumi up --stack prod)
```

Stop if the update proposes unexpected replacement, adoption, deletion, or a different cluster.
Repeat preview after any configuration, source, or state change before another `up`.
Router readiness does not depend on backend readiness; model calls fail until the model services become ready.

## Configure each model for preparation

Repeat this section separately for `kyutai-stt`, then `kyutai-tts`.
Set `MODEL` to the selected project and `MODEL_IMAGE` to its corresponding `STT_IMAGE` or `TTS_IMAGE` reference.
Choose that model's budgets, storage capacity, and a new immutable `ARTIFACT_SET`.
Do not accidentally reuse the other model's shell values.

| Required key | Meaning |
| --- | --- |
| `image` | Model-specific registry digest reference |
| `phase` | Explicit `prepare` or `serve` |
| `artifactSet` | One lowercase component matching `[a-z0-9][a-z0-9-]{0,39}` |
| `storage` | Static PV/PVC capacity; not an NFS quota or a VRAM reservation |
| `serveCpuRequest`, `serveCpuLimit` | Explicit inference CPU budget |
| `serveMemoryRequest`, `serveMemoryLimit` | Explicit inference RAM budget |
| `prepareCpuRequest`, `prepareCpuLimit` | Explicit preparation CPU budget |
| `prepareMemoryRequest`, `prepareMemoryLimit` | Explicit preparation RAM budget |
| `artifactsVerified` | Literal string `true`, required only for `serve` after operator verification |

Both complete resource budgets remain mandatory in both phases.
The [STT policy](../infra/pulumi/kyutai-stt/policy.ts) and [TTS policy](../infra/pulumi/kyutai-tts/policy.ts) define the accepted values.

```bash
(
  set -eu
  case "${MODEL:?Choose kyutai-stt or kyutai-tts}" in
    kyutai-stt|kyutai-tts) ;;
    *) exit 1 ;;
  esac
  cd "infra/pulumi/$MODEL"
  pulumi config set kubernetes:context pantheon --stack prod
  pulumi config set namespace whispers --stack prod
  pulumi config set image "${MODEL_IMAGE:?Set the selected model registry digest reference}" --stack prod
  pulumi config set artifactSet "${ARTIFACT_SET:?Choose the selected model artifact set}" --stack prod
  pulumi config set storage "${STORAGE:?Set the selected model PVC capacity}" --stack prod
  pulumi config set serveCpuRequest "${SERVE_CPU_REQUEST:?Set inference CPU request}" --stack prod
  pulumi config set serveCpuLimit "${SERVE_CPU_LIMIT:?Set inference CPU limit}" --stack prod
  pulumi config set serveMemoryRequest "${SERVE_MEMORY_REQUEST:?Set inference memory request}" --stack prod
  pulumi config set serveMemoryLimit "${SERVE_MEMORY_LIMIT:?Set inference memory limit}" --stack prod
  pulumi config set prepareCpuRequest "${PREPARE_CPU_REQUEST:?Set preparation CPU request}" --stack prod
  pulumi config set prepareCpuLimit "${PREPARE_CPU_LIMIT:?Set preparation CPU limit}" --stack prod
  pulumi config set prepareMemoryRequest "${PREPARE_MEMORY_REQUEST:?Set preparation memory request}" --stack prod
  pulumi config set prepareMemoryLimit "${PREPARE_MEMORY_LIMIT:?Set preparation memory limit}" --stack prod
  pulumi config set phase prepare --stack prod
  pulumi config --stack prod
)
```

If this stack currently serves traffic, a switch to `prepare` deletes its Deployment and causes downtime.
The project creates only a Job in `prepare`, or only a Deployment in `serve`.
Its Service, configuration, storage, and policies exist in both phases.
This workflow does not provide blue/green preparation beside an active Deployment.

## Storage and artifact safety

Each model owns a distinct static `ReadWriteMany` PV/PVC pair with explicit bindings and `storageClassName: ""`.
The names are `kyutai-stt-models-pv` / `kyutai-stt-models` and `kyutai-tts-models-pv` / `kyutai-tts-models`.
Both PVs reference the same NFS export, `mars.holdenitdown.net:/export/models`.
Both use reclaim policy `Retain`; Pulumi also sets `retainOnDelete` on each PV and PVC.
Their capacity fields neither partition the export nor enforce separate NFS quotas.

Before preparation, verify UID/GID `65532` permissions on the export and selected parent directories.
Check NFS root-squash behavior, free space, inode capacity, hash reads, and same-filesystem atomic rename behavior.
Do not assume `fsGroup` fixes server-side NFS ownership.
Preparation mounts the whole export writable at `/export`; trust these Jobs and their images accordingly.
Normal service mounts only its selected artifact subdirectory, read-only at `/models`.

Final paths relative to `/export/models` are:

| Model | Immutable path |
| --- | --- |
| STT | `kyutai-stt/8d380a4d647cd8f67b22e58f50424c8bf04c182b/<artifactSet>` |
| TTS | `kyutai-tts/f65439609986c392cb12df63938abcc550c3fb15-323332d33f997de8394f24a193e1a76df720e01a/<artifactSet>` |

The [STT](../infra/pulumi/kyutai-stt/preparation.ts) and [TTS](../infra/pulumi/kyutai-tts/preparation.ts) scripts acquire `<artifactSet>.lock` through `mkdir`.
They prepare beneath `<artifactSet>.stage`, verify hashes, write `.complete`, and promote artifacts through `mv -T -n`.
The `.complete` content identifies the exact model, revision, and artifact set.
For a complete final directory, a new Job verifies the marker and hashes, then skips downloads.
The lock still prevents concurrent writers for that artifact set.

STT runs `kyutai-stt-server prepare-model --model-dir "$stage/models"`.
TTS runs `/app/.venv/bin/python /app/python/prepare.py --model-dir "$stage/models" --cache-dir "$stage/cache"`.
Preparation overrides image defaults with `HF_HUB_OFFLINE=0` and `TRANSFORMERS_OFFLINE=0`.
The Python preparation tool also accepts `--local-files-only`; the Pulumi Job uses explicit downloads instead.
Normal service sets both offline variables to `1` and never downloads missing artifacts.

Failure preserves stage, cache, and lock evidence; successful promotion can also leave the stage/cache directory.
Inspect prior Jobs, active writers, stage contents, and lock ownership before any retry.
Do not automatically remove locks, recursively delete directories, or overwrite active artifact paths.
If recovery remains uncertain, choose a new `artifactSet` after capacity review.
Preserve failed artifacts for diagnosis under a separately approved cleanup decision.

## Run preparation and verify artifacts

For the selected model, preview first:

```bash
(cd "infra/pulumi/${MODEL:?Choose the model project}" && pulumi preview --stack prod --diff)
```

Review the Job name, image, resources, NFS bindings, phase transition, and policy changes.
After approval of that exact preview, apply it:

```bash
(cd "infra/pulumi/${MODEL:?Choose the model project}" && pulumi up --stack prod)
```

Pulumi normally waits for Job completion; do not disable its await behavior.
Jobs use `backoffLimit: 0`, a four-hour active deadline, and Pulumi create/update timeouts of 250 minutes.
A timeout or failed update does not prove that a Job stopped or that artifacts are safe.
Inspect the cluster and NFS evidence before another update.

The Job name is `<model>-prepare-<artifactSet>-job`.
The fixed suffix preserves a valid name when `artifactSet` ends with a hyphen; the maximum Job name length is 63 characters.
An image or pod-template change with the same Job name requires immutable Job replacement.
The project sets `deleteBeforeReplace: true`; review that replacement explicitly in preview.
A completed unchanged Job does not rerun merely because an operator runs `pulumi up` again.

After the update, inspect the selected Job manually:

```bash
: "${MODEL:?Choose the model project}"
: "${ARTIFACT_SET:?Choose the artifact set}"
kubectl --context pantheon -n whispers get job "$MODEL-prepare-$ARTIFACT_SET-job" -o yaml
kubectl --context pantheon -n whispers logs "job/$MODEL-prepare-$ARTIFACT_SET-job" --all-containers=true
```

Confirm its successful terminal state, expected image digest, artifact identity, and absence of active writers.
Independently verify the final `.complete` content and files from an authorized NFS verification environment.
For STT, compare sizes and SHA-256 values with [model.ts](../infra/pulumi/kyutai-stt/model.ts) and the [artifact manifest](../services/kyutai-stt/model/manifest.json).
For TTS, use the exact manifest, origin, and hash checks in [artifacts.verify](../services/kyutai-tts/python/artifacts.py).
Use the matching immutable image's Python environment for that verifier.
Check that UID `65532` reads every final artifact and that no symlink redirects the selected path.
Do not change `artifactsVerified` until these checks pass for that exact artifact set.

## Promote to offline service

After artifact verification, set the operator assertion and phase:

```bash
(
  set -eu
  cd "infra/pulumi/${MODEL:?Choose the verified model project}"
  pulumi config set artifactsVerified true --stack prod
  pulumi config set phase serve --stack prod
  pulumi config --stack prod
  pulumi preview --stack prod --diff
)
```

`artifactsVerified=true` records an operator assertion, not automated proof or a durable signature.
Reverify it whenever the artifact set or relevant image changes.
Review removal of the preparation Job and creation of the offline Deployment.
Confirm its image, artifact subPath, CPU/RAM budget, CUDA device, and read-only mounts.
After approval of that exact preview, apply it:

```bash
(cd "infra/pulumi/${MODEL:?Choose the verified model project}" && pulumi up --stack prod)
kubectl --context pantheon -n whispers rollout status "deployment/${MODEL:?Choose the model project}"
```

Both models use one replica and `Recreate`; updates cause downtime rather than concurrent replicas on the shared GPU.
STT health requires model load and warmup; TTS health requires its Python worker and model readiness.
The service commands are `kyutai-stt-server --config /etc/kyutai-stt/config.toml` and `kyutai-tts-server --config /app/config/kyutai-tts-cuda.toml`.
Both expose `health --endpoint http://127.0.0.1:50051` for native gRPC probes.
Neither executable uses a `serve` subcommand.
Repeat preparation, verification, and promotion for the other model.

## STT release-candidate acceptance

Require separate approval for the exact release candidate, hardware, artifacts, and CPU/GPU tests before real inference.
Downloads, image publication, deployment, and live calls each retain their separate approval gates.
Local mocks and transport fixtures establish no real-device reset equivalence, cancellation latency, VRAM stability, or hard-hang recovery.
Complete target acceptance before any release claim about those properties.

The native STT model now resides on one dedicated owner thread inside the separate STT service process.
The public service, health, and preparation commands above remain unchanged; no private ASR worker entry point exists.
Health reports `SERVING` only after verification, model load, two warmup frames, and initial reset.
Ordinary cancellation and reset keep health `SERVING`; they cause no internal model reload or probe-driven recovery cycle.
Fatal native failure permanently fences admission, marks both overall and Speech health `NOT_SERVING`, and triggers bounded service failure.
Kubernetes owns replacement; probe threshold extensions do not substitute for a safe reset boundary.

For the separately approved target tests:

- Repeat cancellation across partial recordings, then submit a distinct recording after each reset acknowledgement.
- Compare each distinct recording with its fresh-session baseline for transcript and state isolation.
- Measure the active-frame, synchronization/reset, handoff, and next-output phases separately under representative load.
- Verify exactly one model constructor and startup warmup sequence per process, with no ordinary cancellation reload.
- Check VRAM stability across repeated cancellations and successful sessions, with explicit shared-GPU headroom.
- Exercise approved native failure cases and verify permanent fencing, bounded service failure, and Kubernetes replacement behavior.
- Inspect the [trace phase graph](telemetry.md#trace-and-log-contract), finite terminal status, cleanup acknowledgement, and zero leaked active-session counters.
- Verify that handoff wait appears in the backend RPC, not active inference, and retains the original deadline.

Cancellation includes an active synchronous frame and a safe device boundary; no subsecond or fixed cancellation-latency promise applies.
A whole-request duration alone does not identify reset cost.
A hard driver hang requires target evidence for timely device release; local control-flow tests do not establish that result.
Retain the prior immutable deployment as rollback protection until target acceptance passes.

## Optional STT CUDA diarization

This opt-in path changes only `kyutai-stt/prod`; router and TTS deployments remain separate.
The [STT configuration contract](../infra/pulumi/kyutai-stt/README.md#optional-cuda-diarization) defines the exact keys, mounts, and runtime limits.
Absent `diarizationEnabled` preserves legacy behavior; literal `false` also disables the option.
Do not enable diarization in `prepare` phase: that Job only prepares Kyutai STT artifacts.

Before activation:

1. Review Community-1's CC-BY-4.0 license and gated access conditions through the [worker guide](../services/pyannote-diarization/README.md#explicit-model-preparation).
2. Accept gated access externally through the operator account.
3. Arrange preparation credentials outside command arguments, logs, repository files, and the service pod.
4. Build and publish the separate [CUDA diarization image](../docker/kyutai-stt/Dockerfile.diarization-cuda) through the approved immutable-image procedure.
5. Verify native imports, driver compatibility, and the exact image's worker paths on the target architecture.
6. Prepare Community-1 outside Pulumi through the worker guide's explicit `prepare.py` procedure.
7. Choose a new immutable export-relative destination: `pyannote-diarization/3533c8cf8e369892e6b79ff1bf80f7b0286a54ee/<set>`.
8. Verify its manifest, pinned hashes, real non-symlink ancestors, and read access for UID/GID `65532`.
9. Exclude all writers from the final artifact tree and its ancestors.
10. Verify `shared-fs` provisioning, free capacity, access controls, and UID/GID/fsGroup `65532` write access for the separate scratch claim.
11. Review CPU/RAM budgets and shared CUDA VRAM headroom against target measurements.

Use the CUDA image's isolated Python environment for preparation and artifact verification.
Never substitute the TTS environment or run model preparation from the Pulumi program.
The current model PVC supplies the read-only Community-1 subPath; preserve the Kyutai STT subPath and its independent verification assertion.
Pulumi's path grammar does not prove filesystem identity, immutability, available capacity, or model readiness.

The scratch PVC requests `4Gi` from `shared-fs` and mounts at `/recordings`.
It is separate from the model PVC and private to the STT workload, not a shared input exchange.
The backend creates private per-session directories and removes them after normal completion or cancellation.
A crash can leave private audio on retained storage; inspect residual data through a separately authorized recovery procedure.
Do not mount this claim into other workloads.
Do not assume a storage request enforces a hard filesystem quota.
The ordinary `256Mi` disk-backed `/tmp` remains separate; no recording uses tmpfs.

After these checks, configure only the STT stack:

```bash
(
  set -eu
  cd infra/pulumi/kyutai-stt
  pulumi config set phase serve --stack prod
  pulumi config set image "${STT_DIARIZATION_IMAGE:?Set the verified immutable diarization image reference}" --stack prod
  pulumi config set diarizationModelPath "${DIARIZATION_MODEL_PATH:?Set the verified export-relative immutable path}" --stack prod
  pulumi config set diarizationArtifactsVerified true --stack prod
  pulumi config set diarizationEnabled true --stack prod
  pulumi config set serveCpuRequest 2 --stack prod
  pulumi config set serveCpuLimit 8 --stack prod
  pulumi config set serveMemoryRequest 16Gi --stack prod
  pulumi config set serveMemoryLimit 64Gi --stack prod
  pulumi config --stack prod
  pulumi preview --stack prod --diff
)
```

The `diarizationArtifactsVerified` assertion acknowledges only the separate Community-1 checks; `artifactsVerified=true` remains mandatory for Kyutai STT.
Clear the diarization assertion before any model-path or relevant image change, then reverify the exact artifacts.
Use the ordinary explicit `serve*` resource keys; no optional-mode resource defaults exist.
The diarization deployment profile uses CPU request `2`, CPU limit `8`, RAM request `16Gi`, and RAM limit `64Gi`.
These values express an operator budget, not measured requirements or a four-hour capacity guarantee.
Stock global clustering can require quadratic RAM; input duration alone does not bound practical memory use.

Review the preview for the retained `kyutai-stt-recordings` PVC, unchanged model PV/PVC, exact read-only subPath, and config-checksum rollout.
Stop on unexpected model replacement, namespace changes, router/TTS changes, resource adoption, or deletion.
After separate approval of that exact preview, apply only `kyutai-stt/prod` through the normal procedure.
STT uses `Recreate`, so this transition causes downtime.
Verify actual scratch permissions and offline model access before any separately authorized inference test.
STT health does not prove Community-1 inference: the child verifies and loads its model on each diarization call.
The 14,400-second audio cap and 14,400-second finalization window do not prove four-hour capacity.
The backend's total timeout is 28,800 seconds; plain STT keeps its 60-second audio cap.
Client and router deadlines remain separate constraints; this procedure does not change them.

For rollback, keep `phase=serve` and restore the prior immutable STT image and explicit budgets.
Set `diarizationEnabled=false` before the preview.
Preserve the prior Kyutai `artifactSet` and its verified assertion.
The preview removes optional mounts and returns to the legacy config; Pulumi retains the scratch PVC rather than deletes it.
Do not delete artifacts, private residual data, or the retained PVC as part of rollback.
After disablement, the retained PVC can remain outside Pulumi state.
Before reactivation, inspect its ownership and authorize any required import; do not silently adopt or recreate it.
For rollback between diarization versions, restore the prior verified path, image, and budgets instead of phase `prepare`.

## Network and TLS checks

The router Service is private `ClusterIP`, port `50051`, with `appProtocol: kubernetes.io/h2c`.
Its HTTPRoute targets `whispers.holdenitdown.net` through `ingress/default-gateway`, with request timeout `0s`.
The gateway supplies TLS; router-to-backend connections use private plaintext native gRPC.
TLS does not add application authentication or make this service safe for unrestricted access.
Check HTTPRoute acceptance, backend resolution, certificate trust, HTTP/2, and DNS before client tests.

Model Services expose only private ClusterIP port `50051`.
Model ingress permits namespace-local pods with both router labels: `app.kubernetes.io/name=whispers` and `app.kubernetes.io/part-of=whispers`.
Model service NetworkPolicies deny pod egress.
Preparation policies permit kube-system DNS and TCP 443 to public IPv4 destinations, with explicit private/link-local exclusions.
TCP 443 policy is not a hostname allowlist; assess the actual download destinations and redirects.
Node-mediated NFS traffic and registry pulls can bypass pod NetworkPolicy enforcement.
Check node firewall, NFS export access, runtime registry access, and CNI behavior separately.

Use `grpcurl` with trusted certificates for TLS checks.
Do not use `-plaintext` or `-insecure`.
Supply a local standard gRPC health protocol file because reflection need not advertise the health service:

```bash
grpcurl -proto "${GRPC_HEALTH_PROTO:?Set the local grpc/health/v1/health.proto path}" \
  -d '{"service":""}' whispers.holdenitdown.net:443 grpc.health.v1.Health/Check
grpcurl whispers.holdenitdown.net:443 list
```

Router `SERVING` proves router readiness only, not backend model readiness.
Inspect both Deployment probes before real-model smoke tests.
Use non-sensitive, operator-approved English 24 kHz mono PCM16 input and short TTS text.
Use the exact selectors and formats in the [backend contract](../README.md#optional-real-cpu-backends).

Prepare local protobuf-JSON request files for each RPC; stream files contain configuration first, then content messages.
Use the TLS endpoint for all four calls:

```bash
grpcurl -d @ whispers.holdenitdown.net:443 google.cloud.speech.v2.Speech/Recognize \
  < "${STT_UNARY_REQUEST:?Set a protobuf-JSON request file}"
grpcurl -d @ whispers.holdenitdown.net:443 google.cloud.speech.v2.Speech/StreamingRecognize \
  < "${STT_STREAM_REQUESTS:?Set a configuration-first protobuf-JSON stream file}"
grpcurl -d @ whispers.holdenitdown.net:443 google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech \
  < "${TTS_UNARY_REQUEST:?Set a protobuf-JSON request file}"
grpcurl -d @ whispers.holdenitdown.net:443 google.cloud.texttospeech.v1.TextToSpeech/StreamingSynthesize \
  < "${TTS_STREAM_REQUESTS:?Set a configuration-first protobuf-JSON stream file}"
```

Check STT transcript content, stream order, final output after half-close, and terminal status/trailers.
Check unary TTS `LINEAR16` WAV and stream `PCM` encoding `7`, with headerless 24 kHz mono PCM16 output.
Assess audio quality and shared GPU memory under representative concurrent STT/TTS load before capacity claims.
Keep speech, text, and credentials out of logs and repository files.
Fixture smoke tests do not establish real-model inference, GPU capacity, or production security.

## Rollback and retained resources

Record prior immutable images, artifact sets, budgets, and effective configuration before each update.
For router rollback, restore its prior digest and configuration in the router stack.
For model rollback, keep `phase=serve` and restore its prior digest plus prior verified `artifactSet`.
Reverify the prior artifacts before the `artifactsVerified=true` assertion.
Preview each stack separately before every `pulumi up`; review downtime from `Recreate`.
Do not return to `prepare` solely to roll back a service with intact verified artifacts.
Do not delete model data during rollback.

Destruction requires separate target-specific approval and an ownership review across all three projects.
Do not destroy the router namespace while model projects still depend on it.
Namespace, PV, and PVC retention prevents Pulumi deletion, but it does not protect against manual deletion or NFS data loss.
Retained PV claim bindings can obstruct later recreation; inspect ownership and data before deliberate recovery or import.
Do not treat `pulumi destroy` as artifact cleanup, namespace cleanup, or proof that external resources disappeared.

# Kyutai TTS deployment

This independent Bun/TypeScript Pulumi project targets stack `prod`, context `pantheon`, namespace `whispers`, and node `mars`.
The router project owns the namespace; this project only references it.
Use the current Pulumi backend and account. This project does not select another backend or organization.

## Required inputs

Set these keys under the `kyutai-tts` project prefix:

| Key | Contract |
| --- | --- |
| `namespace` | Exactly `whispers`; the prod file supplies this value. |
| `image` | `cr.holdenitdown.net/rfhold/kyutai-tts@sha256:` plus 64 lowercase hexadecimal digits. |
| `phase` | Explicit `prepare` or `serve`; no default. |
| `artifactSet` | Operator-chosen immutable set, `[a-z0-9][a-z0-9-]{0,39}`. Use a new set for replacement artifacts. |
| `artifactsVerified` | Literal string `true`, required only for `serve`, after the operator verifies preparation completion. |
| `storage` | Positive integer bytes or SI/binary capacity for both static PV and PVC; not an NFS quota. |
| `serveCpuRequest`, `serveCpuLimit` | Explicit positive CPU budgets: cores with at most three decimal places, or integer millicores. |
| `serveMemoryRequest`, `serveMemoryLimit` | Explicit positive integer bytes or SI/binary memory budgets. |
| `prepareCpuRequest`, `prepareCpuLimit` | Separate explicit positive CPU budgets for the preparation Job. |
| `prepareMemoryRequest`, `prepareMemoryLimit` | Separate explicit positive memory budgets for the preparation Job. |

Both phases require both budgets. Every request must not exceed its corresponding limit.
`kubernetes:context` must equal `pantheon`; the prod file supplies this value.
`Pulumi.prod.yaml` records an immutable image digest, `phase: serve`, `artifactSet: initial`, capacity, both CPU/RAM budgets, and `artifactsVerified: "true"`.
The program and project schema supply no defaults for these deployment inputs.
The recorded `artifactsVerified` value is an operator assertion; local tests do not verify live artifacts.
The fixed `/tmp` emptyDir limit is `256Mi`; it does not replace the operator's container memory budget.

## Preconditions

- Verify the current backend, account, `prod` stack, and cluster identity before any Pulumi operation.
- Deploy the router namespace first.
- Verify registry access for the exact CUDA image digest.
- Verify Mars labels, the NVIDIA runtime class, the GPU taint, and shared A6000 memory capacity.
- Verify the NFS export `mars.holdenitdown.net:/export/models` and UID/GID `65532` write permissions.
- Verify NFS locking, same-filesystem atomic rename, free capacity, mount access, and root-squash behavior.
- Verify network-policy enforcement, DNS access, and public HTTPS access for pinned Hugging Face artifacts.
- Verify that the intended use complies with the selected Expresso voice's CC-BY-NC-4.0 noncommercial restriction.

This project does not configure the NFS host, create exports, build images, publish images, or download artifacts during local checks.
Neither local mocks nor type checks prove these prerequisites.

## Preparation and activation

1. Install dependencies with `bun install --frozen-lockfile` in this directory.
2. Select the current account's `prod` stack through the operator's established Pulumi procedure.
3. Review every required input. For a new artifact set, clear the prior `artifactsVerified` assertion.
4. Set `phase` to `prepare`.
5. Review the operator-authorized Pulumi preview.
6. Apply the preparation phase only after explicit deployment approval.
7. Verify that Job `kyutai-tts-prepare-<artifactSet>-job` completes successfully.
8. Verify the completion marker and pinned artifact checksums on the selected NFS directory.
9. Set `artifactsVerified` to the literal string `true`.
10. Set `phase` to `serve`.
11. Review the phase transition preview.
12. Apply the inference phase only after explicit deployment approval.
13. Verify startup, readiness, liveness, and router-to-backend RPC behavior.

`prepare` creates no Deployment; `serve` creates no Job.
The phase transition removes the Job and preserves its artifacts.
A return to `prepare` removes the Deployment and causes downtime.
This two-phase project does not provide zero-downtime artifact upgrades.

The Job overrides the image entrypoint with `/bin/sh -eu /prep/prepare.sh`.
It invokes `/app/.venv/bin/python /app/python/prepare.py --model-dir "$stage/models" --cache-dir "$stage/cache"`.
Preparation explicitly sets `HF_HUB_OFFLINE=0` and `TRANSFORMERS_OFFLINE=0`.
It verifies the complete artifact manifest with `/app/python/artifacts.py` before promotion.
The Job has no retries, a four-hour deadline, and a 250-minute Pulumi create/update timeout.

## Artifact lifecycle

The export-relative final directory is:

```text
kyutai-tts/f65439609986c392cb12df63938abcc550c3fb15-323332d33f997de8394f24a193e1a76df720e01a/<artifactSet>
```

The path includes both the model and voice source revisions.
Preparation creates sibling `<artifactSet>.lock` and `<artifactSet>.stage` directories.
It writes into `<artifactSet>.stage/models`, verifies all artifacts, writes `.complete`, and atomically renames the directory into place.
A complete final directory requires the matching marker and valid artifact hashes; preparation then skips downloads.
A dirty final directory, stale stage, symlink, failed checksum, or occupied lock causes failure.
Failures preserve artifacts, stages, caches, and locks; the Job never cleans them automatically.
The successful cache remains at `<artifactSet>.stage/cache`; it does not enter the inference mount.
After a failure, inspect the prior Job before any separate, operator-authorized recovery.
Prefer a new `artifactSet` instead of edits to an active set.
The operator must exclude other writers from active artifact directories; a read-only pod mount does not make NFS globally immutable.

## Resources and isolation

| Resource | Kubernetes name |
| --- | --- |
| Static retained PV | `kyutai-tts-models-pv` |
| Retained PVC | `kyutai-tts-models` |
| ConfigMap | `kyutai-tts-config` |
| Preparation Job | `kyutai-tts-prepare-<artifactSet>-job` |
| Inference Deployment and private ClusterIP Service | `kyutai-tts` |
| Inference NetworkPolicy | `kyutai-tts-network` |
| Preparation NetworkPolicy | `kyutai-tts-prepare-network` |

The PV uses RWX, Filesystem, an empty storage class, `Retain`, and an explicit claim reference.
The PVC binds explicitly to that PV. Pulumi retains both resources on delete; it does not retain other project resources.
The PV exposes the current shared export, not a separate quota or security boundary.
The trusted preparation Job has write access to the export; inference mounts only the exact completed subdirectory read-only at `/models`.

Inference labels are `app.kubernetes.io/name=kyutai-tts` and `app.kubernetes.io/part-of=whispers`.
Preparation uses `app.kubernetes.io/name=kyutai-tts-prepare` with the same part-of label.
Only same-namespace router pods with `name=whispers` and `part-of=whispers` receive TCP `50051` ingress permission.
Inference permits kube-system DNS and destination-unrestricted TCP `4318` for OTLP telemetry.
Preparation permits kube-system DNS and public IPv4 TCP `443`, with private address ranges excluded.
Only the serve Deployment receives exporter configuration; preparation Jobs receive none.
The [telemetry contract](../../../docs/telemetry.md) defines identity, privacy, the collector endpoint, and destination-selector limitations.
The validated stack name supplies the deployment environment; stack `prod` emits `prod`.
The serve service name is `kyutai-tts`; the downward API supplies namespace, pod name, and pod UID.
Standard NetworkPolicy cannot restrict HTTPS by hostname; pinned download URLs and hash checks enforce artifact identity, not destination-level confinement.
NFS node-level mount traffic can bypass pod network policies; these policies do not prove NFS isolation.
Both workloads depend on policy resource creation, but CNI propagation still requires live verification.

Inference uses one replica, `Recreate`, runtime class `nvidia`, and the approved GPU-inference toleration.
Both workloads omit GPU requests and limits; `NVIDIA_VISIBLE_DEVICES=all` deliberately shares the GPU.
This choice offers neither GPU isolation nor a VRAM guarantee.
Both workloads use UID/GID `65532`, a read-only root filesystem, no service-account token, and the configured CPU/RAM budgets.
The config sets `cuda:0`; inference sets both Hugging Face offline variables to `1`.
Health probes call `kyutai-tts-server health --endpoint http://127.0.0.1:50051` with a five-second timeout.
The startup probe allows 660 seconds for the configured 600-second startup window.

## Local checks

```sh
bun install --frozen-lockfile
bun run build
bun test
```

Tests use Pulumi mocks and synthetic local artifact fixtures in an exclusive temporary directory.
They do not contact Kubernetes, invoke the Pulumi CLI, use NVIDIA, mount NFS, or download models.
The local shell fixture substitutes BSD `mv` for GNU `mv -T`; live NFS rename semantics remain a preflight requirement.

# Whispers telemetry

This document defines the telemetry contract for the router and both model adapters.
Telemetry describes request phases without speech content or per-frame spans.
The shared `whispers-observability` crate owns resource identity, propagation, exporters, and JSON log correlation.
The collector owns ingestion, storage, retention, and Grafana data-source links.
Source checks and fixture tests do not prove live ingestion.

## Resource identity and transport

| Resource attribute | Value |
| --- | --- |
| `service.namespace` | Always `whispers`; independent of the Kubernetes namespace |
| `service.name` | `whispers`, `kyutai-stt`, or `kyutai-tts`, respectively |
| `deployment.environment.name` | `WHISPERS_DEPLOYMENT_ENVIRONMENT`; native default `local` |
| `service.version` | Cargo package version; not a unique source revision or image build identifier |

`OTEL_SERVICE_NAME` accepts a validated override for native processes.
Compose explicitly assigns each service's unique name and environment `local`.
Pulumi derives the environment from its validated lowercase stack name; stack `prod` emits `prod`.
Serve Deployments supply `K8S_NAMESPACE`, `K8S_POD_NAME`, and `K8S_POD_UID` through the downward API.
These values supply Kubernetes resource context, not metric dimensions.
Preparation Jobs receive no exporter configuration.

All three services support OTLP traces, metrics, and logs through HTTP/protobuf.
No service exposes a Prometheus scrape endpoint.
JSON logs remain available on standard output without a collector.
No endpoint means no remote exporter for that signal.

| Variable | Contract |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Shared collector base URL; enables all three signals |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Complete trace URL, normally `/v1/traces`; overrides the shared endpoint |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Complete metric URL, normally `/v1/metrics`; overrides the shared endpoint |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | Complete log URL, normally `/v1/logs`; overrides the shared endpoint |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf`; other protocols are unsupported |

Export requires collector reachability and valid TLS trust for HTTPS endpoints.
Do not disable certificate verification to repair export.
Keep credentials outside repository files.
Exporter failures do not change speech RPC results.
Bounded exporter queues can drop telemetry under pressure; telemetry is not an audit log.

## Trace and log contract

Only W3C version-00 `traceparent` crosses speech RPC boundaries.
The router forwards its active span context, not arbitrary request metadata.
Authorization, baggage, and `tracestate` do not propagate through this path.
Malformed context starts a local trace.
Parent-based sampling respects the upstream sampled flag; root traces use an always-on sampler.
An unsampled parent does not force a sampled child.

| Span | Parent and scope |
| --- | --- |
| `whispers.rpc` | Kuri client context when valid; full public speech RPC lifetime |
| `whispers.stt.queue` | Router RPC; STT admission wait, distinct from backend execution |
| `whispers.upstream` | Router RPC; private backend RPC, including its response stream |
| `stt.rpc` / `tts.rpc` | Router upstream span; model adapter RPC lifetime |
| `inference.session` | Model adapter RPC; actual inference lease work and response production |
| `inference.cleanup` | Model adapter RPC; resource release after session work |

Streaming spans end at terminal stream completion, cancellation, or failure, not initial response headers.
Queue time and backend time answer different questions.
Cleanup time measures resource release, not speech generation latency.
Backend spans describe adapter and execution-owner boundaries, not model-layer execution or GPU kernels.
STT handoff wait belongs to `stt.rpc`, not `inference.session` or the active-inference counter.
The STT inference span starts only after the actual native lease becomes available.
STT cleanup awaits native device synchronization, state reset, synchronization, and acknowledgement; ordinary cancellation causes no ASR child kill or reload.
If diarization applies, cleanup also covers the separate Pyannote child and its private disk directory.
TTS retains its Python worker reuse policy and stop/reap cleanup when required.
Final STT success follows cleanup acknowledgement; interim output remains incremental.
The shared `whispers-transport` crate reports terminal events through small observer callbacks; each service retains telemetry policy.
Terminal status commits before cancellation-on-drop, so a known result does not become a spurious cancellation.

One-time milestones describe admission, backend start, first output, input completion, cancellation, and terminal cleanup where applicable.
Repeated frames, chunks, or tokens never create individual spans or repetitive milestone logs.
Terminal fields use numeric `grpc_status` and finite, allowlisted outcomes.
Unknown internal errors use a bounded category, not raw upstream exception text.
JSON and OTLP logs carry trace and span identifiers when an active context exists.
Logs outside a request have no fabricated request trace.
Grafana trace-to-log links depend on collector and data-source configuration, not these binaries alone.

## Metrics and privacy

Metrics distinguish these phases:

- RPC counts and duration by bounded service, method, status, and outcome.
- Router queue depth, admission outcomes, and queue wait duration.
- Router backend RPC duration and active backend work.
- Backend inference duration and active sessions.
- Backend cleanup duration and cleanup outcomes.

Trace IDs, pod UIDs, arbitrary model names, request IDs, and raw error text do not become metric dimensions.
Metric names and units belong to the instrumentation source; dashboards must use the emitted instruments.
No payload, transcript, prompt, synthesized text, audio bytes, URI, credential, baggage, or arbitrary metadata enters telemetry.
Safe fields include bounded method names, configured service identity, numeric status, finite outcomes, and aggregate byte/frame counts.
Do not copy speech payloads into diagnostic commands or collector searches.

## Local Compose opt-in

All base stacks accept an optional `.env.telemetry` file.
The default fixture stack has ordinary bridge egress and needs no network overlay.
Its fixtures do not provide real backend inference telemetry.
The CPU and CUDA stacks retain their private internal backend network by default.
An endpoint alone does not grant those stacks external egress.

For an approved collector, create `.env.telemetry` from [the example](../.env.telemetry.example).
Set the shared endpoint, or only the signal-specific endpoints that you need.
For CPU or CUDA, explicitly add [compose.telemetry.yaml](../compose.telemetry.yaml):

```bash
docker compose -f compose.cpu.yaml -f compose.telemetry.yaml config --quiet
docker compose -f compose.cuda.yaml -f compose.telemetry.yaml config --quiet
```

These commands validate configuration only.
The overlay adds a separate bridge network to all three services; it does not restrict egress to the collector.
Use host firewall or collector-network controls when destination-level restrictions are necessary.
It preserves private model ports, loopback router exposure, resource limits, GPU reservations, and read-only model mounts.
No startup or inference follows from a configuration check.

## Pulumi collector policy

Serve Deployments use `https://telemetry.holdenitdown.net:4318` and `http/protobuf` for all three signals.
This keeps the collector endpoint consistent with Kuri.
Each serve NetworkPolicy permits TCP4318 outbound; the models also receive the same cluster DNS rule as the router.
Current ingress, model RPC, and preparation HTTPS rules remain separate.
No telemetry rule opens TCP443 or TCP4040.

The TCP4318 rule has no destination selector: any destination on that port matches.
Native Kubernetes NetworkPolicy does not select an FQDN.
The public TLS hostname does not establish a namespace or pod selector across load-balancer translation.
Do not substitute collector pod selectors without proof of the actual traffic path and CNI behavior.
An operator must verify DNS, TLS, collector routing, and policy enforcement before deployment approval.
This source contract does not assert live reachability.

## Approved post-deployment smoke

This procedure requires separate approval for deployment and the exact live validation target.
Image publication, Pulumi updates, model preparation, and live queries are separate actions.
The [deployment guide](deployment.md) owns artifact, license, access-control, and GPU prerequisites.

1. Confirm all three deployed images contain the telemetry implementation.
2. Confirm each serve Deployment's identity, endpoint, protocol, and downward API fields.
3. Confirm that preparation Jobs have no exporter settings.
4. Confirm collector TLS trust and TCP4318 reachability from each service under the actual CNI policy.
5. Use an approved, content-safe Kuri speech request with a sampled `traceparent`.
6. Record only the trace ID, request time, method, and finite outcome.
7. In Tempo, find the trace through the Kuri request's trace ID.
8. Check the router RPC, queue when applicable, upstream, backend RPC, inference session, and cleanup hierarchy.
9. In Loki, query the same interval and trace ID across the three service identities.
10. Check JSON correlation fields against the OTLP trace ID.
11. Check metric increments and separate queue, backend, inference, and cleanup durations in the collector's metric destination.
12. Check a separately approved cancellation or deadline case for finite status and cleanup completion.

An unsampled-parent test must preserve the unsampled decision; it is not an ingestion failure.
Fixture traces prove routing and context behavior only, not real model execution.
A successful export does not prove Grafana link configuration, worker internals, GPU profiler visibility, or production capacity.
Do not treat missing telemetry as proof that an RPC never ran.

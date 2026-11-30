# Staging payload trace redaction

Source baseline: local `v2-encore` checkout at `c90c1ef67cc5`. These are requirements for a deployment built with that behavior, not observations of staging.

## Deployed behavior

- **HTTP:** Encore derives request and response rules separately from the OpenAPI spec, following `$ref`s. A schema marked `x-encore: { sensitive: true }` replaces the matching JSON value with `"[REDACTED]"` in the captured copy. Keys match exactly. The gateway hop handing the request to the service applies the rules before export; it forwards the original body. A direction with no sensitive fields is recorded as sent for an OpenAPI operation. If a body with applicable redaction rules cannot be scrubbed, the event carries `encore.payload.withheld` and no content, never a raw fallback. This differs from a *sensitive endpoint*, which records neither body, headers, query string nor path parameter values. [OpenAPI rule derivation](../../../encoredev/v2-encore/crates/encore_parser/src/apispec/openapi/redaction.rs#L1), [route recording](../../../encoredev/v2-encore/crates/encore_parser/src/routes.rs#L52), [HTTP redaction contract](../../../encoredev/v2-encore/crates/encore_telemetry/src/docs/adr/0010-gateways-redact-spec-declared-sensitive-values.md), [gateway tests](../../../encoredev/v2-encore/crates/encore_gateway/src/edge/tests.rs#L2160).
- **Pub/Sub:** The declaring topic's Python `Annotated[T, Sensitive()]` fields become JSON scrub paths. The image packages these rules; the supervisor installs them for publishers and each subscription by topic name. The SDK scrubs a copy on sampled publish and delivery spans, leaving broker bytes and handler input unchanged. With no supported JSON rule, or if scrubbing fails, it emits no body event. [Python parser](../../../encoredev/v2-encore/crates/encore_parser/src/py/config/pubsub.rs#L237), [rule compiler](../../../encoredev/v2-encore/crates/encore_parser/src/pubsub_schema.rs#L1), [image packaging](../../../encoredev/v2-encore/crates/encore_cli/src/daemon/build/packaging.rs#L552), [supervisor wiring](../../../encoredev/v2-encore/crates/encore_supervisor/src/plan.rs#L425), [SDK publish](../../../encoredev/v2-encore/crates/encore_sdk_core/src/pubsub/manager.rs#L252) and [delivery](../../../encoredev/v2-encore/crates/encore_sdk_core/src/pubsub/manager.rs#L826).
- **Evidence:** Inspect span-correlated `encore.payload` events (`request`, `response`, or `pubsub.message` in `encore.payload.kind`), not just spans or app logs. The receiver must retain payload events and the traces must be sampled. Delivery starts a separate trace linked to its publish span. A public `X-Encore-Force-Trace-Sample` header cannot force deployed sampling; use approved environment sampling. Deployed HTTP redaction is automatic; local HTTP records sensitive values by default unless run with `--redact`. [Payload export](../../../encoredev/v2-encore/crates/encore_telemetry/src/pipeline.rs#L277), [event kinds](../../../encoredev/v2-encore/crates/encore_telemetry/src/semconv.rs#L331), [delivery links](../../../encoredev/v2-encore/crates/encore_sdk_core/src/pubsub/manager.rs#L691), [gateway sampling](../../../encoredev/v2-encore/crates/encore_telemetry/src/docs/adr/0006-api-telemetry-without-dpi.md#L25), [local behavior](../../../encoredev/v2-encore/crates/encore_cli/src/daemon/run/runtime_config.rs#L1399).

## Demo mapping and acceptance criteria

Use a short, unique synthetic text with a known word count greater than one, so processing the `[REDACTED]` marker would produce a different count. One successful public submission plus polling covers both topics without spending additional slots in the [128-job nonrefilling budget](../README.md). Use the returned job ID and publish/delivery links to correlate evidence.

| Surface | Pass condition |
| --- | --- |
| `POST /jobs` and private `POST /internal/demo/jobs` | Both reference sensitive `AnalysisText` in [OpenAPI](../jobs/openapi.yaml). A sampled valid submission records `text: "[REDACTED]"` in its request event. Private demo controls supplied in the request remain visible; verify that route only through authorized private invocation, not by exposing it on the [public gateway](../gateway/encore.service.json). The sampled 202 response event keeps the job ID. |
| `job-submitted` → `process-job` | Both `publish job-submitted` and `process process-job` carry a `pubsub.message` event with `job_text: "[REDACTED]"`; `id`, `mode`, `delay_ms`, and `log_count` remain visible. Reconciliation republishes through the same typed topic. [Publisher](../jobs/main.py), [subscriber](../worker/main.py). |
| `job-completed` → `confirm-completion` | Both `publish job-completed` and `process confirm-completion` carry a `pubsub.message` event with `job_text: "[REDACTED]"`; `id` and `word_count` remain visible. The completion handler matches the original text and count against the stored row and confirms it. [Publisher](../worker/main.py), [confirmation](../jobs/main.py#L34). |
| `GET /jobs/{id}` | The client gets the submitted job ID, completed status, and expected word count, never the original text. A sampled completed response event preserves those non-sensitive fields. [Status handler](../jobs/main.py#L104), [round-trip assertions](../tests/e2e.py#L47). |
| Fail closed | For a sampled HTTP body that cannot be scrubbed under its rules, expect a withholding reason and no body. For an unscrubbable Pub/Sub body, expect no body event. Check these with controlled fixtures, not by injecting broker messages into staging. Missing events for valid sampled demo payloads are not a pass. |

The synthetic value must not appear in the correlated exported telemetry. Redaction applies to declared capture locations, not arbitrary headers, URLs, app logs, exception text, or span attributes. Do not put private text there. The demo intentionally retains original text in PostgreSQL and passes it to subscribers; redaction must not change those data paths. The existing [e2e check](../tests/e2e.py) verifies behavior, not telemetry.

## Private HTTP probes

Call these `jobs` operations through Encore Cloud's authenticated API Explorer in **staging**. Use `POST` with `Content-Type: application/json` and `{"text":"synthetic-request"}`. Supply only synthetic data. The routes are not in the public gateway and do not use storage. Send an empty body for the `malformed` and `pubsub` probes.

| Path | Client response | Sampled telemetry |
| --- | --- | --- |
| `/internal/redaction/fields` | 200; both original tokens and labels | Request `text` is `[REDACTED]`; both response `items[*].token` values are `[REDACTED]`; labels remain `one` and `two`. |
| `/internal/redaction/whole` | 200; same fixture | No request or response payload events and no HTTP headers or raw query recorded. Verify the span exists before treating absent events as a pass. |
| `/internal/redaction/malformed` | 200; incomplete JSON containing both original tokens | Response event has `encore.payload.withheld` and no body; neither token appears in telemetry. |

## Private Pub/Sub probe

`POST /internal/redaction/pubsub` returns 202 with a probe ID. Follow the publish span and its linked `verify-redaction-probe` delivery trace. Expect both `pubsub.message` events to preserve the ID and item labels and replace both nested `token` values with `[REDACTED]`. The subscriber logs `intact: true` to confirm it received the original fixture; it never logs the tokens. This does not consume a job admission slot.

## Initial staging attempt — blocked

[Deploy `22t9phkb0mgfb4dd1650`](https://app.encore.dev/encore-demo-app-7bm2/deploys/staging/22t9phkb0mgfb4dd1650) succeeded at `cb0d4804`, but `GET /healthz` on the platform-reported staging route returned an HTML 404 instead of 204. The Cloud API caller also got 404. One synthetic `POST /jobs` returned 403 with no trace ID or job ID. HTTP and Pub/Sub redaction are both unverified. Restore staging ingress before rerunning. No production requests were sent.

## Staging probe results

[HTTP deploy](https://app.encore.dev/encore-demo-app-7bm2/deploys/staging/22tbij4b0mgfb4oa1fh0) and [Pub/Sub deploy](https://app.encore.dev/encore-demo-app-7bm2/deploys/staging/22tbktsb0mgfb4oa5arg) succeeded. The final build passed 52 tests. The probes used Encore Cloud's authenticated API caller.

| Probe | Observed | Trace ID |
| --- | --- | --- |
| HTTP fields | Request `text` and both response tokens masked; labels preserved. Client got the original tokens. | `967e0ba67cc5e880cf9031bf55860b23` |
| HTTP whole endpoint | Span present, no HTTP headers or payload events recorded; client got the original tokens. Query suppression was not exercised. | `edb0de55ca62b4d7cf9031bf55860695` |
| HTTP malformed response | Client got incomplete JSON; telemetry recorded `unrecognized` with no payload content. | `dd35f287681fc17bcf9031bf558605df` |
| Pub/Sub | Both publish and linked delivery masked both tokens and preserved labels and ID. Subscriber logged `intact: true`. | Publish `82f1fdc8ecfa2359908a129a7702962c`; delivery `e45fee480dbd5f8e081abbea479e85d3` |

The public health route returned 404. A signed `POST /jobs` returned 429 (`job budget exhausted`). The probe topic verified the deployed Pub/Sub path independently.

## Expanded staging checks

[Expanded probe deploy](https://app.encore.dev/encore-demo-app-7bm2/deploys/staging/22tbp7kb0mgfb4oaankg) passed all 52 app tests.

| Check | Result | Trace ID |
| --- | --- | --- |
| Public `POST /jobs` | Request `text` masked in captured telemetry; API returned 429. `/healthz` still returned 404. | `861af39526c30bce049ca1fe8d064f27` |
| Sensitive path/query/header/cookie and response header | Gateway masked all marked values and preserved the unmarked query value. **Failed across the full trace:** the Python SDK server span recorded the original sensitive path. | `34a812a49f2df04dc3df60d8387c80d3` |
| Whole endpoint with path and query | Gateway used the route template and omitted query, headers and bodies. **Failed across the full trace:** the Python SDK server span recorded the original path. | `e41105f164af26b7b71dbd5cebd1e657` |
| Form and gzip JSON | Masked sensitive fields; unmarked form data preserved. | `5afdb5149c6546fd583b93a1d17499e3`, `a33b7c573f1530925ab471defa733791` |
| Unsupported encoding; oversized and malformed requests; SSE | Contents withheld with `compressed`, `too_large`, `unrecognized`, and `streaming`, respectively. | `e5bec4182959ea7a5ab471defa733cd0`, `6a84eb0595b4d3bf5ab471defa7331d1`, `acfa100c25eac7cb5ab471defa733b95`, `0be0b77a5cd3be715ab471defa733baa` |
| Pub/Sub batch and retry | Both batch indices, both deliveries, and both retry attempts masked the tokens. Subscribers received intact data. | Batch `4817c4a3aef242b5583b93a1d1749a02`; retry `950ddec5dfedd7d2583b93a1d1749b4c` |
| Pub/Sub invalid JSON shape and topic without rules | No payload events on either publish or delivery. The invalid-shape probe sent valid JSON with a scalar where the scrub path expects an object or array. The no-rules probe delivered the original bytes. | `326deb4282d54342583b93a1d1749e72`, `b0388e15d142468a583b93a1d1749433` |
| Original job topics | Read existing staging traces without inspecting original text. All 48 sampled payload events (12 per publish/delivery surface) had masked `job_text`; 11 job IDs correlated across all four surfaces. No fresh job could be admitted. | Example linked traces `6967c3c0f9850f2aa812c4f6792d67ba`, `e6917f6dd8d41f87ad5566619fd19e93`, `73de90151ce5f2d227d7be74e1d17306` |

[gRPC-Web deploy](https://app.encore.dev/encore-demo-app-7bm2/deploys/staging/22tbqr4b0mgfb4oadaog): binary (`dcc5e08faaf3f7480228fb1104dec44b`) and base64 (`54ae377e207eef500228fb1104dec1f8`) both masked the protobuf token in request and response telemetry. The label remained visible and the client received the original token. All 52 app tests passed. Native HTTP/2 gRPC was not exercised end to end in staging.

Upstream v2 tests: 98 gateway edge, 27 body-capture, 37 Pub/Sub manager, and 14 gRPC parser tests passed. Capture tests include protobuf framing, gRPC-Web, compression, and trailer handling. No production traffic was sent.

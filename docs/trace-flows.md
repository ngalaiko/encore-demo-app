# Reproduce the span-flow examples

These are real runtime operations, not synthetic spans. The examples in
`crates/encore_telemetry/src/docs/span-flow-examples.txt` describe proposed
telemetry: a deployed runtime may emit a different tree for the same operation.

## Deploy and collect

Use a disposable Encore environment and a matching v2 CLI, Python SDK and
runtime supporting stock gateway exposure and named Workers. Deploy this app,
including the `worker.analysis` process. Keep the existing hostname on the
Python gateway `api`; give the built-in gateway `stock` its own hostname.
Use the public URLs reported by the deployment. Enable trace export and
sample these probes at the environment level. An unsigned public request
cannot force sampling.

Set `API` and `STOCK` to those URLs. For `encore run`, use the printed
URLs (typically `http://api.localhost:4000` and `http://stock.localhost:4000`).

```sh
curl -i -X POST "$STOCK/webhooks/payment"           # 200, no side effects
curl -i -X POST "$API/webhooks/payment"             # 200, custom middleware
curl -i -X POST "$API/webhooks/payment/analysis"    # 202, returns a job ID
curl -i "$API/jobs/<id>"                            # poll: word_count = 3
```

The analysis webhook sends only fixed fixture text and shares the normal
admission limit. Neither webhook takes payment data. Capture
`x-encore-trace-id` when returned, and follow Pub/Sub links in the trace
viewer. Correlate deliveries using job ID and message ID in the logs.

## Run a trace example

```sh
scripts/examples/local/run --list
scripts/examples/local/run daemon-service-to-service-call
scripts/examples/cloud/run --list
scripts/examples/cloud/run webhook-service-call-and-publish
```

Add `--describe` after the flow name to see what it does without running it.
`local/` targets the local run and dashboard; `cloud/` defaults to staging
and Encore Cloud. Start `encore run` before using the local HTTP commands.
Override gateway addresses with `TRACE_API_URL` and `TRACE_STOCK_URL`.
Use `TRACE_ENV` for the Cloud link's environment, `TRACE_DASHBOARD_URL`
for the local dashboard, or `TRACE_URL_TEMPLATE` (with `{trace_id}`) for
another viewer.

Commands print trace links on stdout. Cloud links include the OTLP lookup
time window. If a fresh trace is missing, refresh after ingestion.
For publish and mixed flows, this is the initiating trace; follow its
Pub/Sub links for delivery traces. Both commands enqueue an analysis job
and count against the normal admission limit.

**Built-in** commands run directly. **Driver** commands require
`--driver /path/to/fixture`. The executable receives the command name and
must trigger the actual operation and print one trace ID per line. Keep
diagnostics on stderr. These commands do not substitute another request.

### Local commands

Pass the flow name to `scripts/examples/local/run`.

| Command | Spec | Run with | What to look for |
| --- | --- | --- | --- |
| `daemon-public-webhook` | 7 | Built-in | Look for daemon ingress, gateway middleware, and the jobs handler. No job is created. |
| `daemon-service-to-service-call` | 8 | Built-in | Inspect the private dispatch under the `check worker` span. |
| `workspace-call-private-endpoint` | 10 | Driver | Look for daemon dispatch without public gateway ingress. |
| `trigger-cron-manually` | 9 | Built-in | Runs `encore cron trigger reconcile-jobs`; may republish stale jobs. |
| `exec-query-database` | 14 | Built-in | Look for an exec process span with a PostgreSQL child. Read-only. |
| `system-test-call-private-endpoint` | 14 | Built-in | Runs the `trace-flows` suite; the test process calls private reconciliation through the daemon. |
| `publish-without-request` | 11 | Driver | Look for a producer span with no HTTP server parent. |

### Cloud commands

Pass the flow name to `scripts/examples/cloud/run`.

| Command | Spec | Run with | What to look for |
| --- | --- | --- | --- |
| `public-webhook-same-container` | 1 | Built-in | `POST /webhooks/payment` → `jobs`. Compare container IDs; this shape requires stock and jobs on the same supervisor. |
| `public-webhook-cross-container` | 2 | Built-in | `POST /webhooks/payment/remote` → `health`. Look for a destination dispatch pair. |
| `service-to-service-same-container` | 3 | Built-in | `POST /webhooks/payment/local-check`. The `health → worker` hop should stay within `processing`. |
| `service-to-service-cross-container` | 4 | Built-in | `POST /webhooks/payment/remote-check`. Look for source egress and destination dispatch on the `jobs → worker` hop. |
| `custom-gateway-webhook` | 5 | Built-in | `POST /webhooks/payment`. Look for the request hook (`demo.gateway=api`) and forwarding to jobs. No job is created. |
| `gateway-relay-cross-container` | 6 | Relay URL | Set `TRACE_RELAY_URL` to an ingress that relays to stock; expect relay spans before the destination routes. A direct stock URL does not exercise a relay. |
| `platform-cron-direct` | 9 | Driver | Look for authenticated direct dispatch and cron metadata. May republish stale jobs. |
| `platform-cron-via-relay` | 9 | Driver | Look for a non-owning supervisor forwarding the cron request to jobs. |
| `platform-call-private-endpoint` | 9 | Driver | Look for verified dispatch without a public gateway or cron metadata. |
| `publish-from-http-request` | 11 | Built-in | `POST /jobs` creates a synthetic analysis job. The link opens the HTTP request trace containing the producer. |
| `pubsub-push-to-worker` | 11 | Driver | Look for broker HTTP receipt and the supervisor’s Unix-socket handoff to `worker.analysis`. |
| `pubsub-pull-by-worker` | 11 | Driver | The worker’s consumer starts the trace; there is no push receipt or handoff. |
| `retry-failed-pubsub-delivery` | 11 | Driver | Look for two attempts linked to the same publish. The private retry-once control commits the attempt before it fails. |
| `pubsub-fan-out-to-two-subscribers` | 11 | Driver | Compare `process-job` and `observe-job`; ignore the later `job-completed` hop. |
| `pubsub-batch-publish` | 11 | Driver | The private batch probe publishes two messages from one SDK operation. |
| `deliver-message-without-producer-context` | 11 | Driver | Use a broker-native publish to the isolated redaction-probe topic. The delivery has no producer link. |
| `webhook-service-call-and-publish` | 12 | Built-in | `POST /webhooks/payment/analysis` checks worker and creates a synthetic job. Follow the published message to the separate delivery traces. |
| `reject-unmatched-gateway-route` | 13 | Built-in | `POST /not-a-route` returns 404. There should be no forwarding span. |
| `reject-unknown-gateway-host` | 13 | Driver | The request must reach the supervisor; an upstream ingress rejection produces no Encore trace. |
| `reject-unauthenticated-service-call` | 13 | Driver | Exercise service dispatch only at an isolated supervisor boundary. A public gateway’s 404 is not this case. |
| `retry-after-forward-connection-failure` | 13 | Driver | Requires a runtime that retries forwarding and a controlled transient connection failure. An application HTTP 500 is not this case. |

The two image groups are `edge` (`api`, `jobs`) and `processing`
(`health`, `worker`). The stock gateway must enter through `edge` to
demonstrate both stock webhook placements.

Placement is controlled by the deployer, not by these service manifests.
Use separate rollouts or environments for incompatible placements. If the
deployer cannot place the ingress, gateway or target independently, that
variant cannot be reproduced on that deployment. Verify placement from span
resources, not from the URL or service name alone.

### Pub/Sub variants

- **Request-driven:** submit `POST /jobs` or the analysis webhook. The
  `process-job` subscription runs in `worker.analysis` and updates PostgreSQL.
  The independent `health/observe-job` consumer logs the ID only. Ignore the
  later `job-completed` hop when comparing the first fan-out.
- **Retry:** use an authenticated platform call (or the local workspace
  editor) to POST `{"text":"trace fixture","mode":"retry-once"}` to
  `jobs /internal/demo/jobs`. The worker commits attempt one, fails, and
  completes on redelivery. Follow both attempts and the observer from the
  same publish. The private control is not exposed on either gateway.
- **Push versus pull:** use a push-configured broker subscription for
  `process-job` to exercise real supervisor HTTP receipt and the Worker
  Unix-socket handoff. Repeat on a pull-configured environment to exercise
  consumer-rooted delivery. The app does not set the broker's delivery mode.
- **Batch:** call `jobs POST /internal/redaction/pubsub?mode=batch` privately
  for two synthetic messages from one publish operation.
- **Standalone:** run the local exec `publish` command below. For an
  external publisher without a producer link, use the broker's publisher
  with no trace metadata on the isolated `redaction-probe` topic.

### Rejection and transport retry

Check platform health and allowed CORS preflight separately for absence
of request spans, subject to runtime support.

### Local drivers

```sh
encore exec uv run --project jobs python system-tests/trace_exec.py query
encore exec uv run --project jobs python system-tests/trace_exec.py publish
encore test --services trace-flows
```

These drivers target local infrastructure. Do not count them as deployed
traces or use them to substitute for a platform-authenticated call.

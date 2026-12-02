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

## Scripts

```sh
scripts/examples/local/run --list
scripts/examples/local/local-gateway
scripts/examples/local/system-test

scripts/examples/cloud/run --list
scripts/examples/cloud/public-colocated
scripts/examples/cloud/call-separated
scripts/examples/cloud/mixed
```

`local/` targets the local run and dashboard; `cloud/` defaults to staging
and Encore Cloud. HTTP commands check the expected status and print the
trace URL without retrying mutations. Override `TRACE_API_URL`, `TRACE_STOCK_URL`, `TRACE_ENV`,
`TRACE_DASHBOARD_URL`, or `TRACE_URL_TEMPLATE` (with `{trace_id}`) for a
different environment or trace viewer. Links can precede ingestion.
For publish and mixed flows, follow delivery links from the producer trace.

The two image groups are `edge` (`api`, `jobs`) and `processing`
(`health`, `worker`). The stock gateway must enter through `edge`.
The services in the groups use different Python base images so a deployer
that groups by base image also keeps the two groups apart.

Platform, broker, workspace and failure variants without a built-in driver
accept `--driver /path/to/fixture`. The executable receives the flow name and
must trigger the real operation and write its exact trace ID (or IDs for
linked deliveries), one per line. Keep diagnostics on stderr. These commands
fail rather than substituting an unrelated request.

## Scenario matrix

| Example | Trigger and placement | What to check |
| --- | --- | --- |
| 1. Public, same container | POST the plain webhook to `stock`, with `stock` and `jobs` on the same supervisor. | Ingress → forward → jobs handler; same container ID, different process identities. |
| 2. Public, separate containers | POST `/webhooks/payment/remote` to `stock`; it forwards to `health` in the processing image. | Destination dispatch pair between gateway forwarding and jobs. Destination dispatch does not select a gateway. |
| 3. Service call, same container | Run `call-colocated`: `health` calls its colocated `worker`. | Under `check worker`, inspect the private `GET /healthz` call: source egress only. |
| 4. Service call, separate containers | Run `call-separated`: `jobs` calls `worker` in the processing image. | Source egress → remote dispatch → worker handler. |
| 5. Custom gateway | POST the plain webhook to `api`. Colocate `api` and `jobs` for the shortest path. | The Python gateway runs its request hook (`demo.gateway=api`) and forwards; the jobs handler is a different process. |
| 6. Remote gateway relay | Route the public `stock` host to a supervisor that does not host `stock`; place `stock` with `jobs` on the destination. | Relay on the ingress supervisor, then built-in gateway routing on the destination. Pointing DNS directly at the destination does not exercise a relay. |
| 7. Local public gateway | `encore run`, then POST the plain webhook to the printed gateway URL. | Local daemon proxy, then gateway and jobs according to the selected gateway. |
| 8. Local service call | In that run, POST the analysis webhook. | Private worker call through the run proxy. |
| 9. Platform / cron | Let deployed `reconcile-jobs` run, or use the platform's authenticated cron trigger. For the relay variant, route the platform's request to a non-owning supervisor. | Private `POST /internal/reconcile`; cron trigger metadata, no public gateway. Relay coverage depends on platform routing and runtime instrumentation. |
| 10. Workspace call | Run locally, open the workspace request editor, select service `jobs` and invoke `POST /internal/reconcile` directly. | Daemon dispatch without public gateway ingress. |
| 11. Pub/Sub | See below. | Producer, worker delivery and SQL, retry, and independent fan-out. |
| 12. Mixed | POST the analysis webhook to `stock`; colocate `stock` and `jobs`, split `worker`. | Inspect private HTTP/SQL and publish in the request trace, then the separate delivery traces. The Python HTTP adapter propagates context; an SDK CLIENT span depends on the SDK build. |
| 13. Rejected / failed | POST an absent route on a known gateway. For other branches see below. | No forward on rejection; failed transport attempt has no downstream server span. |
| 14. Exec / tests | Run the local commands below. | Exec has app identity and a PostgreSQL child; system-test driver calls the daemon proxy. Service-local tests do not represent deployed requests. |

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

Use a known gateway for `POST /not-a-route` (404), and a test ingress
that passes an unmapped Host through to the supervisor for the unknown-host
case. An ingress that rejects the host first produces no Encore trace.
Test unauthenticated dispatch only at an isolated supervisor boundary;
a public gateway rejecting an absent route does not test service dispatch.
For the failed-then-successful forward, use a test rollout with controlled
backend availability and a runtime that retries forwarding; an app handler
returning 500 does not create that trace. Check health and allowed CORS
preflight separately for absence of request spans, subject to runtime support.

### Local drivers

```sh
encore exec uv run --project jobs python system-tests/trace_exec.py query
encore exec uv run --project jobs python system-tests/trace_exec.py publish
encore test --services trace-flows
```

These drivers target local infrastructure. Do not count them as deployed
traces or use them to substitute for a platform-authenticated call.

# Centralized logs and trace correlation

## What the services emit

HTTP access logs are structured JSON (zap or slog) with fields:

- `trace_id` and `span_id` when OpenTelemetry has created a span (after `OTELHTTPMiddleware`).
- `request_id` from Chi `middleware.RequestID`.

Gateway and most services use `internal/common.HTTPZapAccessLog` (or `HTTPSlogAccessLog` for auth).

## Shipping logs

Pick one stack and forward container stdout:

| Stack | Typical agent | Query by trace |
|-------|-----------------|----------------|
| **Grafana Loki** | Promtail / Grafana Agent / Alloy | `{service="orders"} \| json \| trace_id="<id>"` |
| **Elastic / OpenSearch** | Filebeat / Fluent Bit | `trace_id.keyword` |
| **Cloud vendor** | CloudWatch / GCP Logging | indexed JSON fields |

## Grafana

Use **Explore** with Loki (or your store) and join traces from Jaeger/Tempo using the same `trace_id`.

## OpenTelemetry

Keep OTLP export to your collector; use **sampling** in production to control volume (`docs/otel-troubleshooting.md`).

Goal: prove that an accepted customer message is never lost, even if the AI worker is SIGKILLed mid-load. Pass/fail lab: keep scope minimal.

Services (all TypeScript, one Dockerfile each, started with docker compose up):
- ingest: Fastify. POST /webhook accepts {id, from, text, timestamp}. Publishes to support.inbound with header Nats-Msg-Id = id. Returns 202 only after the JetStream publish ack, 503 if publish fails, 400 on invalid body. GET /health.
- ai-worker: durable pull consumer ai-worker on support.inbound. Calls Ollama /api/chat. Publishes result to support.replies, or routes to support.escalation on keyword match, or to support.dlq after MAX_DELIVER attempts.
- escalation: durable consumer on support.escalation. Stores cases in NATS KV bucket cases. GET /cases, GET /health.
- Infrastructure: nats:2.10 (-js, file storage volume), jaegertracing/all-in-one (OTLP 4318, UI 16686), ollama/ollama (volume), and a one-shot ollama-pull service.

Stream SUPPORT: subjects support.inbound, support.replies, support.escalation, support.dlq. File storage, limits retention, duplicate window 2 min, max age 24 h.

Consumer ai-worker: explicit ack, ack_wait 60 s, max_deliver 5, max_ack_pending 10. DO NOT set the consumer backoff field (NATS would use its first value as the ack timeout). Retry delays are applied in worker code with msg.nak(delay): 2 s, 5 s, 15 s, 30 s.

Rules:
- JetStream redelivery is the ONLY retry mechanism. No in-process retry loops.
- Every service exports OTLP traces to Jaeger. Trace context is propagated manually through NATS message headers (W3C traceparent). One message = one trace across all services.
- Worker is idempotent: check NATS KV bucket processed before processing; write the id after publishing the result, then ack.
- Worker calls msg.working() every 10 s while waiting on Ollama.
- Optional add-on: dashboard service (port 8080), a read-only live view plus send/replay actions through the real paths. It must never change the durable consumers or the guarantees above.
- Out of scope: real WhatsApp APIs, reply quality, any other UI, Kubernetes, Prometheus/Grafana, OTel Collector, NATS clustering. No Orbit CX branding.
- Pin all image tags. Use @nats-io/jetstream, @nats-io/kv and @nats-io/transport-node (v3 client), opossum, @opentelemetry/sdk-node with the OTLP HTTP trace exporter.

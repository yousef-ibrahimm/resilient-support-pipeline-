# resilient-support-pipeline

A university lab for the Middleware Technology course. The lab tests whether a customer message accepted by a JetStream-backed support pipeline survives a forced AI worker shutdown under load.

See [CLAUDE.md](CLAUDE.md) for the spec.

## Run Phase 1

If `.env` is missing, copy `.env.example` to `.env` before starting Compose. The first run downloads the Ollama model.

```sh
cp .env.example .env
docker compose up -d --build
docker compose ps -a
sh scripts/send-one.sh
```

The webhook returns `202` after JetStream acknowledges the inbound message. Once the worker has processed it, read the latest stored reply and query Jaeger for the trace.

```sh
docker compose exec -T ingest node --input-type=module < scripts/read-reply.mjs
curl -fsS 'http://localhost:16686/api/traces?service=ingest'
```

Find `ingest.publish`, `worker.process`, and `ollama.chat` on the same trace in the API response or the Jaeger UI at [localhost:16686](http://localhost:16686).

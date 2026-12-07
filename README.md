# resilient-support-pipeline

A university lab for the Middleware Technology course. The lab tests whether a customer message accepted by a JetStream-backed support pipeline survives a forced AI worker shutdown under load.

See [CLAUDE.md](CLAUDE.md) for the spec.

## Run the lab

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

Messages that match an escalation keyword appear at [GET /cases](http://localhost:3001/cases). Their Jaeger traces include `escalation.record`. Set `FAIL_RATE` in `.env` and recreate `ai-worker` to exercise delayed JetStream redelivery.

## Inspect and replay dead letters

From the repository root with Node 22, build the shared workspace once before running the host tool.

```sh
npm ci
npm run build -w common
npm run dlq -w tools -- list
npm run dlq -w tools -- replay <seq>
```

By default the tool connects to `nats://localhost:4222`. Set `NATS_URL` in the host shell to override it. The list prints one JSON object per dead letter. Replay uses a fresh NATS message ID and preserves the payload and its original ID, so a replay of an already processed ID is skipped. Dead letters without a readable original ID can be inspected with `list`.

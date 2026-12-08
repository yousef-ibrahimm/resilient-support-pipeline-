# resilient-support-pipeline

This Middleware Technology lab verifies that every customer message accepted by the webhook reaches exactly one terminal outcome during the demo, including when the AI worker is killed under load. The load generator records the IDs that received HTTP 202. The verifier checks those IDs against the retained replies, escalations, and dead letters and reports missing or duplicate outcomes.

## Architecture

```mermaid
flowchart LR
    load["Load generator"] -->|HTTP webhook| ingest["Ingest"]
    ingest -->|Publish and await PubAck| inbound["JetStream · support.inbound"]
    inbound -->|Durable pull| worker["AI worker"]
    worker -->|Chat| ollama["Ollama"]
    ollama -->|Model response| worker
    worker --> replies["JetStream · support.replies"]
    worker --> escalations["JetStream · support.escalation"]
    worker --> dlq["JetStream · support.dlq"]
    escalations --> escalation["Escalation service"]
    escalation --> cases["NATS KV · cases"]
    dlq -->|Manual replay| inbound
    ingest -. OTLP .-> jaeger["Jaeger"]
    worker -. OTLP .-> jaeger
    escalation -. OTLP .-> jaeger
```

Ingest, the worker, and escalation propagate W3C trace context over JetStream. One accepted message can be followed across its service spans and redeliveries in Jaeger.

## Delivery guarantees

- Ingest returns HTTP 202 only after receiving the JetStream publish acknowledgment. The load generator treats those responses as the accepted set.
- JetStream delivers at least once. After a successful reply or escalation publish, the worker writes the message ID to the `processed` KV bucket and acknowledges the input. Redeliveries with a processed ID are acknowledged without repeating the work. Deterministic output IDs cover an interruption between output publication and the KV write within the stream's two-minute deduplication window. Together these mechanisms give effectively-once outcomes within those limits.
- JetStream owns retries. On a transient error the worker sends a delayed NAK, so retry state survives the worker process. The consumer leaves `backoff` unset because its first value would override the 60-second acknowledgment timeout. The worker applies delays of 2, 5, 15, and 30 seconds in code.
- The worker pauses its pulls while the Ollama breaker is open. Pending messages stay on JetStream and keep their delivery attempts until the breaker permits a probe.
- A permanent payload error or an exhausted transient error publishes the original payload to the DLQ before terminating delivery. The verifier counts a later replay outcome in place of its superseded DLQ entry and reports other concurrent terminal outcomes as duplicates.

## Run the lab

Use Docker with Compose v2, Node.js 22 with npm, curl, and a POSIX shell such as Git Bash on Windows. The demos install the host tool dependencies on their first run. Start from the repository root.

```sh
cp .env.example .env
docker compose up -d --build
docker compose ps -a
```

The first start downloads the Ollama model. The `ollama-pull` container exits successfully once the model is available, then Compose starts the worker. Use [Jaeger](http://localhost:16686) to view traces and [GET /cases](http://localhost:3001/cases) to view recorded escalations.

Open the [dashboard](http://localhost:8080) to watch the pipeline live. It shows service health, consumer state, every message with its outcome and a link to its trace, and escalation cases. It can send single messages or bursts through the ingest webhook and replay dead letters. The dashboard is an optional viewer: it reads the stream through an ephemeral ordered consumer and never touches the durable consumers, so the demos and the verifier don't depend on it.

```sh
sh scripts/demo-kill-worker.sh
sh scripts/demo-faults.sh retries
sh scripts/demo-faults.sh outage
```

Run the demos sequentially. The kill demo warms Ollama, then sends 200 messages and kills the worker during the load. The retries demo sends 30 messages with a 30% fault rate and restores the worker configuration when it exits. The outage demo sends 20 messages with Ollama stopped for at least 60 seconds and replays any dead letters from that run.

To run the tools separately, install and build the shared workspace once.

```sh
npm ci
npm run build -w common
run_id=$(npx tsx tools/loadgen.ts --count 200 --rate 20 --escalate-ratio 0.1)
npx tsx tools/verify.ts "$run_id" --wait
npx tsx tools/dlq.ts list
npx tsx tools/dlq.ts replay 123  # Replace 123 with the DLQ sequence.
```

Each run saves its accepted IDs to `runs/<runId>.json`. The verifier polls for up to three minutes with `--wait` and reads the stream without changing consumer state. DLQ replay uses a fresh NATS message ID and preserves the payload and body ID. The host tools use `nats://localhost:4222` by default.

## Screenshots

| Placeholder | Capture |
| --- | --- |
| `docs/screenshots/trace-escalation.png` | Jaeger trace with `ingest.publish`, `worker.process`, and `escalation.record` visible |
| `docs/screenshots/trace-retries.png` | Jaeger trace with a failed `worker.process` attempt, its expanded `retry.scheduled` log, and the later delivery |
| `docs/screenshots/verify-kill-demo.png` | Terminal output with the SIGKILL banner, run ID, `missing: []`, `duplicates: []`, and `PASS` |

## Limitations

The lab uses one NATS node, a small local Ollama model, and keyword-based escalation. The verifier reads retained stream data, so it can only account for outcomes that still exist in the 24-hour retention window. The output publish and KV write are separate operations. A crash between them leaves the two-minute stream deduplication window as the protection against duplicate output.

The full lab requirements are in [CLAUDE.md](CLAUDE.md).

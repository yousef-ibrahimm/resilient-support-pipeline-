import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import type { ServerResponse } from "node:http";
import {
  DeliverPolicy,
  jetstream,
  jetstreamManager,
  type JsMsg,
} from "@nats-io/jetstream";
import { Kvm } from "@nats-io/kv";
import { headers } from "@nats-io/transport-node";
import { connectNats } from "@resilient-support/common/nats";
import {
  DLQ_SUBJECT,
  ensureStream,
  INBOUND_SUBJECT,
  SUPPORT_STREAM,
  WORKER_CONSUMER,
} from "@resilient-support/common/stream-setup";
import Fastify from "fastify";

// Read-only view of the pipeline plus two actions that go through the real paths:
// sending goes through the ingest webhook, replay publishes a DLQ entry back to support.inbound.
const ingestUrl = process.env.INGEST_URL ?? "http://ingest:3000";
const escalationUrl = process.env.ESCALATION_URL ?? "http://escalation:3001";
const ollamaUrl = process.env.OLLAMA_URL ?? "http://ollama:11434";
const natsMonitorUrl = process.env.NATS_MONITOR_URL ?? "http://nats:8222";
const jaegerUiUrl = process.env.JAEGER_UI_URL ?? "http://localhost:16686";
const historySize = 3000;

interface FeedEvent {
  seq: number;
  subject: string;
  time: string;
  id: string | null;
  traceId: string | null;
  from?: string;
  text?: string;
  reply?: string;
  model?: string;
  latencyMs?: number;
  reason?: string;
  error?: string;
  attempts?: number;
  replayOf?: number;
}

const samples = [
  "How can I change my shipping address?",
  "When will my order arrive?",
  "Can I pay with a gift card?",
  "How do I reset my password?",
  "Do you ship internationally?",
  "What is your return policy?",
  "Can I change the size of an item I ordered?",
  "Where can I find my invoice?",
];
const escalationSamples = [
  "I want a refund for my broken order.",
  "Please let me talk to a human.",
  "I want to file a complaint about the delivery.",
  "Can an agent call me back?",
];

function clip(value: unknown, max = 4000): string | undefined {
  return typeof value === "string" ? value.slice(0, max) : undefined;
}

function toEvent(msg: JsMsg): FeedEvent {
  let body: Record<string, unknown> = {};
  try {
    const parsed: unknown = msg.json();
    if (parsed && typeof parsed === "object") body = parsed as Record<string, unknown>;
  } catch {
    // A malformed payload still shows up in the feed, without an id.
  }
  const header = (key: string) => msg.headers?.get(key) || undefined;
  const traceparent = header("traceparent") ?? "";
  const attempts = Number(header("x-attempts"));
  const replayOf = Number(header("x-replayed-dlq-seq"));
  return {
    seq: msg.seq,
    subject: msg.subject,
    time: msg.timestamp,
    id: typeof body.id === "string" && body.id ? body.id : null,
    traceId: /^[\da-f]{2}-([\da-f]{32})-/.exec(traceparent)?.[1] ?? null,
    from: clip(body.from, 200),
    text: clip(body.text),
    reply: clip(body.reply),
    model: clip(body.model, 100),
    latencyMs: typeof body.latencyMs === "number" ? body.latencyMs : undefined,
    reason: clip(body.reason, 100),
    error: header("x-error"),
    attempts: Number.isFinite(attempts) && attempts > 0 ? attempts : undefined,
    replayOf: Number.isFinite(replayOf) && replayOf > 0 ? replayOf : undefined,
  };
}

async function probe(url: string): Promise<boolean> {
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(1500) });
    return response.ok;
  } catch {
    return false;
  }
}

async function natsClientNames(): Promise<Set<string> | null> {
  try {
    const response = await fetch(`${natsMonitorUrl}/connz?limit=1024`, { signal: AbortSignal.timeout(1500) });
    if (!response.ok) return null;
    const body = await response.json() as { connections?: { name?: string }[] };
    return new Set((body.connections ?? []).map((connection) => connection.name ?? ""));
  } catch {
    return null;
  }
}

async function sendToIngest(text: string, from: string): Promise<{ id: string; ok: boolean; status: number }> {
  const id = `ui-${randomUUID()}`;
  try {
    const response = await fetch(`${ingestUrl}/webhook`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      signal: AbortSignal.timeout(10_000),
      body: JSON.stringify({ id, from, text, timestamp: new Date().toISOString() }),
    });
    return { id, ok: response.status === 202, status: response.status };
  } catch {
    return { id, ok: false, status: 0 };
  }
}

export async function run(): Promise<void> {
  const app = Fastify({ logger: { level: "warn" } });
  const clients = new Set<ServerResponse>();
  const history: FeedEvent[] = [];
  let feedStop: (() => void) | undefined;

  const nc = await connectNats("dashboard", async () => {
    feedStop?.();
    for (const client of clients) client.end();
    await app.close();
  });

  try {
    const manager = await jetstreamManager(nc);
    await ensureStream(manager);
    const js = jetstream(nc);
    const kvm = new Kvm(nc);

    // An ordered consumer is ephemeral and keeps no state on the server, so the dashboard
    // never affects the durable consumers the pipeline depends on.
    const { state } = await manager.streams.info(SUPPORT_STREAM);
    const startSeq = Math.max(1, state.first_seq, state.last_seq - historySize + 1);
    const feed = await js.consumers.get(SUPPORT_STREAM, {
      deliver_policy: DeliverPolicy.StartSequence,
      opt_start_seq: startSeq,
    });
    const messages = await feed.consume();
    feedStop = () => messages.stop();
    void (async () => {
      for await (const msg of messages) {
        const event = toEvent(msg);
        history.push(event);
        if (history.length > historySize) history.splice(0, history.length - historySize);
        const frame = `event: message\ndata: ${JSON.stringify(event)}\n\n`;
        for (const client of clients) client.write(frame);
      }
    })().catch((error: unknown) => app.log.error({ err: error }, "Feed stopped"));

    const indexHtml = new URL("../public/index.html", import.meta.url);
    app.get("/", async (_request, reply) => {
      reply.type("text/html; charset=utf-8").header("cache-control", "no-store");
      return readFile(indexHtml);
    });

    app.get("/health", async () => ({ status: "ok" }));

    app.get("/api/config", async () => ({ jaegerUiUrl }));

    app.get("/api/events", (request, reply) => {
      reply.hijack();
      const raw = reply.raw;
      raw.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
        connection: "keep-alive",
      });
      raw.write(`event: snapshot\ndata: ${JSON.stringify(history)}\n\n`);
      clients.add(raw);
      const keepAlive = setInterval(() => raw.write(": keep-alive\n\n"), 15_000);
      request.raw.on("close", () => {
        clearInterval(keepAlive);
        clients.delete(raw);
      });
    });

    app.get("/api/state", async () => {
      const [stream, worker, names, ingest, escalation, ollama, cases, processed] = await Promise.all([
        manager.streams.info(SUPPORT_STREAM, { subjects_filter: "support.>" }),
        manager.consumers.info(SUPPORT_STREAM, WORKER_CONSUMER).catch(() => null),
        natsClientNames(),
        probe(`${ingestUrl}/health`),
        probe(`${escalationUrl}/health`),
        probe(`${ollamaUrl}/api/tags`),
        kvm.open("cases").then((kv) => kv.status()).then((s) => s.values).catch(() => 0),
        kvm.open("processed").then((kv) => kv.status()).then((s) => s.values).catch(() => 0),
      ]);
      const subjects = stream.state.subjects ?? {};
      return {
        services: {
          nats: true,
          ingest,
          aiWorker: names ? names.has("ai-worker") : null,
          ollama,
          escalation,
        },
        stream: {
          inbound: subjects["support.inbound"] ?? 0,
          replies: subjects["support.replies"] ?? 0,
          escalations: subjects["support.escalation"] ?? 0,
          dlq: subjects["support.dlq"] ?? 0,
          bytes: stream.state.bytes,
        },
        worker: worker && {
          pending: worker.num_pending,
          inFlight: worker.num_ack_pending,
          redelivered: worker.num_redelivered,
          waiting: worker.num_waiting,
          maxDeliver: worker.config.max_deliver,
          ackWaitSeconds: Math.round((worker.config.ack_wait ?? 0) / 1e9),
        },
        kv: { cases, processed },
      };
    });

    app.get("/api/cases", async (_request, reply) => {
      try {
        const response = await fetch(`${escalationUrl}/cases`, { signal: AbortSignal.timeout(3000) });
        return reply.code(response.status).send(await response.json());
      } catch {
        return reply.code(503).send({ error: "Escalation service unavailable" });
      }
    });

    app.post<{ Body: { text?: string; from?: string; count?: number; escalateRatio?: number } }>(
      "/api/send",
      {
        schema: {
          body: {
            type: "object",
            additionalProperties: false,
            properties: {
              text: { type: "string", minLength: 1, maxLength: 2000 },
              from: { type: "string", minLength: 1, maxLength: 200 },
              count: { type: "integer", minimum: 1, maximum: 500 },
              escalateRatio: { type: "number", minimum: 0, maximum: 1 },
            },
          },
        },
      },
      async (request) => {
        const { text, from = "dashboard@example.test", count = 1, escalateRatio = 0.1 } = request.body;
        const results: { id: string; ok: boolean; status: number }[] = [];
        // Ten requests at a time keeps a burst visibly flowing without overwhelming ingest.
        for (let start = 0; start < count; start += 10) {
          const batch = Array.from({ length: Math.min(10, count - start) }, (_, offset) => {
            const index = start + offset;
            const escalate = Math.floor((index + 1) * escalateRatio) > Math.floor(index * escalateRatio);
            const pool = escalate ? escalationSamples : samples;
            return sendToIngest(text ?? pool[index % pool.length], from);
          });
          results.push(...await Promise.all(batch));
        }
        return {
          accepted: results.filter((result) => result.ok).length,
          rejected: results.filter((result) => !result.ok).length,
          ids: results.filter((result) => result.ok).map((result) => result.id),
          statuses: [...new Set(results.filter((result) => !result.ok).map((result) => result.status))],
        };
      },
    );

    // Same semantics as tools/dlq.ts replay: fresh Nats-Msg-Id, original payload and trace.
    app.post<{ Params: { seq: string } }>("/api/dlq/:seq/replay", async (request, reply) => {
      const seq = Number(request.params.seq);
      if (!Number.isSafeInteger(seq) || seq < 1) return reply.code(400).send({ error: "Invalid sequence" });
      const message = await manager.streams.getMessage(SUPPORT_STREAM, { seq }).catch(() => null);
      if (!message || message.subject !== DLQ_SUBJECT) {
        return reply.code(404).send({ error: `No DLQ message at sequence ${seq}` });
      }
      let id: unknown;
      try {
        id = message.json<{ id?: unknown }>()?.id;
      } catch {
        id = undefined;
      }
      if (typeof id !== "string" || !id) return reply.code(422).send({ error: "DLQ message has no id" });

      const replayHeaders = headers();
      replayHeaders.set("x-replayed-dlq-seq", String(seq));
      for (const key of ["traceparent", "tracestate"]) {
        const value = message.header.get(key);
        if (value) replayHeaders.set(key, value);
      }
      const msgID = `${id}-replay-${new Date().toISOString()}`;
      const ack = await js.publish(INBOUND_SUBJECT, message.data, { headers: replayHeaders, msgID });
      return { seq: ack.seq, id, msgID };
    });

    await app.listen({ host: "0.0.0.0", port: 8080 });
    const error = await nc.closed();
    if (error) throw error;
  } finally {
    feedStop?.();
    await app.close();
    await nc.close();
  }
}

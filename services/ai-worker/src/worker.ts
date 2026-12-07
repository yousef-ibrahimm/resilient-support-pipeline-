import {
  jetstream,
  jetstreamManager,
  type ConsumerMessages,
  type JetStreamClient,
  type JsMsg,
} from "@nats-io/jetstream";
import { headers } from "@nats-io/transport-node";
import { context, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { connectNats } from "@resilient-support/common/nats";
import {
  ensureConsumer,
  ensureStream,
  REPLIES_SUBJECT,
  SUPPORT_STREAM,
  WORKER_CONSUMER,
} from "@resilient-support/common/stream-setup";
import { extractContext, injectContext } from "@resilient-support/common/tracing";
import type { InboundMessage } from "@resilient-support/common/types";

const tracer = trace.getTracer("ai-worker");
const ollamaUrl = process.env.OLLAMA_URL ?? "http://ollama:11434";
const model = process.env.OLLAMA_MODEL ?? "qwen2.5:0.5b";
const timeoutMs = Number(process.env.LLM_TIMEOUT_MS ?? 30000);
const systemPrompt = "You are a polite customer support assistant. Answer in two sentences.";

async function chat(text: string, msg: JsMsg): Promise<{ reply: string; latencyMs: number }> {
  return tracer.startActiveSpan("ollama.chat", { kind: SpanKind.CLIENT }, async (span) => {
    const startedAt = performance.now();
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), timeoutMs);
    const heartbeat = setInterval(() => msg.working(), 10_000);
    try {
      const response = await fetch(new URL("/api/chat", ollamaUrl), {
        method: "POST",
        headers: { "content-type": "application/json" },
        signal: controller.signal,
        body: JSON.stringify({
          model,
          stream: false,
          messages: [
            { role: "system", content: systemPrompt },
            { role: "user", content: text },
          ],
        }),
      });
      if (!response.ok) throw new Error(`Ollama returned HTTP ${response.status}`);

      const result = await response.json() as { message?: { content?: unknown } };
      const reply = result?.message?.content;
      if (typeof reply !== "string") throw new Error("Ollama response has no reply text");
      return { reply, latencyMs: Math.round(performance.now() - startedAt) };
    } catch (error) {
      span.recordException(error instanceof Error ? error : String(error));
      span.setStatus({ code: SpanStatusCode.ERROR });
      throw error;
    } finally {
      clearTimeout(timeout);
      clearInterval(heartbeat);
      span.end();
    }
  });
}

async function processMessage(js: JetStreamClient, msg: JsMsg): Promise<void> {
  await tracer.startActiveSpan(
    "worker.process",
    { kind: SpanKind.CONSUMER, attributes: { "delivery.count": msg.info.deliveryCount } },
    extractContext(msg),
    async (span) => {
      try {
        const { id, text } = msg.json<InboundMessage>();
        span.setAttribute("message.id", id);
        const { reply, latencyMs } = await chat(text, msg);
        const replyHeaders = headers();
        injectContext(context.active(), replyHeaders);
        await js.publish(REPLIES_SUBJECT, JSON.stringify({ id, reply, model, latencyMs }), {
          headers: replyHeaders,
        });
        msg.ack();
      } catch (error) {
        span.recordException(error instanceof Error ? error : String(error));
        span.setStatus({ code: SpanStatusCode.ERROR });
        console.error(`Processing delivery ${msg.info.deliveryCount} failed`, error);
        msg.nak();
      } finally {
        span.end();
      }
    },
  );
}

export async function run(): Promise<void> {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2_147_483_647) {
    throw new Error("LLM_TIMEOUT_MS must be a positive millisecond timeout");
  }

  let stopping = false;
  let messages: ConsumerMessages | undefined;
  let processing: Promise<void> | undefined;
  const nc = await connectNats(async () => {
    stopping = true;
    messages?.stop();
    await processing;
  });

  try {
    const manager = await jetstreamManager(nc);
    await ensureStream(manager);
    await ensureConsumer(manager);
    const js = jetstream(nc);
    const consumer = await js.consumers.get(SUPPORT_STREAM, WORKER_CONSUMER);
    messages = await consumer.consume({ max_messages: 5 });
    console.log(`Consuming ${SUPPORT_STREAM}/${WORKER_CONSUMER}`);

    for await (const msg of messages) {
      if (stopping) break;
      processing = processMessage(js, msg);
      await processing;
      processing = undefined;
    }
    if (!stopping) throw new Error("JetStream consumption stopped");
  } finally {
    messages?.stop();
    if (stopping) {
      await nc.closed();
    } else {
      await nc.close();
    }
  }
}

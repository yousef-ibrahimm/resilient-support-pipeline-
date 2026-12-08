import { createHash } from "node:crypto";
import { once } from "node:events";
import { jetstream, jetstreamManager, type JetStreamClient, type JsMsg } from "@nats-io/jetstream";
import { Kvm, type KV } from "@nats-io/kv";
import { headers } from "@nats-io/transport-node";
import { context, SpanKind, SpanStatusCode, trace, type Span } from "@opentelemetry/api";
import { connectNats } from "@resilient-support/common/nats";
import {
  DLQ_SUBJECT,
  ensureConsumer,
  ensureStream,
  ESCALATION_SUBJECT,
  REPLIES_SUBJECT,
  SUPPORT_STREAM,
  WORKER_CONSUMER,
} from "@resilient-support/common/stream-setup";
import { extractContext, injectContext } from "@resilient-support/common/tracing";
import { messageKey, type InboundMessage } from "@resilient-support/common/types";
import { isInboundMessage } from "@resilient-support/common/validation";
import { createOllama } from "./ollama.js";

const tracer = trace.getTracer("ai-worker");
const timeoutMs = Number(process.env.LLM_TIMEOUT_MS ?? 30000);
const maxDeliver = Number(process.env.MAX_DELIVER ?? 5);
const failRate = Number(process.env.FAIL_RATE ?? 0);
const retryDelays = [2000, 5000, 15000, 30000];
const keywords = (process.env.ESCALATION_KEYWORDS ?? "human,agent,refund,complaint")
  .split(",")
  .map((word) => word.trim())
  .filter(Boolean)
  .map((word) => word.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
const escalationPattern = keywords.length
  ? new RegExp(`(?<![\\p{L}\\p{N}\\p{M}_])(?:${keywords.join("|")})(?![\\p{L}\\p{N}\\p{M}_])`, "iu")
  : undefined;

class PermanentPayloadError extends Error {}

function readInbound(msg: JsMsg): InboundMessage {
  let payload: unknown;
  try {
    payload = msg.json();
  } catch {
    throw new PermanentPayloadError("Invalid inbound JSON");
  }
  if (!isInboundMessage(payload)) throw new PermanentPayloadError("Invalid inbound payload");
  return payload;
}

async function handleFailure(js: JetStreamClient, msg: JsMsg, span: Span, error: unknown) {
  const attempts = msg.info.deliveryCount;
  const delay = retryDelays[Math.min(attempts - 1, retryDelays.length - 1)];
  const description = error instanceof Error ? error.message : String(error);
  const permanent = error instanceof PermanentPayloadError;
  span.recordException(error instanceof Error ? error : description);
  span.setStatus({ code: SpanStatusCode.ERROR, message: description });
  console.error(`Processing delivery ${attempts} failed: ${description}`, error);

  if (permanent || attempts >= maxDeliver) {
    try {
      const dlqHeaders = headers();
      dlqHeaders.set("x-error", description.replace(/[\r\n]/g, " "));
      dlqHeaders.set("x-attempts", String(attempts));
      dlqHeaders.set("x-failed-at", new Date().toISOString());
      dlqHeaders.set("x-original-subject", msg.subject);
      injectContext(context.active(), dlqHeaders);
      await js.publish(DLQ_SUBJECT, msg.data, { headers: dlqHeaders, msgID: `dlq:${msg.seq}` });
      span.addEvent("dlq.published");
      msg.term();
      return;
    } catch (dlqError) {
      console.error("Could not publish or terminate the DLQ delivery", dlqError);
      span.recordException(dlqError instanceof Error ? dlqError : String(dlqError));
      if (attempts >= maxDeliver) return;
    }
  }

  msg.nak(delay);
  span.addEvent("retry.scheduled", { "retry.delay_ms": delay });
}

async function processMessage(
  js: JetStreamClient,
  processed: KV,
  ollama: ReturnType<typeof createOllama>,
  msg: JsMsg,
): Promise<void> {
  await tracer.startActiveSpan(
    "worker.process",
    { kind: SpanKind.CONSUMER, attributes: { "delivery.count": msg.info.deliveryCount } },
    extractContext(msg),
    async (span) => {
      try {
        const { id, from, text } = readInbound(msg);
        span.setAttribute("message.id", id);
        const key = messageKey(id);
        if ((await processed.get(key))?.operation === "PUT") {
          span.addEvent("duplicate.skipped");
          msg.ack();
          return;
        }

        const resultHeaders = headers();
        injectContext(context.active(), resultHeaders);
        // Cover redelivery between the output PubAck and the KV put within the stream's duplicate window.
        const digest = createHash("sha256").update(id, "utf16le").digest("hex");
        const publishOptions = { headers: resultHeaders, msgID: `worker.result:${digest}` };
        if (escalationPattern?.test(text)) {
          const escalation = { id, from, text, reason: "keyword" };
          await js.publish(ESCALATION_SUBJECT, JSON.stringify(escalation), publishOptions);
        } else {
          if (failRate > 0 && Math.random() < failRate) throw new Error("injected fault");
          const reply = await ollama.chat(text, msg);
          await js.publish(REPLIES_SUBJECT, JSON.stringify({ id, ...reply }), publishOptions);
        }
        await processed.put(key, id);
        msg.ack();
      } catch (error) {
        await handleFailure(js, msg, span, error);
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
  if (!Number.isSafeInteger(maxDeliver) || maxDeliver < 1) {
    throw new Error("MAX_DELIVER must be a positive integer");
  }
  if (!Number.isFinite(failRate) || failRate < 0 || failRate > 1) {
    throw new Error("FAIL_RATE must be between 0 and 1");
  }

  const shutdown = new AbortController();
  let processing: Promise<void> | undefined;
  const nc = await connectNats("ai-worker", async () => {
    shutdown.abort();
    await processing;
  });
  const ollama = createOllama(timeoutMs);

  try {
    const manager = await jetstreamManager(nc);
    await ensureStream(manager);
    await ensureConsumer(manager, maxDeliver);
    const processed = await new Kvm(nc).create("processed", { ttl: 24 * 60 * 60 * 1000 });
    const js = jetstream(nc);
    const consumer = await js.consumers.get(SUPPORT_STREAM, WORKER_CONSUMER);
    console.log(`Consuming ${SUPPORT_STREAM}/${WORKER_CONSUMER}`);

    // Hold one delivery at a time so an open breaker leaves the backlog on JetStream.
    while (!shutdown.signal.aborted) {
      if (ollama.breaker.opened) {
        await once(ollama.breaker, "halfOpen", { signal: shutdown.signal }).catch((error: unknown) => {
          if (!shutdown.signal.aborted) throw error;
        });
        continue;
      }
      const msg = await consumer.next({ expires: 1000 });
      if (msg && !shutdown.signal.aborted) {
        processing = processMessage(js, processed, ollama, msg);
        await processing;
        processing = undefined;
      }
    }
  } catch (error) {
    if (!shutdown.signal.aborted) throw error;
  } finally {
    ollama.breaker.shutdown();
    if (shutdown.signal.aborted) {
      await nc.closed();
    } else {
      await nc.close();
    }
  }
}

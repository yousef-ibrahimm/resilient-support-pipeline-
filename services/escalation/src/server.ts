import { jetstream, jetstreamManager, type ConsumerMessages, type JsMsg } from "@nats-io/jetstream";
import { Kvm, type KV } from "@nats-io/kv";
import { SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { connectNats } from "@resilient-support/common/nats";
import {
  ensureEscalationConsumer,
  ensureStream,
  ESCALATION_CONSUMER,
  SUPPORT_STREAM,
} from "@resilient-support/common/stream-setup";
import { extractContext } from "@resilient-support/common/tracing";
import { messageKey, type EscalationCase } from "@resilient-support/common/types";
import { isEscalationCase } from "@resilient-support/common/validation";
import Fastify from "fastify";

const tracer = trace.getTracer("escalation");

async function recordCase(cases: KV, msg: JsMsg): Promise<void> {
  await tracer.startActiveSpan(
    "escalation.record",
    { kind: SpanKind.CONSUMER },
    extractContext(msg),
    async (span) => {
      try {
        const payload: unknown = msg.json();
        if (!isEscalationCase(payload)) throw new SyntaxError("Invalid escalation payload");
        span.setAttribute("message.id", payload.id);
        await cases.put(messageKey(payload.id), msg.data);
        msg.ack();
      } catch (error) {
        span.recordException(error instanceof Error ? error : String(error));
        span.setStatus({ code: SpanStatusCode.ERROR });
        console.error("Could not record escalation case", error);
        if (error instanceof SyntaxError) {
          msg.term();
        } else {
          msg.nak(2000);
        }
      } finally {
        span.end();
      }
    },
  );
}

export async function run(): Promise<void> {
  const app = Fastify({ logger: true });
  let stopping = false;
  let messages: ConsumerMessages | undefined;
  let processing: Promise<void> | undefined;
  const nc = await connectNats("escalation", async () => {
    stopping = true;
    messages?.stop();
    await Promise.all([app.close(), processing]);
  });

  try {
    const manager = await jetstreamManager(nc);
    await ensureStream(manager);
    await ensureEscalationConsumer(manager);
    const cases = await new Kvm(nc).create("cases");
    const consumer = await jetstream(nc).consumers.get(SUPPORT_STREAM, ESCALATION_CONSUMER);
    messages = await consumer.consume();

    app.get("/health", async (_request, reply) => {
      try {
        await nc.rtt();
        return { status: "ok" };
      } catch {
        return reply.code(503).send({ status: "unavailable" });
      }
    });

    app.get("/cases", async () => {
      const results: EscalationCase[] = [];
      for await (const key of await cases.keys()) {
        const entry = await cases.get(key);
        if (entry?.operation === "PUT") results.push(entry.json<EscalationCase>());
      }
      return results;
    });

    await app.listen({ host: "0.0.0.0", port: 3001 });
    for await (const msg of messages) {
      if (stopping) break;
      processing = recordCase(cases, msg);
      await processing;
      processing = undefined;
    }
    if (!stopping) throw new Error("Escalation consumption stopped");
  } finally {
    messages?.stop();
    if (stopping) {
      await nc.closed();
    } else {
      await app.close();
      await nc.close();
    }
  }
}

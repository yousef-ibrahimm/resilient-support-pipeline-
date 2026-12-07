import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { headers } from "@nats-io/transport-node";
import { context, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { connectNats } from "@resilient-support/common/nats";
import { ensureStream, INBOUND_SUBJECT } from "@resilient-support/common/stream-setup";
import { injectContext } from "@resilient-support/common/tracing";
import type { InboundMessage } from "@resilient-support/common/types";
import Fastify from "fastify";

const tracer = trace.getTracer("ingest");
const webhookSchema = {
  body: {
    type: "object",
    required: ["id", "from", "text", "timestamp"],
    additionalProperties: false,
    properties: {
      id: { type: "string", minLength: 1 },
      from: { type: "string", minLength: 1 },
      text: { type: "string", minLength: 1 },
      timestamp: { type: "string", format: "date-time" },
    },
  },
};

export async function run(): Promise<void> {
  const app = Fastify({
    logger: true,
    ajv: { customOptions: { coerceTypes: false, removeAdditional: false } },
  });
  const nc = await connectNats(() => app.close());

  try {
    await ensureStream(await jetstreamManager(nc));
    const js = jetstream(nc);

    app.get("/health", async (_request, reply) => {
      try {
        await nc.rtt();
        return { status: "ok" };
      } catch {
        return reply.code(503).send({ status: "unavailable" });
      }
    });

    app.post<{ Body: InboundMessage }>(
      "/webhook",
      { schema: webhookSchema },
      async (request, reply) => {
        const message = request.body;
        return tracer.startActiveSpan("ingest.publish", { kind: SpanKind.PRODUCER }, async (span) => {
          try {
            const messageHeaders = headers();
            injectContext(context.active(), messageHeaders);
            messageHeaders.set("Nats-Msg-Id", message.id);
            const ack = await js.publish(INBOUND_SUBJECT, JSON.stringify(message), {
              headers: messageHeaders,
            });
            return reply.code(202).send({ seq: ack.seq, duplicate: ack.duplicate });
          } catch (error) {
            span.recordException(error instanceof Error ? error : String(error));
            span.setStatus({ code: SpanStatusCode.ERROR });
            request.log.error({ err: error }, "JetStream publish failed");
            return reply.code(503).send({ error: "JetStream publish failed" });
          } finally {
            span.end();
          }
        });
      },
    );

    await app.listen({ host: "0.0.0.0", port: 3000 });
    const error = await nc.closed();
    if (error) throw error;
  } finally {
    await app.close();
    await nc.close();
  }
}

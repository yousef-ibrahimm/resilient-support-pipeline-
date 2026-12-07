import { jetstream, jetstreamManager, type StoredMsg } from "@nats-io/jetstream";
import { connect, headers } from "@nats-io/transport-node";
import { DLQ_SUBJECT, INBOUND_SUBJECT, SUPPORT_STREAM } from "@resilient-support/common/stream-setup";

function messageId(message: StoredMsg): string | null {
  try {
    const body = message.json<{ id?: unknown }>();
    return typeof body?.id === "string" && body.id.length ? body.id : null;
  } catch {
    return null;
  }
}

async function run(): Promise<void> {
  const [command, seqArg, ...extra] = process.argv.slice(2);
  const seq = Number(seqArg);
  const list = command === "list" && seqArg === undefined;
  const replay = command === "replay" && /^\d+$/.test(seqArg ?? "") &&
    Number.isSafeInteger(seq) && seq > 0 && !extra.length;
  if (!list && !replay) throw new Error("Usage: tsx tools/dlq.ts list | replay <seq>");

  const nc = await connect({ servers: process.env.NATS_URL ?? "nats://localhost:4222" });
  try {
    const manager = await jetstreamManager(nc);
    if (list) {
      const { state } = await manager.streams.info(SUPPORT_STREAM);
      let nextSeq = state.first_seq;
      while (nextSeq <= state.last_seq) {
        const query = { seq: nextSeq, next_by_subj: DLQ_SUBJECT };
        const message = await manager.streams.getMessage(SUPPORT_STREAM, query);
        if (!message || message.seq > state.last_seq) break;
        if (message.subject !== DLQ_SUBJECT) throw new Error("JetStream did not filter by DLQ subject");
        console.log(JSON.stringify({
          seq: message.seq,
          id: messageId(message),
          "x-error": message.header.get("x-error"),
          "x-attempts": message.header.get("x-attempts"),
        }));
        nextSeq = message.seq + 1;
      }
      return;
    }

    const message = await manager.streams.getMessage(SUPPORT_STREAM, { seq });
    if (!message || message.subject !== DLQ_SUBJECT) throw new Error(`No DLQ message at sequence ${seq}`);
    const id = messageId(message);
    if (!id) throw new Error(`DLQ message ${seq} has no original id to use for replay`);

    const replayHeaders = headers();
    for (const key of ["traceparent", "tracestate"]) {
      const value = message.header.get(key);
      if (value) replayHeaders.set(key, value);
    }
    const msgID = `${id}-replay-${new Date().toISOString()}`;
    const ack = await jetstream(nc).publish(INBOUND_SUBJECT, message.data, {
      headers: replayHeaders,
      msgID,
    });
    console.log(JSON.stringify({ seq: ack.seq, duplicate: ack.duplicate, id, msgID }));
  } finally {
    await nc.drain();
  }
}

try {
  await run();
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
}

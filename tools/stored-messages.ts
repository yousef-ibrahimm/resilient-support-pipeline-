import type { JetStreamManager, StoredMsg } from "@nats-io/jetstream";
import { SUPPORT_STREAM } from "@resilient-support/common/stream-setup";

export async function* storedMessages(
  manager: JetStreamManager,
  subject: string,
  first: number,
  last: number,
): AsyncGenerator<StoredMsg> {
  let seq = first;
  while (seq <= last) {
    const query = { seq, next_by_subj: subject };
    const message = await manager.streams.getMessage(SUPPORT_STREAM, query);
    if (!message || message.seq > last) return;
    if (message.subject !== subject || message.seq < seq) {
      throw new Error(`JetStream returned an unexpected message for ${subject} at sequence ${seq}`);
    }
    yield message;
    seq = message.seq + 1;
  }
}

export function bodyId(message: StoredMsg): string | null {
  try {
    const body = message.json<{ id?: unknown }>();
    return typeof body?.id === "string" && body.id.length ? body.id : null;
  } catch {
    return null;
  }
}

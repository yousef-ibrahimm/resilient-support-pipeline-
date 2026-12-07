import {
  AckPolicy,
  JetStreamApiCodes,
  JetStreamApiError,
  RetentionPolicy,
  StorageType,
  type JetStreamManager,
} from "@nats-io/jetstream";
import { nanos } from "@nats-io/transport-node";

export const SUPPORT_STREAM = "SUPPORT";
export const INBOUND_SUBJECT = "support.inbound";
export const REPLIES_SUBJECT = "support.replies";
export const WORKER_CONSUMER = "ai-worker";

async function ensureResource(
  lookup: () => Promise<unknown>,
  create: () => Promise<unknown>,
  notFoundCode: number,
): Promise<void> {
  try {
    await lookup();
    return;
  } catch (error) {
    if (!(error instanceof JetStreamApiError) || error.code !== notFoundCode) throw error;
  }

  try {
    await create();
  } catch (error) {
    // Another service can create the resource between lookup and creation.
    await lookup().catch(() => { throw error; });
  }
}

export function ensureStream(manager: JetStreamManager): Promise<void> {
  return ensureResource(
    () => manager.streams.info(SUPPORT_STREAM),
    () => manager.streams.add({
      name: SUPPORT_STREAM,
      subjects: [INBOUND_SUBJECT, REPLIES_SUBJECT, "support.escalation", "support.dlq"],
      storage: StorageType.File,
      retention: RetentionPolicy.Limits,
      duplicate_window: nanos(2 * 60 * 1000),
      max_age: nanos(24 * 60 * 60 * 1000),
    }),
    JetStreamApiCodes.StreamNotFound,
  );
}

export function ensureConsumer(manager: JetStreamManager): Promise<void> {
  return ensureResource(
    () => manager.consumers.info(SUPPORT_STREAM, WORKER_CONSUMER),
    () => manager.consumers.add(SUPPORT_STREAM, {
      durable_name: WORKER_CONSUMER,
      filter_subject: INBOUND_SUBJECT,
      ack_policy: AckPolicy.Explicit,
      ack_wait: nanos(60 * 1000),
      max_deliver: 5,
      max_ack_pending: 10,
    }),
    JetStreamApiCodes.ConsumerNotFound,
  );
}

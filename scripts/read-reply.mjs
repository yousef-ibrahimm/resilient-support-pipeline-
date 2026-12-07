import { jetstreamManager } from "@nats-io/jetstream";
import { connect } from "@nats-io/transport-node";
import { REPLIES_SUBJECT, SUPPORT_STREAM } from "@resilient-support/common/stream-setup";

const nc = await connect({ servers: process.env.NATS_URL ?? "nats://nats:4222" });
try {
  const manager = await jetstreamManager(nc);
  const message = await manager.streams.getMessage(SUPPORT_STREAM, {
    last_by_subj: REPLIES_SUBJECT,
  });
  console.log(JSON.stringify(message.json(), null, 2));
} finally {
  await nc.drain();
}

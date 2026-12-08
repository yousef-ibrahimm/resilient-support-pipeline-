import { connect, type NatsConnection } from "@nats-io/transport-node";

export async function connectNats(
  name: string,
  beforeDrain: () => Promise<void>,
): Promise<NatsConnection> {
  const nc = await connect({
    name,
    servers: process.env.NATS_URL ?? "nats://nats:4222",
    waitOnFirstConnect: true,
    maxReconnectAttempts: -1,
  });

  let stopping = false;
  const stop = async () => {
    if (stopping) return;
    stopping = true;
    try {
      await beforeDrain();
    } finally {
      await nc.drain();
    }
  };
  const onSignal = () => {
    void stop().catch(async (error: unknown) => {
      console.error("Graceful shutdown failed", error);
      process.exitCode = 1;
      await nc.close();
    });
  };
  process.on("SIGTERM", onSignal);
  process.on("SIGINT", onSignal);
  void nc.closed().then(() => {
    process.off("SIGTERM", onSignal);
    process.off("SIGINT", onSignal);
  });

  return nc;
}

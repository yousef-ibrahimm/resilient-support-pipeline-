import { startTracing } from "@resilient-support/common/tracing";

const tracing = startTracing("ingest");
try {
  const { run } = await import("./server.js");
  await run();
} finally {
  await tracing.shutdown();
}

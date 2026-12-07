import { startTracing } from "@resilient-support/common/tracing";

const tracing = startTracing("ai-worker");
try {
  const { run } = await import("./worker.js");
  await run();
} finally {
  await tracing.shutdown();
}

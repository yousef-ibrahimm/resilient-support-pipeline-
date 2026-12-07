import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";

async function run(): Promise<void> {
  const { values } = parseArgs({
    options: {
      count: { type: "string", default: "200" },
      rate: { type: "string", default: "20" },
      "escalate-ratio": { type: "string", default: "0.1" },
    },
  });
  const count = Number(values.count);
  const rate = Number(values.rate);
  const ratio = Number(values["escalate-ratio"]);
  if (!Number.isSafeInteger(count) || count < 1) throw new Error("--count must be a positive integer");
  if (!Number.isFinite(rate) || rate <= 0) throw new Error("--rate must be positive");
  if (!Number.isFinite(ratio) || ratio < 0 || ratio > 1) {
    throw new Error("--escalate-ratio must be between 0 and 1");
  }

  const runId = randomUUID();
  const deliveries: Promise<string | null>[] = [];
  const start = performance.now();
  for (let index = 0; index < count; index++) {
    const remaining = start + index * 1000 / rate - performance.now();
    if (remaining > 0) await sleep(remaining);

    const id = `run-${runId}-${index + 1}`;
    const escalate = Math.floor((index + 1) * ratio) > Math.floor(index * ratio);
    deliveries.push(send(id, escalate));
  }

  const ids = (await Promise.all(deliveries)).filter((id) => id !== null);
  const runs = new URL("../runs/", import.meta.url);
  await mkdir(runs, { recursive: true });
  await writeFile(new URL(`${runId}.json`, runs), JSON.stringify({ runId, ids }, null, 2) + "\n", { flag: "wx" });
  console.error(`Accepted ${ids.length}/${count} webhooks`);
  console.log(runId);
  if (!ids.length) process.exitCode = 1;
}

async function send(id: string, escalate: boolean): Promise<string | null> {
  try {
    const response = await fetch("http://localhost:3000/webhook", {
      method: "POST",
      headers: { "content-type": "application/json" },
      signal: AbortSignal.timeout(10_000),
      body: JSON.stringify({
        id,
        from: "loadgen@example.test",
        text: escalate ? "I want a refund." : "Reply with only the word OK.",
        timestamp: new Date().toISOString(),
      }),
    });
    await response.arrayBuffer().catch(() => undefined);
    if (response.status === 202) return id;
    console.error(`${id} returned HTTP ${response.status}`);
  } catch (error) {
    console.error(`${id} did not return HTTP 202`, error);
  }
  return null;
}

await run().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
});

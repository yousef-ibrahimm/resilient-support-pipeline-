import { readFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";
import { connect } from "@nats-io/transport-node";
import {
  DLQ_SUBJECT,
  ESCALATION_SUBJECT,
  INBOUND_SUBJECT,
  REPLIES_SUBJECT,
  SUPPORT_STREAM,
  WORKER_CONSUMER,
} from "@resilient-support/common/stream-setup";
import { bodyId, storedMessages } from "./stored-messages.js";

const terminalSubjects = [REPLIES_SUBJECT, ESCALATION_SUBJECT, DLQ_SUBJECT] as const;
type Terminal = {
  subject: typeof terminalSubjects[number];
  seq: number;
  sourceSeq: string;
};

async function waitForWorker(manager: JetStreamManager): Promise<void> {
  const deadline = performance.now() + 180_000;
  while (performance.now() < deadline) {
    const info = await manager.consumers.info(SUPPORT_STREAM, WORKER_CONSUMER);
    if (info.num_pending === 0 && info.num_ack_pending === 0) return;
    await sleep(Math.min(1000, Math.max(0, deadline - performance.now())));
  }
  console.error("Worker still had pending messages after three minutes. Counting the stored outcomes.");
}

async function resolvedDeadLetters(
  manager: JetStreamManager,
  terminals: Map<string, Terminal[]>,
  first: number,
  last: number,
): Promise<Set<number>> {
  const candidates = new Map(
    [...terminals].filter(([, results]) => results.length > 1 && results[0].subject === DLQ_SUBJECT),
  );
  const superseded = new Set<number>();
  const matched = new Set<number>();
  if (!candidates.size) return superseded;

  for await (const inbound of storedMessages(manager, INBOUND_SUBJECT, first, last)) {
    const id = bodyId(inbound);
    const results = id ? candidates.get(id) : undefined;
    if (!results || !inbound.header.get("Nats-Msg-Id").startsWith(`${id}-replay-`)) continue;

    // Older replays lack the source header. The preceding dead letter then identifies the attempt.
    const reference = inbound.header.get("x-replayed-dlq-seq");
    const deadLetter = results.filter((result) =>
      result.subject === DLQ_SUBJECT && result.seq < inbound.seq &&
      (!reference || String(result.seq) === reference)).at(-1);
    if (!deadLetter || superseded.has(deadLetter.seq)) continue;

    const replacement = results.find((result) =>
      result.seq > inbound.seq && !matched.has(result.seq) &&
      (result.subject !== DLQ_SUBJECT || result.sourceSeq === `dlq:${inbound.seq}`));
    if (replacement) {
      superseded.add(deadLetter.seq);
      matched.add(replacement.seq);
    }
  }
  return superseded;
}

async function run(): Promise<void> {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: { wait: { type: "boolean" } },
  });
  const [runId] = positionals;
  if (positionals.length !== 1 || !/^[a-zA-Z0-9_-]+$/.test(runId)) {
    throw new Error("Usage: tsx tools/verify.ts <runId> [--wait]");
  }

  const record = JSON.parse(await readFile(new URL(`../runs/${runId}.json`, import.meta.url), "utf8")) as {
    runId?: unknown;
    ids?: unknown;
  };
  if (record?.runId !== runId || !Array.isArray(record.ids) ||
      !record.ids.every((id) => typeof id === "string" && id.startsWith(`run-${runId}-`))) {
    throw new Error(`Invalid run record for ${runId}`);
  }
  const terminals = new Map<string, Terminal[]>(record.ids.map((id: string) => [id, []]));
  if (terminals.size !== record.ids.length) throw new Error("Run record contains repeated IDs");

  const nc = await connect({ servers: process.env.NATS_URL ?? "nats://localhost:4222" });
  try {
    const manager = await jetstreamManager(nc);
    if (values.wait) await waitForWorker(manager);
    const { state } = await manager.streams.info(SUPPORT_STREAM);
    await Promise.all(terminalSubjects.map(async (subject) => {
      for await (const message of storedMessages(manager, subject, state.first_seq, state.last_seq)) {
        const id = bodyId(message);
        if (id) terminals.get(id)?.push({ subject, seq: message.seq, sourceSeq: message.header.get("Nats-Msg-Id") });
      }
    }));
    for (const results of terminals.values()) results.sort((left, right) => left.seq - right.seq);
    const superseded = await resolvedDeadLetters(manager, terminals, state.first_seq, state.last_seq);
    const counts = { [REPLIES_SUBJECT]: 0, [ESCALATION_SUBJECT]: 0, [DLQ_SUBJECT]: 0 };
    const missing: string[] = [];
    const duplicates: string[] = [];
    for (const [id, results] of terminals) {
      const current = results.filter((result) => !superseded.has(result.seq));
      if (!current.length) missing.push(id);
      if (current.length > 1) duplicates.push(id);
      for (const result of current) counts[result.subject]++;
    }
    console.log(`sent: ${terminals.size}`);
    console.log(`replied: ${counts[REPLIES_SUBJECT]}`);
    console.log(`escalated: ${counts[ESCALATION_SUBJECT]}`);
    console.log(`dlq: ${counts[DLQ_SUBJECT]}`);
    console.log(`missing: ${JSON.stringify(missing)}`);
    console.log(`duplicates: ${JSON.stringify(duplicates)}`);
    const failed = missing.length > 0 || duplicates.length > 0;
    console.log(failed ? "FAIL" : "PASS");
    if (failed) process.exitCode = 1;
  } finally {
    await nc.drain();
  }
}

await run().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
});

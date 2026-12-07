import { SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import type { JsMsg } from "@nats-io/jetstream";
import CircuitBreaker from "opossum";

const tracer = trace.getTracer("ai-worker");
const ollamaUrl = process.env.OLLAMA_URL ?? "http://ollama:11434";
const model = process.env.OLLAMA_MODEL ?? "qwen2.5:0.5b";
const systemPrompt = "You are a polite customer support assistant. Answer in two sentences.";

async function requestReply(text: string, signal: AbortSignal): Promise<string> {
  const response = await fetch(new URL("/api/chat", ollamaUrl), {
    method: "POST",
    headers: { "content-type": "application/json" },
    signal,
    body: JSON.stringify({
      model,
      stream: false,
      messages: [
        { role: "system", content: systemPrompt },
        { role: "user", content: text },
      ],
    }),
  });
  if (!response.ok) throw new Error(`Ollama returned HTTP ${response.status}`);

  const result = await response.json() as { message?: { content?: unknown } };
  const reply = result?.message?.content;
  if (typeof reply !== "string") throw new Error("Ollama response has no reply text");
  return reply;
}

export function createOllama(timeout: number) {
  const breaker = new CircuitBreaker(requestReply, {
    timeout,
    errorThresholdPercentage: 50,
    resetTimeout: 15_000,
    volumeThreshold: 3,
    // Keep three serial calls in the rolling window even when each one times out.
    rollingCountTimeout: Math.max(10_000, timeout * 4),
  });

  let probePending = false;
  breaker.on("open", () => {
    console.warn("Ollama breaker open; pausing JetStream pulls");
    trace.getActiveSpan()?.addEvent("breaker.open");
  });
  breaker.on("halfOpen", () => {
    console.info("Ollama breaker halfOpen; resuming JetStream pulls");
    // The timer fires between requests. Record the event on the next probe span.
    probePending = true;
  });
  breaker.on("close", () => {
    console.info("Ollama breaker close");
    trace.getActiveSpan()?.addEvent("breaker.close");
  });

  const chat = (text: string, msg: JsMsg) =>
    tracer.startActiveSpan("ollama.chat", { kind: SpanKind.CLIENT }, async (span) => {
      const startedAt = performance.now();
      const controller = new AbortController();
      const heartbeat = setInterval(() => msg.working(), 10_000);
      if (probePending) {
        span.addEvent("breaker.halfOpen");
        probePending = false;
      }

      try {
        const reply = await breaker.fire(text, controller.signal);
        return { reply, model, latencyMs: Math.round(performance.now() - startedAt) };
      } catch (error) {
        span.recordException(error instanceof Error ? error : String(error));
        span.setStatus({ code: SpanStatusCode.ERROR });
        throw error;
      } finally {
        controller.abort();
        clearInterval(heartbeat);
        span.end();
      }
    });

  return { breaker, chat };
}

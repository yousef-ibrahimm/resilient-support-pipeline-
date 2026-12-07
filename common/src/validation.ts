import { Ajv } from "ajv";
import addFormats = require("ajv-formats");
import type { EscalationCase, InboundMessage } from "./types.js";

const nonEmptyString = { type: "string", minLength: 1 };
const messageFields = { id: nonEmptyString, from: nonEmptyString, text: nonEmptyString };

export const inboundMessageSchema = {
  type: "object",
  required: ["id", "from", "text", "timestamp"],
  additionalProperties: false,
  properties: { ...messageFields, timestamp: { type: "string", format: "date-time" } },
};

const validator = new Ajv();
addFormats.default(validator);
export const isInboundMessage = validator.compile<InboundMessage>(inboundMessageSchema);
export const isEscalationCase = validator.compile<EscalationCase>({
  type: "object",
  required: ["id", "from", "text", "reason"],
  additionalProperties: false,
  properties: { ...messageFields, reason: { const: "keyword" } },
});

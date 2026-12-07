export interface InboundMessage {
  id: string;
  from: string;
  text: string;
  timestamp: string;
}

export interface EscalationCase {
  id: string;
  from: string;
  text: string;
  reason: "keyword";
}

export function messageKey(id: string): string {
  const prefix = "_encoded_";
  if (!id.startsWith(prefix) && /^[A-Za-z0-9_=/\-]+(?:\.[A-Za-z0-9_=/\-]+)*$/.test(id)) {
    return id;
  }
  return prefix + Buffer.from(id, "utf16le").toString("base64url");
}

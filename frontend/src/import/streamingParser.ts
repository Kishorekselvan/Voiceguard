import { JSONParser } from "@streamparser/json";

export type ImportFormat = "json" | "jsonl" | "ndjson";

export interface ParseErrorItem {
  index: number;
  line?: number;
  event_id?: string;
  call_id?: string;
  error: string;
}

export interface ParsedValidRecord {
  index: number;
  line?: number;
  record: Record<string, unknown>;
}

const ALLOWED_META_KEYS = new Set([
  "channel",
  "source",
  "lang",
  "benchmark",
  "dataset",
  "raw_tag",
  "mapped_policies",
  "audio_segment",
  "extensions",
]);

const FORBIDDEN_META_KEYS = new Set([
  "verification_status",
  "kyc_status",
  "verification_session_id",
  "verification_generation",
  "verification_expires_at",
  "verified",
  "handover_completed",
  "handover_initiated",
  "handover_accepted",
  "handover_failed",
  "agent_transfer_authorized",
]);

export function detectImportFormat(filename: string, rawText?: string): ImportFormat {
  const lower = filename.trim().toLowerCase();
  if (lower.endsWith(".jsonl")) return "jsonl";
  if (lower.endsWith(".ndjson")) return "ndjson";
  if (lower.endsWith(".json")) return "json";
  const trimmed = (rawText || "").trimStart();
  if (trimmed.startsWith("[")) return "json";
  return "ndjson";
}

export function validateTranscriptRecord(
  rawObj: unknown,
  index: number,
  line?: number
): { valid: true; item: ParsedValidRecord } | { valid: false; error: ParseErrorItem } {
  if (!rawObj || typeof rawObj !== "object" || Array.isArray(rawObj)) {
    return {
      valid: false,
      error: { index, line, error: "Record must be a JSON object." },
    };
  }
  const obj = rawObj as Record<string, unknown>;
  const eventId = typeof obj.event_id === "string" ? obj.event_id.trim() : "";
  const callId = typeof obj.call_id === "string" ? obj.call_id.trim() : "";
  const agentId = typeof obj.agent_id === "string" ? obj.agent_id.trim() : "";

  if (!eventId || eventId.length > 128) {
    return { valid: false, error: { index, line, event_id: eventId || undefined, call_id: callId || undefined, error: "Missing or invalid event_id." } };
  }
  if (!callId || callId.length > 128) {
    return { valid: false, error: { index, line, event_id: eventId, error: "Missing or invalid call_id." } };
  }
  if (!agentId || agentId.length > 128) {
    return { valid: false, error: { index, line, event_id: eventId, call_id: callId, error: "Missing or invalid agent_id." } };
  }

  if (typeof obj.timestamp !== "string" || Number.isNaN(Date.parse(obj.timestamp))) {
    return { valid: false, error: { index, line, event_id: eventId, call_id: callId, error: "Missing or invalid ISO-8601 timestamp." } };
  }

  const seq = obj.sequence_number;
  if (typeof seq !== "number" || !Number.isInteger(seq) || seq < 1) {
    return { valid: false, error: { index, line, event_id: eventId, call_id: callId, error: "sequence_number must be an integer >= 1." } };
  }

  const speaker = typeof obj.speaker === "string" ? obj.speaker.trim().toLowerCase() : "";
  if (speaker !== "agent" && speaker !== "customer") {
    return { valid: false, error: { index, line, event_id: eventId, call_id: callId, error: "speaker must be 'agent' or 'customer'." } };
  }

  const text = typeof obj.text === "string" ? obj.text : "";
  if (!text.trim() || text.length > 20000) {
    return { valid: false, error: { index, line, event_id: eventId, call_id: callId, error: "text must be 1..20,000 non-blank characters." } };
  }

  if (obj.metadata !== undefined) {
    if (!obj.metadata || typeof obj.metadata !== "object" || Array.isArray(obj.metadata)) {
      return { valid: false, error: { index, line, event_id: eventId, call_id: callId, error: "metadata must be a JSON object." } };
    }
    const meta = obj.metadata as Record<string, unknown>;
    for (const k of Object.keys(meta)) {
      if (FORBIDDEN_META_KEYS.has(k.trim().toLowerCase())) {
        return {
          valid: false,
          error: { index, line, event_id: eventId, call_id: callId, error: `Forbidden workflow control key '${k}' in metadata.` },
        };
      }
      if (!ALLOWED_META_KEYS.has(k)) {
        return {
          valid: false,
          error: { index, line, event_id: eventId, call_id: callId, error: `Unsupported metadata key '${k}'.` },
        };
      }
    }
    const metaBytes = new TextEncoder().encode(JSON.stringify(meta)).byteLength;
    if (metaBytes > 4096) {
      return {
        valid: false,
        error: { index, line, event_id: eventId, call_id: callId, error: `metadata exceeds 4096 bytes (${metaBytes}).` },
      };
    }
  }

  return {
    valid: true,
    item: { index, line, record: obj },
  };
}

export interface StreamCallbacks {
  onRecord: (item: ParsedValidRecord) => Promise<void> | void;
  onErrorRecord: (err: ParseErrorItem) => Promise<void> | void;
  isCancelled?: () => boolean;
}

/**
 * Incrementally parse a top-level JSON array `[ ... ]` from byte chunks
 * using @streamparser/json with keepStack=false (no full-file JSON.parse).
 */
export async function parseJsonArrayStream(
  chunks: AsyncIterable<Uint8Array>,
  callbacks: StreamCallbacks
): Promise<{ parsedCount: number }> {
  const parser = new JSONParser({ paths: ["$.*"], keepStack: false });
  let firstCharChecked = false;
  let recordIndex = 0;
  let closedProperly = false;
  const emittedQueue: Array<{ value: unknown }> = [];
  let parserError: Error | null = null;

  parser.onValue = ({ value }) => {
    emittedQueue.push({ value });
  };
  parser.onEnd = () => {
    closedProperly = true;
  };
  parser.onError = (err) => {
    parserError = err instanceof Error ? err : new Error(String(err));
  };

  const drainQueue = async () => {
    while (emittedQueue.length > 0) {
      if (callbacks.isCancelled?.()) return;
      const next = emittedQueue.shift()!;
      recordIndex += 1;
      const res = validateTranscriptRecord(next.value, recordIndex);
      if (res.valid) {
        await callbacks.onRecord(res.item);
      } else {
        await callbacks.onErrorRecord(res.error);
      }
    }
  };

  const decoder = new TextDecoder("utf-8");

  for await (const chunk of chunks) {
    if (callbacks.isCancelled?.()) {
      return { parsedCount: recordIndex };
    }
    const textChunk = decoder.decode(chunk, { stream: true });
    if (!firstCharChecked) {
      const trimmed = textChunk.trimStart();
      if (trimmed.length > 0) {
        firstCharChecked = true;
        if (trimmed[0] === "{") {
          throw new Error("Invalid top-level JSON object; expected a top-level JSON array [...].");
        }
        if (trimmed[0] !== "[") {
          throw new Error("Invalid JSON; expected a top-level JSON array [...].");
        }
      }
    }

    parser.write(textChunk);
    if (parserError) {
      throw parserError;
    }
    await drainQueue();
  }

  if (callbacks.isCancelled?.()) {
    return { parsedCount: recordIndex };
  }

  const tail = decoder.decode();
  if (tail) {
    if (!firstCharChecked) {
      const trimmed = tail.trimStart();
      if (trimmed.length > 0) {
        firstCharChecked = true;
        if (trimmed[0] === "{") {
          throw new Error("Invalid top-level JSON object; expected a top-level JSON array [...].");
        }
        if (trimmed[0] !== "[") {
          throw new Error("Invalid JSON; expected a top-level JSON array [...].");
        }
      }
    }
    parser.write(tail);
    if (parserError) throw parserError;
    await drainQueue();
  }

  if (!firstCharChecked) {
    throw new Error("Empty JSON input; expected a top-level JSON array [...].");
  }

  if (!closedProperly) {
    parser.end();
  }
  if (parserError) {
    throw parserError;
  }
  await drainQueue();

  if (!closedProperly) {
    throw new Error("Truncated or incomplete JSON array (missing closing ']').");
  }

  return { parsedCount: recordIndex };
}

/**
 * Incrementally parse JSONL / NDJSON from byte chunks with UTF-8 boundary handling,
 * LF/CRLF support, and per-line error reporting.
 * Empty/whitespace-only lines are skipped.
 */
export async function parseNdjsonStream(
  chunks: AsyncIterable<Uint8Array>,
  callbacks: StreamCallbacks,
  maxLineBytes = 65536
): Promise<{ parsedCount: number }> {
  const decoder = new TextDecoder("utf-8");
  const encoder = new TextEncoder();
  let leftover = "";
  let lineNo = 0;
  let parsedCount = 0;

  const processLine = async (rawLine: string) => {
    lineNo += 1;
    const trimmed = rawLine.trim();
    if (!trimmed) return;

    const lineBytes = encoder.encode(rawLine).byteLength;
    if (lineBytes > maxLineBytes) {
      parsedCount += 1;
      await callbacks.onErrorRecord({
        index: parsedCount,
        line: lineNo,
        error: `Line ${lineNo} exceeds max line size (${lineBytes} > ${maxLineBytes} bytes).`,
      });
      return;
    }

    parsedCount += 1;
    let parsedObj: unknown;
    try {
      parsedObj = JSON.parse(trimmed);
    } catch (err) {
      await callbacks.onErrorRecord({
        index: parsedCount,
        line: lineNo,
        error: `Malformed JSON on line ${lineNo}: ${err instanceof Error ? err.message : String(err)}`,
      });
      return;
    }

    const res = validateTranscriptRecord(parsedObj, parsedCount, lineNo);
    if (res.valid) {
      await callbacks.onRecord(res.item);
    } else {
      await callbacks.onErrorRecord(res.error);
    }
  };

  for await (const chunk of chunks) {
    if (callbacks.isCancelled?.()) {
      return { parsedCount };
    }
    leftover += decoder.decode(chunk, { stream: true });
    const parts = leftover.split(/\r?\n/);
    leftover = parts.pop() ?? "";
    for (const part of parts) {
      if (callbacks.isCancelled?.()) return { parsedCount };
      await processLine(part);
    }
  }

  if (callbacks.isCancelled?.()) {
    return { parsedCount };
  }

  leftover += decoder.decode();
  if (leftover.trim().length > 0) {
    await processLine(leftover);
  }

  return { parsedCount };
}

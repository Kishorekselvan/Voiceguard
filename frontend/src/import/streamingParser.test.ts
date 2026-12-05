import { describe, expect, it } from "vitest";
import {
  detectImportFormat,
  parseJsonArrayStream,
  parseNdjsonStream,
  type ParseErrorItem,
  type ParsedValidRecord,
} from "./streamingParser";

function makeRecord(idx: number, overrides: Record<string, unknown> = {}) {
  return {
    event_id: `ev-${idx}`,
    call_id: `call-${Math.floor(idx / 5)}`,
    agent_id: "ag-1",
    timestamp: "2026-12-05T00:00:00Z",
    sequence_number: (idx % 5) + 1,
    speaker: idx % 2 === 0 ? "agent" : "customer",
    text: `Turn ${idx} hello`,
    metadata: { channel: "voice" },
    ...overrides,
  };
}

async function* bytesInChunks(bytes: Uint8Array, chunkSize: number): AsyncIterable<Uint8Array> {
  for (let i = 0; i < bytes.byteLength; i += chunkSize) {
    yield bytes.subarray(i, i + chunkSize);
  }
}

describe("streamingParser — JSON array & JSONL/NDJSON", () => {
  it("parses small valid JSON array", async () => {
    const payload = JSON.stringify([makeRecord(1), makeRecord(2)]);
    const bytes = new TextEncoder().encode(payload);
    const records: ParsedValidRecord[] = [];
    const errors: ParseErrorItem[] = [];

    await parseJsonArrayStream(bytesInChunks(bytes, 64), {
      onRecord: (r) => { records.push(r); },
      onErrorRecord: (e) => { errors.push(e); },
    });

    expect(records).toHaveLength(2);
    expect(errors).toHaveLength(0);
    expect(records[0].record.event_id).toBe("ev-1");
  });

  it("handles tokens, escaped quotes, backslashes, nested metadata, multiline, and split UTF-8 across 5-byte chunks", async () => {
    const complex = makeRecord(1, {
      text: 'Line1\nShe said "hi" \\ path 🚀 नमस्ते',
      metadata: { channel: "voice", extensions: { nested: [1, { k: "v" }] } },
    });
    const bytes = new TextEncoder().encode(JSON.stringify([complex]));
    const records: ParsedValidRecord[] = [];
    const errors: ParseErrorItem[] = [];

    // 5-byte chunks deliberately split multi-byte UTF-8 sequences and JSON tokens
    await parseJsonArrayStream(bytesInChunks(bytes, 5), {
      onRecord: (r) => { records.push(r); },
      onErrorRecord: (e) => { errors.push(e); },
    });

    expect(errors).toHaveLength(0);
    expect(records).toHaveLength(1);
    expect(records[0].record.text).toBe('Line1\nShe said "hi" \\ path 🚀 नमस्ते');
  });

  it("handles empty JSON array []", async () => {
    const bytes = new TextEncoder().encode("[]");
    const records: ParsedValidRecord[] = [];
    const errors: ParseErrorItem[] = [];
    await parseJsonArrayStream(bytesInChunks(bytes, 2), {
      onRecord: (r) => { records.push(r); },
      onErrorRecord: (e) => { errors.push(e); },
    });
    expect(records).toHaveLength(0);
    expect(errors).toHaveLength(0);
  });

  it("rejects invalid top-level JSON object", async () => {
    const bytes = new TextEncoder().encode(JSON.stringify(makeRecord(1)));
    await expect(
      parseJsonArrayStream(bytesInChunks(bytes, 16), {
        onRecord: () => {},
        onErrorRecord: () => {},
      })
    ).rejects.toThrow(/top-level JSON array/i);
  });

  it("detects truncated JSON array / missing closing bracket", async () => {
    const bytes = new TextEncoder().encode('[{"event_id":"ev-1","call_id":"c1"');
    await expect(
      parseJsonArrayStream(bytesInChunks(bytes, 10), {
        onRecord: () => {},
        onErrorRecord: () => {},
      })
    ).rejects.toThrow();
  });

  it("detects malformed object in JSON array", async () => {
    const bytes = new TextEncoder().encode('[{"event_id":"ev-1", bad}]');
    await expect(
      parseJsonArrayStream(bytesInChunks(bytes, 8), {
        onRecord: () => {},
        onErrorRecord: () => {},
      })
    ).rejects.toThrow();
  });

  it("parses empty JSONL, LF/CRLF, final line without newline, empty lines, and malformed lines between valid lines", async () => {
    const emptyBytes = new TextEncoder().encode("");
    const emptyRecs: ParsedValidRecord[] = [];
    await parseNdjsonStream(bytesInChunks(emptyBytes, 8), {
      onRecord: (r) => { emptyRecs.push(r); },
      onErrorRecord: () => {},
    });
    expect(emptyRecs).toHaveLength(0);

    const mixed = [
      JSON.stringify(makeRecord(1)),
      "",
      "   ",
      "{malformed-line",
      JSON.stringify(makeRecord(2)),
    ].join("\r\n") + "\n" + JSON.stringify(makeRecord(3)); // no trailing newline

    const bytes = new TextEncoder().encode(mixed);
    const records: ParsedValidRecord[] = [];
    const errors: ParseErrorItem[] = [];

    // 7-byte chunks split CRLF and UTF-8
    await parseNdjsonStream(bytesInChunks(bytes, 7), {
      onRecord: (r) => { records.push(r); },
      onErrorRecord: (e) => { errors.push(e); },
    });

    expect(records).toHaveLength(3);
    expect(errors).toHaveLength(1);
    expect(errors[0].line).toBe(4);
  });

  it("handles very long valid record and rejects line exceeding maxLineBytes", async () => {
    const longRec = makeRecord(1, { text: "a".repeat(19000) });
    const bytes = new TextEncoder().encode(JSON.stringify(longRec) + "\n");
    const records: ParsedValidRecord[] = [];
    const errors: ParseErrorItem[] = [];
    await parseNdjsonStream(bytesInChunks(bytes, 1024), {
      onRecord: (r) => { records.push(r); },
      onErrorRecord: (e) => { errors.push(e); },
    });
    expect(records).toHaveLength(1);
    expect(errors).toHaveLength(0);

    // Exceed maxLineBytes
    const overErrs: ParseErrorItem[] = [];
    await parseNdjsonStream(bytesInChunks(bytes, 1024), {
      onRecord: () => {},
      onErrorRecord: (e) => { overErrs.push(e); },
    }, 2048);
    expect(overErrs).toHaveLength(1);
  });

  it("supports cancellation mid-stream", async () => {
    const lines = Array.from({ length: 100 }, (_, i) => JSON.stringify(makeRecord(i))).join("\n");
    const bytes = new TextEncoder().encode(lines);
    let cancelled = false;
    const records: ParsedValidRecord[] = [];

    await parseNdjsonStream(bytesInChunks(bytes, 128), {
      isCancelled: () => cancelled,
      onRecord: (r) => {
        records.push(r);
        if (records.length >= 10) cancelled = true;
      },
      onErrorRecord: () => {},
    });

    expect(records.length).toBeLessThan(20);
  });

  it("streams 100,000 generated JSON array records without retaining them in memory", async () => {
    const encoder = new TextEncoder();
    async function* generate100kJsonArray(): AsyncIterable<Uint8Array> {
      yield encoder.encode("[");
      const chunkCount = 1000;
      const perChunk = 100;
      for (let c = 0; c < chunkCount; c++) {
        const parts: string[] = [];
        for (let j = 0; j < perChunk; j++) {
          const idx = c * perChunk + j;
          const prefix = idx === 0 ? "" : ",";
          parts.push(prefix + JSON.stringify(makeRecord(idx)));
        }
        yield encoder.encode(parts.join(""));
      }
      yield encoder.encode("]");
    }

    let validCount = 0;
    let errCount = 0;
    await parseJsonArrayStream(generate100kJsonArray(), {
      onRecord: () => { validCount += 1; },
      onErrorRecord: () => { errCount += 1; },
    });

    expect(validCount).toBe(100000);
    expect(errCount).toBe(0);
  }, 60000);

  it("detects formats accurately", () => {
    expect(detectImportFormat("calls.json")).toBe("json");
    expect(detectImportFormat("calls.jsonl")).toBe("jsonl");
    expect(detectImportFormat("calls.ndjson")).toBe("ndjson");
  });
});

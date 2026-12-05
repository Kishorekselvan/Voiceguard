import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { StreamingImportController, type ImportProgressSnapshot } from "./uploadPipeline";

class MockWorker {
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: ((err: ErrorEvent) => void) | null = null;
  posted: Array<Record<string, unknown>> = [];
  terminated = false;

  postMessage(msg: Record<string, unknown>) {
    this.posted.push(msg);
    if (msg.type === "START") {
      setTimeout(() => {
        this.onmessage?.({
          data: {
            type: "BATCH",
            records: [{ index: 1, record: { event_id: "e1", call_id: "c1", agent_id: "a1", timestamp: "2026-12-05T00:00:00Z", sequence_number: 1, speaker: "agent", text: "hi" } }],
            errors: [{ index: 2, line: 2, error: "bad line" }],
            bytesRead: 50,
            totalBytes: 100,
            parsedCount: 2,
          },
        } as MessageEvent);
      }, 0);
    } else if (msg.type === "PULL") {
      setTimeout(() => {
        this.onmessage?.({
          data: { type: "DONE", bytesRead: 100, totalBytes: 100, parsedCount: 2 },
        } as MessageEvent);
      }, 0);
    } else if (msg.type === "CANCEL") {
      this.onmessage?.({ data: { type: "CANCELLED" } } as MessageEvent);
    }
  }

  terminate() {
    this.terminated = true;
  }
}

describe("StreamingImportController", () => {
  const origWorker = globalThis.Worker;
  let lastWorker: MockWorker | null = null;

  beforeEach(() => {
    lastWorker = null;
    globalThis.Worker = class extends MockWorker {
      constructor() {
        super();
        lastWorker = this;
      }
    } as unknown as typeof Worker;
  });

  afterEach(() => {
    globalThis.Worker = origWorker;
  });

  it("coordinates bounded worker PULL backpressure, upload, finalize, and cleanup", async () => {
    const controller = new StreamingImportController();
    const snapshots: ImportProgressSnapshot[] = [];
    const file = new File(['[{"event_id":"e1"}]'], "test.json", { type: "application/json" });

    const finalized = await controller.runFileImport(
      file,
      "json",
      {
        createBatch: vi.fn().mockResolvedValue({
          batch_id: "b-123",
          status: "CREATED",
          source_type: "UI_JSON_WORKER",
          created_at: "2026-12-05T00:00:00Z",
        }),
        bulkImportBatch: vi.fn().mockResolvedValue({
          batch_id: "b-123",
          lines_processed: 1,
          validated: 1,
          duplicates: 0,
          rejected: 0,
          total_received: 1,
          sample_errors: [],
        }),
        finalizeBatch: vi.fn().mockResolvedValue({
          batch_id: "b-123",
          status: "QUEUED",
          source_type: "UI_JSON_WORKER",
          total_received: 1,
          validated_count: 0,
          queued_count: 1,
          processing_count: 0,
          accepted_count: 0,
          duplicate_count: 0,
          rejected_count: 0,
          failed_count: 0,
          retryable_count: 0,
          progress_pct: 0,
          created_at: "2026-12-05T00:00:00Z",
          finalized_at: "2026-12-05T00:00:01Z",
          completed_at: null,
          updated_at: "2026-12-05T00:00:01Z",
        }),
        onProgress: (s) => snapshots.push(s),
      },
      { windowSize: 200, uploadConcurrency: 2, chunkBytes: 65536, maxRetainedErrors: 200 }
    );

    expect(finalized?.batch_id).toBe("b-123");
    expect(lastWorker?.terminated).toBe(true);
    expect(lastWorker?.posted.some((m) => m.type === "PULL")).toBe(true);
    const lastSnap = snapshots[snapshots.length - 1];
    expect(lastSnap.phase).toBe("completed");
    expect(lastSnap.totalClientErrors).toBe(1);
    expect(lastSnap.acceptedCount).toBe(1);
  });
});

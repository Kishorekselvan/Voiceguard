import type { BatchBulkImportOut, BatchCreateOut, BatchStatusOut } from "../types/api";
import type { WorkerInMessage, WorkerOutMessage } from "./importWorker";
import type { ImportFormat, ParseErrorItem } from "./streamingParser";

export interface ImportPipelineConfig {
  windowSize: number;
  uploadConcurrency: number;
  chunkBytes: number;
  maxRetainedErrors: number;
}

export const DEFAULT_IMPORT_CONFIG: ImportPipelineConfig = {
  windowSize: 200,
  uploadConcurrency: 2,
  chunkBytes: 64 * 1024,
  maxRetainedErrors: 200,
};

export interface ImportProgressSnapshot {
  phase: "idle" | "parsing_and_uploading" | "finalizing" | "completed" | "cancelled" | "error";
  filename: string;
  format: ImportFormat;
  totalBytes: number;
  bytesRead: number;
  parsedCount: number;
  submittedCount: number;
  acceptedCount: number;
  duplicateCount: number;
  rejectedCount: number;
  pendingUploadCount: number;
  activeUploads: number;
  batchId: string | null;
  recentErrors: ParseErrorItem[];
  totalClientErrors: number;
  fatalError: string;
}

export interface ImportPipelineHandlers {
  createBatch: (sourceType: string) => Promise<BatchCreateOut>;
  bulkImportBatch: (batchId: string, ndjsonPayload: string) => Promise<BatchBulkImportOut>;
  finalizeBatch: (batchId: string) => Promise<BatchStatusOut>;
  onProgress: (snapshot: ImportProgressSnapshot) => void;
}

export class StreamingImportController {
  private worker: Worker | null = null;
  private cancelled = false;

  cancel(): void {
    this.cancelled = true;
    if (this.worker) {
      try {
        this.worker.postMessage({ type: "CANCEL" } satisfies WorkerInMessage);
      } catch {
        // ignore
      }
      this.worker.terminate();
      this.worker = null;
    }
  }

  async runFileImport(
    file: File,
    format: ImportFormat,
    handlers: ImportPipelineHandlers,
    config: ImportPipelineConfig = DEFAULT_IMPORT_CONFIG
  ): Promise<BatchStatusOut | null> {
    if (this.worker) {
      throw new Error("An import is already running.");
    }
    this.cancelled = false;

    const state: ImportProgressSnapshot = {
      phase: "parsing_and_uploading",
      filename: file.name,
      format,
      totalBytes: file.size,
      bytesRead: 0,
      parsedCount: 0,
      submittedCount: 0,
      acceptedCount: 0,
      duplicateCount: 0,
      rejectedCount: 0,
      pendingUploadCount: 0,
      activeUploads: 0,
      batchId: null,
      recentErrors: [],
      totalClientErrors: 0,
      fatalError: "",
    };

    const emit = () => handlers.onProgress({ ...state, recentErrors: [...state.recentErrors] });
    emit();

    const created = await handlers.createBatch(`UI_${format.toUpperCase()}_WORKER`);
    state.batchId = created.batch_id;
    emit();

    if (this.cancelled) {
      state.phase = "cancelled";
      emit();
      return null;
    }

    const worker = new Worker(new URL("./importWorker.ts", import.meta.url), { type: "module" });
    this.worker = worker;

    const inFlight = new Set<Promise<void>>();
    let parsingDone = false;

    const cleanup = () => {
      if (this.worker === worker) {
        worker.terminate();
        this.worker = null;
      }
    };

    try {
      await new Promise<void>((resolve, reject) => {
        const maybePull = () => {
          if (!parsingDone && !this.cancelled && inFlight.size < config.uploadConcurrency) {
            worker.postMessage({ type: "PULL" } satisfies WorkerInMessage);
          }
        };

        worker.onerror = (err) => {
          reject(new Error(err.message || "Web Worker crashed during file parsing."));
        };

        worker.onmessage = (ev: MessageEvent<WorkerOutMessage>) => {
          const msg = ev.data;
          if (msg.type === "CANCELLED") {
            resolve();
            return;
          }
          if (msg.type === "ERROR") {
            reject(new Error(msg.message));
            return;
          }
          if (msg.type === "DONE") {
            parsingDone = true;
            state.bytesRead = msg.bytesRead;
            state.parsedCount = msg.parsedCount;
            emit();
            Promise.allSettled(Array.from(inFlight)).then(() => resolve());
            return;
          }
          if (msg.type === "BATCH") {
            state.bytesRead = msg.bytesRead;
            state.parsedCount = msg.parsedCount;

            for (const err of msg.errors) {
              state.totalClientErrors += 1;
              state.rejectedCount += 1;
              if (state.recentErrors.length < config.maxRetainedErrors) {
                state.recentErrors.push(err);
              }
            }

            if (msg.records.length > 0 && state.batchId) {
              const batchId = state.batchId;
              const count = msg.records.length;
              state.pendingUploadCount += count;
              const ndjson = msg.records.map((r) => JSON.stringify(r.record)).join("\n") + "\n";

              const uploadPromise = (async () => {
                state.activeUploads += 1;
                emit();
                try {
                  const res = await handlers.bulkImportBatch(batchId, ndjson);
                  state.submittedCount += count;
                  state.acceptedCount += res.validated;
                  state.duplicateCount += res.duplicates;
                  state.rejectedCount += res.rejected;
                } finally {
                  state.pendingUploadCount = Math.max(0, state.pendingUploadCount - count);
                  state.activeUploads = Math.max(0, state.activeUploads - 1);
                  emit();
                }
              })();

              inFlight.add(uploadPromise);
              uploadPromise
                .then(() => {
                  inFlight.delete(uploadPromise);
                  maybePull();
                })
                .catch((err) => {
                  inFlight.delete(uploadPromise);
                  reject(err);
                });
            }

            emit();
            maybePull();
          }
        };

        worker.postMessage({
          type: "START",
          file,
          format,
          windowSize: config.windowSize,
          chunkBytes: config.chunkBytes,
        } satisfies WorkerInMessage);
      });

      if (this.cancelled) {
        state.phase = "cancelled";
        emit();
        return null;
      }

      state.phase = "finalizing";
      emit();
      const finalized = await handlers.finalizeBatch(created.batch_id);
      state.phase = "completed";
      emit();
      return finalized;
    } catch (err) {
      state.phase = this.cancelled ? "cancelled" : "error";
      state.fatalError = err instanceof Error ? err.message : String(err);
      emit();
      if (!this.cancelled) throw err;
      return null;
    } finally {
      cleanup();
    }
  }
}

import {
  parseJsonArrayStream,
  parseNdjsonStream,
  type ImportFormat,
  type ParseErrorItem,
  type ParsedValidRecord,
} from "./streamingParser";

export type WorkerInMessage =
  | {
      type: "START";
      file: File;
      format: ImportFormat;
      windowSize: number;
      chunkBytes: number;
    }
  | { type: "PULL" }
  | { type: "CANCEL" };

export type WorkerOutMessage =
  | {
      type: "BATCH";
      records: ParsedValidRecord[];
      errors: ParseErrorItem[];
      bytesRead: number;
      totalBytes: number;
      parsedCount: number;
    }
  | {
      type: "DONE";
      bytesRead: number;
      totalBytes: number;
      parsedCount: number;
    }
  | {
      type: "ERROR";
      message: string;
    }
  | { type: "CANCELLED" };

let cancelled = false;
let pullResolver: (() => void) | null = null;
let initialPullGranted = true;

function waitForPull(): Promise<void> {
  if (cancelled) return Promise.resolve();
  if (initialPullGranted) {
    initialPullGranted = false;
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    pullResolver = resolve;
  });
}

async function* fileByteChunks(
  file: File,
  chunkBytes: number,
  onBytesRead: (total: number) => void
): AsyncIterable<Uint8Array> {
  let bytesRead = 0;

  if (typeof file.stream === "function") {
    const reader = file.stream().getReader();
    try {
      while (!cancelled) {
        const { value, done } = await reader.read();
        if (done) break;
        if (value && value.byteLength > 0) {
          bytesRead += value.byteLength;
          onBytesRead(bytesRead);
          yield value;
        }
      }
    } finally {
      try {
        await reader.cancel();
      } catch {
        // ignore
      }
      reader.releaseLock();
    }
    return;
  }

  // Fallback for environments without File.stream(): bounded slice reads
  let offset = 0;
  while (offset < file.size && !cancelled) {
    const slice = file.slice(offset, offset + chunkBytes);
    const buf = await slice.arrayBuffer();
    const u8 = new Uint8Array(buf);
    offset += u8.byteLength;
    bytesRead = offset;
    onBytesRead(bytesRead);
    if (u8.byteLength > 0) {
      yield u8;
    }
  }
}

self.onmessage = async (event: MessageEvent<WorkerInMessage>) => {
  const msg = event.data;

  if (msg.type === "CANCEL") {
    cancelled = true;
    if (pullResolver) {
      const r = pullResolver;
      pullResolver = null;
      r();
    }
    self.postMessage({ type: "CANCELLED" } satisfies WorkerOutMessage);
    return;
  }

  if (msg.type === "PULL") {
    if (pullResolver) {
      const r = pullResolver;
      pullResolver = null;
      r();
    }
    return;
  }

  if (msg.type === "START") {
    cancelled = false;
    initialPullGranted = true;
    const { file, format, windowSize, chunkBytes } = msg;
    const totalBytes = file.size;
    let bytesRead = 0;
    let parsedCount = 0;
    let pendingRecords: ParsedValidRecord[] = [];
    let pendingErrors: ParseErrorItem[] = [];

    const flushWindow = async () => {
      if (cancelled) return;
      if (pendingRecords.length === 0 && pendingErrors.length === 0) return;
      await waitForPull();
      if (cancelled) return;
      const outRecords = pendingRecords;
      const outErrors = pendingErrors;
      pendingRecords = [];
      pendingErrors = [];
      self.postMessage({
        type: "BATCH",
        records: outRecords,
        errors: outErrors,
        bytesRead,
        totalBytes,
        parsedCount,
      } satisfies WorkerOutMessage);
    };

    try {
      const stream = fileByteChunks(file, chunkBytes, (b) => {
        bytesRead = b;
      });
      const callbacks = {
        isCancelled: () => cancelled,
        onRecord: async (item: ParsedValidRecord) => {
          parsedCount += 1;
          pendingRecords.push(item);
          if (pendingRecords.length + pendingErrors.length >= windowSize) {
            await flushWindow();
          }
        },
        onErrorRecord: async (err: ParseErrorItem) => {
          parsedCount += 1;
          pendingErrors.push(err);
          if (pendingRecords.length + pendingErrors.length >= windowSize) {
            await flushWindow();
          }
        },
      };

      if (format === "json") {
        await parseJsonArrayStream(stream, callbacks);
      } else {
        await parseNdjsonStream(stream, callbacks);
      }

      if (cancelled) {
        self.postMessage({ type: "CANCELLED" } satisfies WorkerOutMessage);
        return;
      }

      await flushWindow();
      self.postMessage({
        type: "DONE",
        bytesRead,
        totalBytes,
        parsedCount,
      } satisfies WorkerOutMessage);
    } catch (err) {
      if (cancelled) {
        self.postMessage({ type: "CANCELLED" } satisfies WorkerOutMessage);
        return;
      }
      self.postMessage({
        type: "ERROR",
        message: err instanceof Error ? err.message : String(err),
      } satisfies WorkerOutMessage);
    }
  }
};

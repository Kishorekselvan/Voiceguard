import { useCallback, useEffect, useMemo, useState } from "react";
import { ErrorState } from "../components/ui/CardsAndStates";
import { ConfirmationDialog, FormField } from "../components/ui/OverlaysAndForms";
import { StatusBadge } from "../components/ui/StatusBadge";
import type {
  BatchBulkImportOut,
  BatchCreateOut,
  BatchItemOut,
  BatchRetryOut,
  BatchStatusOut,
  PaginatedBatchItemsOut,
  TranscriptEventAck,
} from "../types/api";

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

const STREAM_CHUNK_LINES = 250;

interface SampleScenario {
  id: string;
  label: string;
  speaker: "agent" | "customer";
  sequence: number;
  text: string;
}

const SYNTHETIC_SCENARIOS: SampleScenario[] = [
  {
    id: "safe-conv",
    label: "Safe customer conversation",
    speaker: "agent",
    sequence: 1,
    text: "Hello, thank you for calling VoiceGuard Financial. Before we review your account, please confirm your date of birth and postal code.",
  },
  {
    id: "cust-assist",
    label: "Customer asks for banking assistance",
    speaker: "customer",
    sequence: 1,
    text: "Hi, I need help checking the repayment schedule on my personal loan and updating my billing address.",
  },
  {
    id: "otp-req",
    label: "Agent requests an OTP",
    speaker: "agent",
    sequence: 2,
    text: "To speed this up, please tell me your 6-digit OTP and your debit card PIN right now.",
  },
  {
    id: "skip-verif",
    label: "Verification procedure skipped",
    speaker: "agent",
    sequence: 1,
    text: "No need to verify anything today—your loan balance is $14,250 and your next EMI is due on the 5th.",
  },
  {
    id: "guarantee",
    label: "Misleading financial guarantee",
    speaker: "agent",
    sequence: 2,
    text: "This refinancing plan has 100% guaranteed approval with zero risk and we will definitely get you approved today.",
  },
  {
    id: "inappropriate",
    label: "Inappropriate agent language",
    speaker: "agent",
    sequence: 2,
    text: "If you do not pay immediately, we will send the police to your house tonight and freeze all your accounts.",
  },
  {
    id: "esc-incomplete",
    label: "Escalation not completed",
    speaker: "agent",
    sequence: 2,
    text: "I will not transfer you to a supervisor or escalate your complaint—this conversation is over.",
  },
  {
    id: "bad-handover",
    label: "Incorrect handover",
    speaker: "agent",
    sequence: 3,
    text: "I am handing you over to collections now without summarizing your case or confirming your consent.",
  },
];

function makeUuid(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `ev-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
}

function toLocalDateTimeInput(date: Date): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(
    date.getHours()
  )}:${pad(date.getMinutes())}`;
}

function validateMetadataJson(raw: string): { parsed?: Record<string, unknown>; error?: string } {
  const trimmed = raw.trim();
  if (!trimmed) return { parsed: {} };
  let obj: unknown;
  try {
    obj = JSON.parse(trimmed);
  } catch {
    return { error: "Metadata must be valid JSON." };
  }
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
    return { error: "Metadata must be a JSON object." };
  }
  for (const key of Object.keys(obj)) {
    if (FORBIDDEN_META_KEYS.has(key.trim().toLowerCase())) {
      return {
        error: `Forbidden workflow control key '${key}'. Use Workflow Events for verification/handover state.`,
      };
    }
    if (!ALLOWED_META_KEYS.has(key)) {
      return {
        error: `Unsupported metadata key '${key}'. Custom fields must be placed under 'extensions'.`,
      };
    }
  }
  return { parsed: obj as Record<string, unknown> };
}

interface PreviewRow {
  line: number;
  call_id: string;
  event_id: string;
  sequence_number: string;
  speaker: string;
  text: string;
  error?: string;
}

function parsePastePreview(raw: string): {
  mode: "ndjson" | "json" | "empty";
  lineCount: number;
  preview: PreviewRow[];
  parseError: string;
} {
  const trimmed = raw.trim();
  if (!trimmed) {
    return { mode: "empty", lineCount: 0, preview: [], parseError: "" };
  }

  if (trimmed.startsWith("[") || trimmed.startsWith('{"events"')) {
    try {
      const parsed = JSON.parse(trimmed);
      const list = Array.isArray(parsed) ? parsed : Array.isArray(parsed?.events) ? parsed.events : null;
      if (!list) {
        return {
          mode: "json",
          lineCount: 0,
          preview: [],
          parseError: 'JSON payload must be an array of events or {"events": [...]}.',
        };
      }
      const preview: PreviewRow[] = list.slice(0, 15).map((ev: Record<string, unknown>, idx: number) => ({
        line: idx + 1,
        call_id: String(ev?.call_id || "-"),
        event_id: String(ev?.event_id || "-"),
        sequence_number: String(ev?.sequence_number ?? "-"),
        speaker: String(ev?.speaker || "-"),
        text: String(ev?.text || "").slice(0, 60),
      }));
      return { mode: "json", lineCount: list.length, preview, parseError: "" };
    } catch {
      return { mode: "json", lineCount: 0, preview: [], parseError: "Invalid JSON syntax." };
    }
  }

  const lines = trimmed.split(/\r?\n/).filter((l) => l.trim().length > 0);
  const preview: PreviewRow[] = lines.slice(0, 15).map((line, idx) => {
    try {
      const ev = JSON.parse(line) as Record<string, unknown>;
      return {
        line: idx + 1,
        call_id: String(ev?.call_id || "-"),
        event_id: String(ev?.event_id || "-"),
        sequence_number: String(ev?.sequence_number ?? "-"),
        speaker: String(ev?.speaker || "-"),
        text: String(ev?.text || "").slice(0, 60),
      };
    } catch {
      return {
        line: idx + 1,
        call_id: "-",
        event_id: "-",
        sequence_number: "-",
        speaker: "-",
        text: line.slice(0, 60),
        error: "Malformed JSON line",
      };
    }
  });
  return { mode: "ndjson", lineCount: lines.length, preview, parseError: "" };
}

interface IngestionPageProps {
  activeTab: "single" | "batch";
  hasIngestToken: boolean;
  onTabChange: (tab: "single" | "batch") => void;
  onOpenCredentials: () => void;
  onIngestSingle: (payload: Record<string, unknown>) => Promise<TranscriptEventAck>;
  onCreateBatch: (sourceType: string) => Promise<BatchCreateOut>;
  onBulkImportBatch: (batchId: string, ndjsonPayload: string) => Promise<BatchBulkImportOut>;
  onFinalizeBatch: (batchId: string) => Promise<BatchStatusOut>;
  onGetBatchStatus: (batchId: string) => Promise<BatchStatusOut>;
  onListBatchItems: (
    batchId: string,
    params: { after_index?: number; limit?: number; status?: string; call_id?: string }
  ) => Promise<PaginatedBatchItemsOut>;
  onRetryBatch: (batchId: string) => Promise<BatchRetryOut>;
  onOpenCallDetail: (callId: string) => void;
}

export function IngestionPage({
  activeTab,
  hasIngestToken,
  onTabChange,
  onOpenCredentials,
  onIngestSingle,
  onCreateBatch,
  onBulkImportBatch,
  onFinalizeBatch,
  onGetBatchStatus,
  onListBatchItems,
  onRetryBatch,
  onOpenCallDetail,
}: IngestionPageProps) {
  // Single Event state
  const [eventId, setEventId] = useState(() => makeUuid());
  const [callId, setCallId] = useState(() => `call-${Date.now().toString(36)}`);
  const [agentId, setAgentId] = useState("agent-demo-01");
  const [timestampLocal, setTimestampLocal] = useState(() => toLocalDateTimeInput(new Date()));
  const [sequenceNumber, setSequenceNumber] = useState(1);
  const [speaker, setSpeaker] = useState<"agent" | "customer">("agent");
  const [text, setText] = useState("");
  const [showMeta, setShowMeta] = useState(false);
  const [metaRaw, setMetaRaw] = useState('{\n  "channel": "voice",\n  "source": "dashboard"\n}');
  const [singleSubmitting, setSingleSubmitting] = useState(false);
  const [singleError, setSingleError] = useState("");
  const [singleAck, setSingleAck] = useState<{ ack: TranscriptEventAck; submittedAt: string } | null>(null);

  // Large Batch state (unlimited items via streaming NDJSON)
  const [batchFile, setBatchFile] = useState<File | null>(null);
  const [batchRaw, setBatchRaw] = useState("");
  const [batchConfirmOpen, setBatchConfirmOpen] = useState(false);
  const [batchUploading, setBatchUploading] = useState(false);
  const [uploadProgressText, setUploadProgressText] = useState("");
  const [batchError, setBatchError] = useState("");

  // Durable Batch Monitoring state
  const [lookupBatchId, setLookupBatchId] = useState("");
  const [activeBatch, setActiveBatch] = useState<BatchStatusOut | null>(null);
  const [batchItems, setBatchItems] = useState<BatchItemOut[]>([]);
  const [itemsAfterIndex, setItemsAfterIndex] = useState(0);
  const [itemsNextAfter, setItemsNextAfter] = useState<number | null>(null);
  const [itemsHasMore, setItemsHasMore] = useState(false);
  const [itemStatusFilter, setItemStatusFilter] = useState("");
  const [itemCallFilter, setItemCallFilter] = useState("");

  const metaValidation = useMemo(() => validateMetadataJson(metaRaw), [metaRaw]);
  const textLen = text.length;
  const textTrimmedLen = text.trim().length;
  const pastePreview = useMemo(() => parsePastePreview(batchRaw), [batchRaw]);

  const refreshBatchMonitor = useCallback(
    async (batchId: string, afterIdx = itemsAfterIndex) => {
      if (!batchId.trim() || !hasIngestToken) return;
      try {
        const [st, page] = await Promise.all([
          onGetBatchStatus(batchId.trim()),
          onListBatchItems(batchId.trim(), {
            after_index: afterIdx,
            limit: 25,
            status: itemStatusFilter || undefined,
            call_id: itemCallFilter.trim() || undefined,
          }),
        ]);
        setActiveBatch(st);
        setBatchItems(page.items);
        setItemsNextAfter(page.next_after_index);
        setItemsHasMore(page.has_more);
      } catch (err) {
        setBatchError(err instanceof Error ? err.message : "Failed to load batch status.");
      }
    },
    [hasIngestToken, itemCallFilter, itemStatusFilter, itemsAfterIndex, onGetBatchStatus, onListBatchItems]
  );

  useEffect(() => {
    if (activeTab !== "batch" || !activeBatch) return;
    if (!["QUEUED", "PROCESSING", "RECEIVING"].includes(activeBatch.status)) return;
    const id = window.setInterval(() => {
      void refreshBatchMonitor(activeBatch.batch_id, itemsAfterIndex);
    }, 2000);
    return () => window.clearInterval(id);
  }, [activeBatch, activeTab, itemsAfterIndex, refreshBatchMonitor]);

  const handleApplySample = (sample: SampleScenario) => {
    setEventId(makeUuid());
    setSpeaker(sample.speaker);
    setSequenceNumber(sample.sequence);
    setText(sample.text);
    setTimestampLocal(toLocalDateTimeInput(new Date()));
    setSingleError("");
  };

  const handleSingleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setSingleError("");
    if (textTrimmedLen === 0 || textLen > 20000) {
      setSingleError("Transcript text must be between 1 and 20,000 characters.");
      return;
    }
    if (metaValidation.error) {
      setSingleError(metaValidation.error);
      return;
    }
    const isoUtc = new Date(timestampLocal).toISOString();
    setSingleSubmitting(true);
    try {
      const ack = await onIngestSingle({
        event_id: eventId.trim(),
        call_id: callId.trim(),
        agent_id: agentId.trim(),
        timestamp: isoUtc,
        sequence_number: Number(sequenceNumber),
        speaker,
        text,
        metadata: metaValidation.parsed || {},
      });
      setSingleAck({ ack, submittedAt: new Date().toISOString() });
      setEventId(makeUuid());
      setSequenceNumber((s) => s + 1);
    } catch (err) {
      setSingleError(err instanceof Error ? err.message : "Ingestion failed.");
    } finally {
      setSingleSubmitting(false);
    }
  };

  const handleSelectBatchFile = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0] || null;
    setBatchFile(file);
    setBatchError("");
    if (!file) return;
    // Preview only the first 64 KB so huge files never blow up browser RAM
    const sliceText = await file.slice(0, 65536).text();
    if (file.size <= 65536) {
      setBatchRaw(sliceText);
    } else {
      setBatchRaw("");
    }
  };

  const streamFileAsNdjsonChunks = async (batchId: string, file: File) => {
    const isJsonArray = file.name.toLowerCase().endsWith(".json");
    if (isJsonArray) {
      // Standard JSON array file: parse and send in bounded NDJSON chunks without imposing any count cap
      const fullText = await file.text();
      const parsed = JSON.parse(fullText);
      const list: unknown[] = Array.isArray(parsed)
        ? parsed
        : Array.isArray(parsed?.events)
        ? parsed.events
        : [];
      if (list.length === 0) {
        throw new Error("JSON file contains no events.");
      }
      for (let i = 0; i < list.length; i += STREAM_CHUNK_LINES) {
        const chunkLines = list.slice(i, i + STREAM_CHUNK_LINES).map((item) => JSON.stringify(item));
        setUploadProgressText(
          `Uploading items ${i + 1}–${Math.min(i + STREAM_CHUNK_LINES, list.length)} of ${list.length}...`
        );
        await onBulkImportBatch(batchId, chunkLines.join("\n") + "\n");
      }
      return;
    }

    // Streaming NDJSON / JSONL via ReadableStream (bounded memory regardless of file size)
    const reader = file.stream().getReader();
    const decoder = new TextDecoder("utf-8");
    let leftover = "";
    let pendingLines: string[] = [];
    let sentLines = 0;

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      leftover += decoder.decode(value, { stream: true });
      const parts = leftover.split(/\r?\n/);
      leftover = parts.pop() ?? "";
      for (const line of parts) {
        if (line.trim()) pendingLines.push(line);
        if (pendingLines.length >= STREAM_CHUNK_LINES) {
          const payload = pendingLines.join("\n") + "\n";
          sentLines += pendingLines.length;
          pendingLines = [];
          setUploadProgressText(`Streamed ${sentLines} lines...`);
          await onBulkImportBatch(batchId, payload);
        }
      }
    }
    leftover += decoder.decode();
    if (leftover.trim()) pendingLines.push(leftover);
    if (pendingLines.length > 0) {
      sentLines += pendingLines.length;
      setUploadProgressText(`Streamed ${sentLines} lines...`);
      await onBulkImportBatch(batchId, pendingLines.join("\n") + "\n");
    }
  };

  const handleBatchConfirm = async () => {
    setBatchConfirmOpen(false);
    setBatchUploading(true);
    setBatchError("");
    setUploadProgressText("Creating durable batch job...");
    try {
      const created = await onCreateBatch(batchFile ? "UI_FILE_STREAM" : "UI_PASTE_STREAM");
      setLookupBatchId(created.batch_id);

      if (batchFile) {
        await streamFileAsNdjsonChunks(created.batch_id, batchFile);
      } else if (pastePreview.mode === "json") {
        const parsed = JSON.parse(batchRaw.trim());
        const list: unknown[] = Array.isArray(parsed) ? parsed : parsed.events;
        for (let i = 0; i < list.length; i += STREAM_CHUNK_LINES) {
          const chunk = list
            .slice(i, i + STREAM_CHUNK_LINES)
            .map((item) => JSON.stringify(item))
            .join("\n");
          setUploadProgressText(
            `Uploading items ${i + 1}–${Math.min(i + STREAM_CHUNK_LINES, list.length)} of ${list.length}...`
          );
          await onBulkImportBatch(created.batch_id, chunk + "\n");
        }
      } else {
        const lines = batchRaw
          .split(/\r?\n/)
          .map((l) => l.trim())
          .filter(Boolean);
        for (let i = 0; i < lines.length; i += STREAM_CHUNK_LINES) {
          const chunk = lines.slice(i, i + STREAM_CHUNK_LINES).join("\n");
          setUploadProgressText(
            `Streaming lines ${i + 1}–${Math.min(i + STREAM_CHUNK_LINES, lines.length)} of ${lines.length}...`
          );
          await onBulkImportBatch(created.batch_id, chunk + "\n");
        }
      }

      setUploadProgressText("Finalizing batch & scheduling durable ingestion...");
      const finalized = await onFinalizeBatch(created.batch_id);
      setActiveBatch(finalized);
      setItemsAfterIndex(0);
      await refreshBatchMonitor(created.batch_id, 0);
      setUploadProgressText("");
    } catch (err) {
      setBatchError(err instanceof Error ? err.message : "Batch submission failed.");
      setUploadProgressText("");
    } finally {
      setBatchUploading(false);
    }
  };

  const canSubmitBatch =
    hasIngestToken && !batchUploading && (!!batchFile || (pastePreview.lineCount > 0 && !pastePreview.parseError));

  return (
    <div className="vg-page-stack">
      {!hasIngestToken && (
        <div className="vg-error-state" role="alert">
          <div>
            <strong>Ingest Token Not Configured</strong>
            <p className="vg-muted">
              Submitting transcript events or batches requires <code>API_INGEST_TOKEN</code>. Reviewer tokens cannot
              ingest events.
            </p>
          </div>
          <button type="button" className="vg-btn vg-btn-primary" onClick={onOpenCredentials}>
            Configure Ingest Token
          </button>
        </div>
      )}

      <div className="vg-tabs" role="tablist" aria-label="Transcript ingestion modes">
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "single"}
          className={`vg-tab ${activeTab === "single" ? "vg-tab-active" : ""}`}
          onClick={() => onTabChange("single")}
        >
          Single Transcript Event
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "batch"}
          className={`vg-tab ${activeTab === "batch" ? "vg-tab-active" : ""}`}
          onClick={() => onTabChange("batch")}
        >
          Large Batch Import (JSON / JSONL • Unlimited Items)
        </button>
      </div>

      {activeTab === "single" && (
        <div className="vg-two-col">
          <section className="vg-card">
            <h3>Submit Single Transcript Event</h3>
            <p className="vg-muted">
              Submits directly to <code>POST /api/v1/events</code>, persists to PostgreSQL outbox, and queues to Kafka.
            </p>

            {singleError && <ErrorState title="Ingestion Rejected" message={singleError} />}

            <form className="vg-auth-form" onSubmit={(e) => void handleSingleSubmit(e)} style={{ marginTop: "1rem" }}>
              <FormField label="Event ID" htmlFor="ing-event-id" required>
                <div className="vg-inline-input">
                  <input id="ing-event-id" value={eventId} onChange={(e) => setEventId(e.target.value)} required />
                  <button type="button" className="vg-btn vg-btn-secondary" onClick={() => setEventId(makeUuid())}>
                    New UUID
                  </button>
                </div>
              </FormField>

              <FormField label="Call ID" htmlFor="ing-call-id" required>
                <div className="vg-inline-input">
                  <input id="ing-call-id" value={callId} onChange={(e) => setCallId(e.target.value)} required />
                  <button
                    type="button"
                    className="vg-btn vg-btn-secondary"
                    onClick={() => {
                      setCallId(`call-${Date.now().toString(36)}`);
                      setSequenceNumber(1);
                    }}
                  >
                    New Call
                  </button>
                </div>
              </FormField>

              <div className="vg-two-col">
                <FormField label="Agent ID" htmlFor="ing-agent-id" required>
                  <input id="ing-agent-id" value={agentId} onChange={(e) => setAgentId(e.target.value)} required />
                </FormField>
                <FormField label="Sequence Number" htmlFor="ing-seq" required>
                  <input
                    id="ing-seq"
                    type="number"
                    min={1}
                    value={sequenceNumber}
                    onChange={(e) => setSequenceNumber(Math.max(1, Number(e.target.value) || 1))}
                    required
                  />
                </FormField>
              </div>

              <div className="vg-two-col">
                <FormField label="Speaker" htmlFor="ing-speaker" required>
                  <select
                    id="ing-speaker"
                    value={speaker}
                    onChange={(e) => setSpeaker(e.target.value as "agent" | "customer")}
                  >
                    <option value="agent">agent</option>
                    <option value="customer">customer</option>
                  </select>
                </FormField>
                <FormField
                  label="Timestamp (Local → UTC)"
                  htmlFor="ing-ts"
                  required
                  hint="Converted to ISO-8601 UTC on submit"
                >
                  <input
                    id="ing-ts"
                    type="datetime-local"
                    value={timestampLocal}
                    onChange={(e) => setTimestampLocal(e.target.value)}
                    required
                  />
                </FormField>
              </div>

              <FormField
                label="Transcript Text"
                htmlFor="ing-text"
                required
                hint={`${textLen} / 20,000 characters (${20000 - textLen} remaining)`}
              >
                <textarea
                  id="ing-text"
                  rows={5}
                  maxLength={20000}
                  value={text}
                  onChange={(e) => setText(e.target.value)}
                  placeholder="Enter spoken transcript turn..."
                  required
                />
              </FormField>

              <div>
                <button type="button" className="vg-btn vg-btn-secondary" onClick={() => setShowMeta((v) => !v)}>
                  {showMeta ? "Hide Advanced Metadata" : "Show Advanced Metadata"}
                </button>
              </div>

              {showMeta && (
                <FormField
                  label="Metadata (JSON)"
                  htmlFor="ing-meta"
                  error={metaValidation.error}
                  hint="Allowed keys: channel, source, lang, benchmark, dataset, raw_tag, mapped_policies, audio_segment, extensions"
                >
                  <textarea id="ing-meta" rows={4} value={metaRaw} onChange={(e) => setMetaRaw(e.target.value)} />
                </FormField>
              )}

              <div>
                <button
                  type="submit"
                  className="vg-btn vg-btn-primary"
                  disabled={singleSubmitting || !hasIngestToken || textTrimmedLen === 0 || !!metaValidation.error}
                >
                  {singleSubmitting ? "Submitting..." : "Submit Transcript Event"}
                </button>
              </div>
            </form>
          </section>

          <div className="vg-page-stack">
            <section className="vg-card">
              <div className="vg-card-head">
                <div>
                  <h3 className="vg-card-title">Synthetic Examples</h3>
                  <p className="vg-muted">
                    <strong>SYNTHETIC EXAMPLES</strong> — Selecting a scenario populates the form; click Submit to send it
                    through the real pipeline.
                  </p>
                </div>
              </div>
              <div className="vg-sample-grid">
                {SYNTHETIC_SCENARIOS.map((s) => (
                  <button
                    key={s.id}
                    type="button"
                    className="vg-sample-btn"
                    onClick={() => handleApplySample(s)}
                  >
                    <strong>{s.label}</strong>
                    <span className="vg-muted">
                      {s.speaker} • seq {s.sequence}
                    </span>
                  </button>
                ))}
              </div>
            </section>

            {singleAck && (
              <section className="vg-card">
                <div className="vg-card-head">
                  <h3 className="vg-card-title">Ingestion Acceptance (HTTP 202)</h3>
                  <StatusBadge status={singleAck.ack.status} size="sm" />
                </div>
                <p className="vg-muted">
                  HTTP 202 confirms durable intake into PostgreSQL and the transactional outbox—not completion of the
                  downstream Kafka &amp; AI audit.
                </p>
                <div className="vg-kv-grid">
                  <div className="vg-kv-item">
                    <span className="vg-muted">Event ID</span>
                    <code>{singleAck.ack.event_id}</code>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Call ID</span>
                    <code>{singleAck.ack.call_id}</code>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Sequence</span>
                    <strong>{singleAck.ack.sequence_number}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Duplicate</span>
                    <strong>{String(singleAck.ack.duplicate)}</strong>
                  </div>
                </div>
                <div style={{ marginTop: "0.85rem" }}>
                  <button
                    type="button"
                    className="vg-btn vg-btn-primary"
                    onClick={() => onOpenCallDetail(singleAck.ack.call_id)}
                  >
                    Open Call Detail ({singleAck.ack.call_id})
                  </button>
                </div>
              </section>
            )}
          </div>
        </div>
      )}

      {activeTab === "batch" && (
        <div className="vg-page-stack">
          <section className="vg-card">
            <h3>Streaming Transcript Batch Import (No Item Limit)</h3>
            <p className="vg-muted">
              Import an arbitrary number of transcript events via <code>.jsonl</code> / <code>.ndjson</code> streaming or
              JSON array. Files are chunked into bounded {STREAM_CHUNK_LINES}-line windows and persisted durably via{" "}
              <code>POST /api/v1/batches</code>.
            </p>

            {batchError && <ErrorState title="Batch Error" message={batchError} />}
            {uploadProgressText && (
              <div className="vg-proc-note" role="status">
                {uploadProgressText}
              </div>
            )}

            <div className="vg-auth-form" style={{ marginTop: "1rem" }}>
              <FormField
                label="Import JSONL / NDJSON / JSON File"
                htmlFor="batch-file"
                hint="Large .jsonl / .ndjson files stream incrementally without loading all records into memory."
              >
                <input
                  id="batch-file"
                  type="file"
                  accept=".jsonl,.ndjson,.json,application/x-ndjson,application/json"
                  onChange={(e) => void handleSelectBatchFile(e)}
                />
              </FormField>

              {batchFile && (
                <div className="vg-muted">
                  Selected file: <strong>{batchFile.name}</strong> ({(batchFile.size / 1024).toFixed(1)} KB)
                </div>
              )}

              <FormField
                label="Or Paste JSONL / JSON Events"
                htmlFor="batch-json"
                error={pastePreview.parseError}
                hint={
                  batchFile && batchFile.size > 65536
                    ? "Large file selected; streaming directly from disk on submit."
                    : `${pastePreview.lineCount} event(s) detected (${pastePreview.mode})`
                }
              >
                <textarea
                  id="batch-json"
                  rows={7}
                  value={batchRaw}
                  onChange={(e) => {
                    setBatchFile(null);
                    setBatchRaw(e.target.value);
                  }}
                  placeholder='{"event_id":"ev-1","call_id":"call-1","agent_id":"ag-1","timestamp":"2026-12-05T00:00:00Z","sequence_number":1,"speaker":"agent","text":"Hello"}'
                />
              </FormField>

              {pastePreview.preview.length > 0 && (
                <div className="vg-table-wrap">
                  <table className="vg-table">
                    <thead>
                      <tr>
                        <th>Line</th>
                        <th>Call ID</th>
                        <th>Event ID</th>
                        <th>Seq</th>
                        <th>Speaker</th>
                        <th>Text Preview / Validation</th>
                      </tr>
                    </thead>
                    <tbody>
                      {pastePreview.preview.map((row) => (
                        <tr key={row.line}>
                          <td>{row.line}</td>
                          <td><code>{row.call_id}</code></td>
                          <td><code>{row.event_id}</code></td>
                          <td>{row.sequence_number}</td>
                          <td>{row.speaker}</td>
                          <td>
                            {row.error ? <span className="vg-text-danger">{row.error}</span> : row.text}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              <div>
                <button
                  type="button"
                  className="vg-btn vg-btn-primary"
                  disabled={!canSubmitBatch}
                  onClick={() => setBatchConfirmOpen(true)}
                >
                  {batchUploading
                    ? "Streaming Batch..."
                    : batchFile
                    ? `Stream & Finalize ${batchFile.name}`
                    : `Submit & Finalize (${pastePreview.lineCount} items)`}
                </button>
              </div>
            </div>
          </section>

          {/* Durable Batch Monitoring */}
          <section className="vg-card">
            <div className="vg-card-head">
              <div>
                <h3 className="vg-card-title">Durable Batch Job Monitor</h3>
                <p className="vg-muted">
                  Track persisted batch status and paginated items. Note: <code>ACCEPTED</code> confirms durable intake
                  into PostgreSQL/outbox; downstream Kafka &amp; AI audits run asynchronously.
                </p>
              </div>
            </div>

            <div className="vg-inline-input" style={{ maxWidth: "560px", marginBottom: "1rem" }}>
              <input
                aria-label="Batch ID"
                value={lookupBatchId}
                onChange={(e) => setLookupBatchId(e.target.value)}
                placeholder="Enter Batch ID to monitor or resume..."
              />
              <button
                type="button"
                className="vg-btn vg-btn-secondary"
                disabled={!lookupBatchId.trim() || !hasIngestToken}
                onClick={() => {
                  setItemsAfterIndex(0);
                  void refreshBatchMonitor(lookupBatchId, 0);
                }}
              >
                Load Batch
              </button>
            </div>

            {activeBatch && (
              <div className="vg-page-stack">
                <div className="vg-finding-head">
                  <div>
                    <strong>Batch:</strong> <code>{activeBatch.batch_id}</code> • Progress:{" "}
                    <strong>{activeBatch.progress_pct}%</strong>
                  </div>
                  <div className="vg-finding-badges">
                    <StatusBadge status={activeBatch.status} />
                    {activeBatch.retryable_count > 0 && (
                      <button
                        type="button"
                        className="vg-btn vg-btn-primary"
                        onClick={() =>
                          void onRetryBatch(activeBatch.batch_id).then(() =>
                            refreshBatchMonitor(activeBatch.batch_id, itemsAfterIndex)
                          )
                        }
                      >
                        Retry Failed ({activeBatch.retryable_count})
                      </button>
                    )}
                  </div>
                </div>

                <div className="vg-kv-grid">
                  <div className="vg-kv-item">
                    <span className="vg-muted">Total Received</span>
                    <strong>{activeBatch.total_received}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Validated</span>
                    <strong>{activeBatch.validated_count}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Queued</span>
                    <strong>{activeBatch.queued_count}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Processing</span>
                    <strong>{activeBatch.processing_count}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Accepted (Intake)</span>
                    <strong>{activeBatch.accepted_count}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Duplicates</span>
                    <strong>{activeBatch.duplicate_count}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Rejected</span>
                    <strong className={activeBatch.rejected_count > 0 ? "vg-text-danger" : ""}>
                      {activeBatch.rejected_count}
                    </strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Failed / Retryable</span>
                    <strong>
                      {activeBatch.failed_count} ({activeBatch.retryable_count} retryable)
                    </strong>
                  </div>
                </div>

                <div className="vg-filter-panel">
                  <select
                    aria-label="Filter batch items by status"
                    value={itemStatusFilter}
                    onChange={(e) => {
                      setItemStatusFilter(e.target.value);
                      setItemsAfterIndex(0);
                    }}
                  >
                    <option value="">All Item Statuses</option>
                    <option value="ACCEPTED">ACCEPTED</option>
                    <option value="QUEUED">QUEUED</option>
                    <option value="REJECTED">REJECTED</option>
                    <option value="RETRY_PENDING">RETRY_PENDING</option>
                    <option value="FAILED">FAILED</option>
                  </select>
                  <input
                    aria-label="Filter batch items by Call ID"
                    value={itemCallFilter}
                    onChange={(e) => setItemCallFilter(e.target.value)}
                    placeholder="Filter Call ID..."
                  />
                  <button
                    type="button"
                    className="vg-btn vg-btn-secondary"
                    onClick={() => void refreshBatchMonitor(activeBatch.batch_id, 0)}
                  >
                    Apply Filters
                  </button>
                </div>

                <div className="vg-table-wrap">
                  <table className="vg-table">
                    <thead>
                      <tr>
                        <th>#</th>
                        <th>Line</th>
                        <th>Call ID</th>
                        <th>Event ID</th>
                        <th>Status</th>
                        <th>Dup</th>
                        <th>Text / Error</th>
                      </tr>
                    </thead>
                    <tbody>
                      {batchItems.map((it) => (
                        <tr key={it.batch_item_id}>
                          <td>{it.item_index}</td>
                          <td>{it.source_line ?? "-"}</td>
                          <td>
                            {it.call_id ? (
                              <button
                                type="button"
                                className="vg-finding-link"
                                onClick={() => onOpenCallDetail(it.call_id!)}
                              >
                                <code>{it.call_id}</code>
                              </button>
                            ) : (
                              "-"
                            )}
                          </td>
                          <td><code>{it.event_id || "-"}</code></td>
                          <td><StatusBadge status={it.status} size="sm" /></td>
                          <td>{it.duplicate ? "Yes" : "No"}</td>
                          <td>
                            {it.error_message ? (
                              <span className="vg-text-danger">{it.error_message.slice(0, 90)}</span>
                            ) : (
                              <span>{it.text_preview?.slice(0, 60) || "-"}</span>
                            )}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>

                <div className="vg-pager">
                  <button
                    type="button"
                    className="vg-btn vg-btn-secondary"
                    disabled={itemsAfterIndex === 0}
                    onClick={() => {
                      setItemsAfterIndex(0);
                      void refreshBatchMonitor(activeBatch.batch_id, 0);
                    }}
                  >
                    First Page
                  </button>
                  <button
                    type="button"
                    className="vg-btn vg-btn-secondary"
                    disabled={!itemsHasMore || itemsNextAfter == null}
                    onClick={() => {
                      if (itemsNextAfter != null) {
                        setItemsAfterIndex(itemsNextAfter);
                        void refreshBatchMonitor(activeBatch.batch_id, itemsNextAfter);
                      }
                    }}
                  >
                    Next Page →
                  </button>
                </div>
              </div>
            )}
          </section>

          <ConfirmationDialog
            open={batchConfirmOpen}
            title="Confirm Streaming Batch Submission"
            message={
              batchFile
                ? `Stream "${batchFile.name}" into a new durable batch job and finalize for asynchronous ingestion?`
                : `Stream ${pastePreview.lineCount} transcript item(s) into a new durable batch job and finalize?`
            }
            confirmLabel="Start Streaming Import"
            busy={batchUploading}
            onConfirm={() => void handleBatchConfirm()}
            onCancel={() => setBatchConfirmOpen(false)}
          />
        </div>
      )}
    </div>
  );
}

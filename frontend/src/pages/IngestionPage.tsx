import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ErrorState } from "../components/ui/CardsAndStates";
import { ConfirmationDialog, FormField } from "../components/ui/OverlaysAndForms";
import { StatusBadge } from "../components/ui/StatusBadge";
import { detectImportFormat } from "../import/streamingParser";
import {
  StreamingImportController,
  type ImportProgressSnapshot,
} from "../import/uploadPipeline";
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

  // Streaming Large Batch state
  const controllerRef = useRef<StreamingImportController | null>(null);
  const [batchFile, setBatchFile] = useState<File | null>(null);
  const [batchRaw, setBatchRaw] = useState("");
  const [batchConfirmOpen, setBatchConfirmOpen] = useState(false);
  const [importSnapshot, setImportSnapshot] = useState<ImportProgressSnapshot | null>(null);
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

  useEffect(() => {
    return () => {
      controllerRef.current?.cancel();
      controllerRef.current = null;
    };
  }, []);

  const metaValidation = useMemo(() => validateMetadataJson(metaRaw), [metaRaw]);
  const textLen = text.length;
  const textTrimmedLen = text.trim().length;

  const detectedFormat = useMemo(() => {
    if (batchFile) return detectImportFormat(batchFile.name);
    if (batchRaw.trim()) return detectImportFormat("pasted", batchRaw);
    return null;
  }, [batchFile, batchRaw]);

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

  const handleSelectBatchFile = (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0] || null;
    setBatchFile(file);
    setBatchRaw("");
    setBatchError("");
  };

  const handleCancelImport = () => {
    controllerRef.current?.cancel();
  };

  const handleDownloadErrors = () => {
    if (!importSnapshot || importSnapshot.recentErrors.length === 0) return;
    const blob = new Blob([JSON.stringify(importSnapshot.recentErrors, null, 2)], {
      type: "application/json",
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `voiceguard-import-errors-${importSnapshot.batchId || "log"}.json`;
    a.click();
    URL.revokeObjectURL(url);
  };

  const handleBatchConfirm = async () => {
    setBatchConfirmOpen(false);
    setBatchError("");

    const sourceFile =
      batchFile ||
      new File(
        [batchRaw],
        detectedFormat === "json" ? "pasted-events.json" : "pasted-events.ndjson",
        { type: detectedFormat === "json" ? "application/json" : "application/x-ndjson" }
      );
    const fmt = detectImportFormat(sourceFile.name, batchFile ? undefined : batchRaw);

    const controller = new StreamingImportController();
    controllerRef.current = controller;

    try {
      const finalized = await controller.runFileImport(sourceFile, fmt, {
        createBatch: onCreateBatch,
        bulkImportBatch: onBulkImportBatch,
        finalizeBatch: onFinalizeBatch,
        onProgress: (snap) => {
          setImportSnapshot(snap);
          if (snap.batchId) {
            setLookupBatchId(snap.batchId);
          }
        },
      });
      if (finalized) {
        setActiveBatch(finalized);
        setItemsAfterIndex(0);
        await refreshBatchMonitor(finalized.batch_id, 0);
      }
    } catch (err) {
      setBatchError(err instanceof Error ? err.message : "Streaming batch import failed.");
    } finally {
      if (controllerRef.current === controller) {
        controllerRef.current = null;
      }
    }
  };

  const isImporting =
    importSnapshot?.phase === "parsing_and_uploading" || importSnapshot?.phase === "finalizing";
  const canSubmitBatch = hasIngestToken && !isImporting && (!!batchFile || batchRaw.trim().length > 0);
  const bytePct =
    importSnapshot && importSnapshot.totalBytes > 0
      ? Math.min(100, Math.round((importSnapshot.bytesRead / importSnapshot.totalBytes) * 100))
      : 0;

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
          Large Batch Import (JSON / JSONL / NDJSON • Streaming)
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
            <h3>Memory-Bounded Streaming Import (JSON Array, JSONL, NDJSON)</h3>
            <p className="vg-muted">
              Files are parsed incrementally in a background <strong>Web Worker</strong> (using{" "}
              <code>@streamparser/json</code> for <code>.json</code> arrays and incremental UTF-8 line streaming for{" "}
              <code>.jsonl</code>/<code>.ndjson</code>) with bounded 200-record windows and backpressure—no full-file{" "}
              <code>JSON.parse</code> and no fixed item-count limit.
            </p>

            {batchError && <ErrorState title="Batch Import Error" message={batchError} />}

            <div className="vg-auth-form" style={{ marginTop: "1rem" }}>
              <FormField
                label="Select Transcript File (.json, .jsonl, .ndjson)"
                htmlFor="batch-file"
                hint="Streams directly from disk via Web Worker without loading all records into browser RAM."
              >
                <input
                  id="batch-file"
                  type="file"
                  accept=".json,.jsonl,.ndjson,application/json,application/x-ndjson"
                  onChange={handleSelectBatchFile}
                  disabled={isImporting}
                />
              </FormField>

              {batchFile && (
                <div className="vg-muted">
                  File: <strong>{batchFile.name}</strong> • Format: <code>{detectedFormat}</code> • Size:{" "}
                  <strong>{(batchFile.size / 1024).toFixed(1)} KB</strong> ({batchFile.size.toLocaleString()} bytes)
                </div>
              )}

              <FormField
                label="Or Paste JSON Array / JSONL / NDJSON"
                htmlFor="batch-json"
                hint={detectedFormat && !batchFile ? `Detected format: ${detectedFormat}` : undefined}
              >
                <textarea
                  id="batch-json"
                  rows={6}
                  value={batchRaw}
                  disabled={isImporting}
                  onChange={(e) => {
                    setBatchFile(null);
                    setBatchRaw(e.target.value);
                  }}
                  placeholder='[{"event_id":"ev-1","call_id":"call-1","agent_id":"ag-1","timestamp":"2026-12-05T00:00:00Z","sequence_number":1,"speaker":"agent","text":"Hello"}]'
                />
              </FormField>

              <div className="vg-confirm-actions" style={{ justifyContent: "flex-start" }}>
                <button
                  type="button"
                  className="vg-btn vg-btn-primary"
                  disabled={!canSubmitBatch}
                  onClick={() => setBatchConfirmOpen(true)}
                >
                  {isImporting ? "Streaming Import in Progress..." : "Start Streaming Import & Finalize"}
                </button>
                {isImporting && (
                  <button type="button" className="vg-btn vg-btn-danger" onClick={handleCancelImport}>
                    Cancel Import
                  </button>
                )}
              </div>
            </div>

            {importSnapshot && (
              <div className="vg-page-stack" style={{ marginTop: "1.25rem" }}>
                <div className="vg-finding-head">
                  <div>
                    <strong>Stream Progress ({importSnapshot.format.toUpperCase()}):</strong>{" "}
                    <span>{importSnapshot.phase.replace(/_/g, " ")}</span>
                  </div>
                  <span className="vg-muted">
                    {importSnapshot.bytesRead.toLocaleString()} / {importSnapshot.totalBytes.toLocaleString()} bytes (
                    {bytePct}%)
                  </span>
                </div>

                <div
                  className="vg-stacked-bar"
                  role="progressbar"
                  aria-valuenow={bytePct}
                  aria-valuemin={0}
                  aria-valuemax={100}
                  aria-label="File bytes read progress"
                >
                  <div className="vg-stack-seg vg-stack-blue" style={{ width: `${bytePct}%` }} />
                </div>

                <div className="vg-kv-grid">
                  <div className="vg-kv-item">
                    <span className="vg-muted">Records Parsed</span>
                    <strong>{importSnapshot.parsedCount}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Submitted to Server</span>
                    <strong>{importSnapshot.submittedCount}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Validated on Server</span>
                    <strong>{importSnapshot.acceptedCount}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Rejected / Invalid</span>
                    <strong className={importSnapshot.rejectedCount > 0 ? "vg-text-danger" : ""}>
                      {importSnapshot.rejectedCount}
                    </strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Pending Upload</span>
                    <strong>{importSnapshot.pendingUploadCount}</strong>
                  </div>
                  <div className="vg-kv-item">
                    <span className="vg-muted">Active Upload Chunks</span>
                    <strong>{importSnapshot.activeUploads}</strong>
                  </div>
                </div>

                {importSnapshot.recentErrors.length > 0 && (
                  <div>
                    <div className="vg-finding-head" style={{ marginBottom: "0.5rem" }}>
                      <strong>
                        Validation / Parse Errors ({importSnapshot.totalClientErrors} total; showing up to{" "}
                        {importSnapshot.recentErrors.length})
                      </strong>
                      <button type="button" className="vg-btn vg-btn-secondary" onClick={handleDownloadErrors}>
                        Download Error Report (.json)
                      </button>
                    </div>
                    <div className="vg-finding-list">
                      {importSnapshot.recentErrors.slice(0, 10).map((err, i) => (
                        <div key={i} className="vg-alert vg-alert-error" style={{ marginBottom: 0 }}>
                          Record #{err.index}
                          {err.line != null ? ` (line ${err.line})` : ""}: {err.error}
                        </div>
                      ))}
                    </div>
                  </div>
                )}
              </div>
            )}
          </section>

          {/* Durable Batch Monitoring */}
          <section className="vg-card">
            <div className="vg-card-head">
              <div>
                <h3 className="vg-card-title">Durable Batch Job Monitor</h3>
                <p className="vg-muted">
                  Persisted server-side state. Note: <code>ACCEPTED</code> confirms durable intake into PostgreSQL/outbox;
                  downstream Kafka &amp; AI compliance audits complete asynchronously.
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
                    <strong>Batch:</strong> <code>{activeBatch.batch_id}</code> • Intake Progress:{" "}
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
            title="Confirm Streaming Batch Import"
            message={
              batchFile
                ? `Stream "${batchFile.name}" (${(batchFile.size / 1024).toFixed(1)} KB, ${detectedFormat}) via Web Worker into a new durable batch job?`
                : `Stream pasted ${detectedFormat} transcript records via Web Worker into a new durable batch job?`
            }
            confirmLabel="Start Streaming Import"
            busy={isImporting}
            onConfirm={() => void handleBatchConfirm()}
            onCancel={() => setBatchConfirmOpen(false)}
          />
        </div>
      )}
    </div>
  );
}

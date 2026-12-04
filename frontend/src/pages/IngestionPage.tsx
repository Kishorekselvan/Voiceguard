import { useMemo, useState } from "react";
import { EmptyState, ErrorState } from "../components/ui/CardsAndStates";
import { ConfirmationDialog, FormField } from "../components/ui/OverlaysAndForms";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { BatchIngestionResponse, TranscriptEventAck } from "../types/api";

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
  activeTab: "single" | "batch" | "audio";
  hasIngestToken: boolean;
  onTabChange: (tab: "single" | "batch" | "audio") => void;
  onOpenCredentials: () => void;
  onIngestSingle: (payload: Record<string, unknown>) => Promise<TranscriptEventAck>;
  onIngestBatch: (events: Array<Record<string, unknown>>) => Promise<BatchIngestionResponse>;
  onOpenCallDetail: (callId: string) => void;
  audioTabContent?: React.ReactNode;
}

export function IngestionPage({
  activeTab,
  hasIngestToken,
  onTabChange,
  onOpenCredentials,
  onIngestSingle,
  onIngestBatch,
  onOpenCallDetail,
  audioTabContent,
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

  // Batch Events state
  const [batchRaw, setBatchRaw] = useState("");
  const [batchConfirmOpen, setBatchConfirmOpen] = useState(false);
  const [batchSubmitting, setBatchSubmitting] = useState(false);
  const [batchError, setBatchError] = useState("");
  const [batchResult, setBatchResult] = useState<BatchIngestionResponse | null>(null);

  const metaValidation = useMemo(() => validateMetadataJson(metaRaw), [metaRaw]);
  const textLen = text.length;
  const textTrimmedLen = text.trim().length;

  const batchValidation = useMemo(() => {
    const trimmed = batchRaw.trim();
    if (!trimmed) {
      return { events: [] as Array<Record<string, unknown>>, error: "" };
    }
    try {
      const parsed = JSON.parse(trimmed);
      const list = Array.isArray(parsed) ? parsed : Array.isArray(parsed?.events) ? parsed.events : null;
      if (!list) {
        return {
          events: [] as Array<Record<string, unknown>>,
          error: 'Batch JSON must be an array of events or an object with an "events" array.',
        };
      }
      if (list.length === 0) {
        return { events: [], error: "Batch must contain at least 1 event." };
      }
      if (list.length > 500) {
        return { events: [], error: `Batch contains ${list.length} events; maximum allowed is 500.` };
      }
      return { events: list as Array<Record<string, unknown>>, error: "" };
    } catch {
      return { events: [] as Array<Record<string, unknown>>, error: "Invalid JSON syntax." };
    }
  }, [batchRaw]);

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

  const handleBatchFile = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    const content = await file.text();
    setBatchRaw(content);
    setBatchResult(null);
    setBatchError("");
  };

  const handleBatchConfirm = async () => {
    if (batchValidation.error || batchValidation.events.length === 0) return;
    setBatchSubmitting(true);
    setBatchError("");
    try {
      const res = await onIngestBatch(batchValidation.events);
      setBatchResult(res);
      setBatchConfirmOpen(false);
    } catch (err) {
      setBatchError(err instanceof Error ? err.message : "Batch ingestion failed.");
      setBatchConfirmOpen(false);
    } finally {
      setBatchSubmitting(false);
    }
  };

  return (
    <div className="vg-page-stack">
      {!hasIngestToken && (
        <div className="vg-error-state" role="alert">
          <div>
            <strong>Ingest Token Not Configured</strong>
            <p className="vg-muted">
              Submitting transcripts or audio requires <code>API_INGEST_TOKEN</code>. Reviewer tokens cannot ingest events.
            </p>
          </div>
          <button type="button" className="vg-btn vg-btn-primary" onClick={onOpenCredentials}>
            Configure Ingest Token
          </button>
        </div>
      )}

      <div className="vg-tabs" role="tablist" aria-label="Ingestion modes">
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "single"}
          className={`vg-tab ${activeTab === "single" ? "vg-tab-active" : ""}`}
          onClick={() => onTabChange("single")}
        >
          Single Event
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "batch"}
          className={`vg-tab ${activeTab === "batch" ? "vg-tab-active" : ""}`}
          onClick={() => onTabChange("batch")}
        >
          Batch Events (up to 500)
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "audio"}
          className={`vg-tab ${activeTab === "audio" ? "vg-tab-active" : ""}`}
          onClick={() => onTabChange("audio")}
        >
          Audio Upload (STT)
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
                  <input
                    id="ing-event-id"
                    value={eventId}
                    onChange={(e) => setEventId(e.target.value)}
                    required
                  />
                  <button type="button" className="vg-btn vg-btn-secondary" onClick={() => setEventId(makeUuid())}>
                    New UUID
                  </button>
                </div>
              </FormField>

              <FormField label="Call ID" htmlFor="ing-call-id" required>
                <div className="vg-inline-input">
                  <input
                    id="ing-call-id"
                    value={callId}
                    onChange={(e) => setCallId(e.target.value)}
                    required
                  />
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
                  <input
                    id="ing-agent-id"
                    value={agentId}
                    onChange={(e) => setAgentId(e.target.value)}
                    required
                  />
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
                <button
                  type="button"
                  className="vg-btn vg-btn-secondary"
                  onClick={() => setShowMeta((v) => !v)}
                >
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
                  <textarea
                    id="ing-meta"
                    rows={4}
                    value={metaRaw}
                    onChange={(e) => setMetaRaw(e.target.value)}
                  />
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
                    <strong>SYNTHETIC EXAMPLES</strong> — Selecting a scenario populates the form; click Submit to send it through the real pipeline.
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
                  <div className="vg-kv-item">
                    <span className="vg-muted">Accepted At</span>
                    <span className="vg-muted">{new Date(singleAck.submittedAt).toLocaleTimeString()}</span>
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
        <section className="vg-card">
          <h3>Batch Transcript Ingestion</h3>
          <p className="vg-muted">
            Paste a JSON array of up to 500 <code>TranscriptEventIn</code> objects or upload a <code>.json</code> file.
          </p>

          {batchError && <ErrorState title="Batch Submission Failed" message={batchError} />}

          <div className="vg-auth-form" style={{ marginTop: "1rem" }}>
            <FormField label="Upload JSON File" htmlFor="batch-file">
              <input id="batch-file" type="file" accept=".json,application/json" onChange={(e) => void handleBatchFile(e)} />
            </FormField>

            <FormField
              label="Batch JSON Payload"
              htmlFor="batch-json"
              error={batchValidation.error}
              hint={`${batchValidation.events.length} event(s) parsed`}
            >
              <textarea
                id="batch-json"
                rows={8}
                value={batchRaw}
                onChange={(e) => {
                  setBatchRaw(e.target.value);
                  setBatchResult(null);
                }}
                placeholder='[{"event_id":"...","call_id":"...","agent_id":"...","timestamp":"2026-12-05T00:00:00Z","sequence_number":1,"speaker":"agent","text":"..."}]'
              />
            </FormField>

            {batchValidation.events.length > 0 && (
              <div className="vg-table-wrap">
                <table className="vg-table">
                  <thead>
                    <tr>
                      <th>#</th>
                      <th>Call ID</th>
                      <th>Event ID</th>
                      <th>Seq</th>
                      <th>Speaker</th>
                      <th>Text Preview</th>
                    </tr>
                  </thead>
                  <tbody>
                    {batchValidation.events.slice(0, 15).map((ev, idx) => (
                      <tr key={idx}>
                        <td>{idx + 1}</td>
                        <td><code>{String(ev.call_id || "-")}</code></td>
                        <td><code>{String(ev.event_id || "-")}</code></td>
                        <td>{String(ev.sequence_number || "-")}</td>
                        <td>{String(ev.speaker || "-")}</td>
                        <td>{String(ev.text || "").slice(0, 60)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
                {batchValidation.events.length > 15 && (
                  <p className="vg-muted">Showing first 15 of {batchValidation.events.length} events.</p>
                )}
              </div>
            )}

            <div>
              <button
                type="button"
                className="vg-btn vg-btn-primary"
                disabled={
                  batchSubmitting ||
                  !hasIngestToken ||
                  !!batchValidation.error ||
                  batchValidation.events.length === 0
                }
                onClick={() => setBatchConfirmOpen(true)}
              >
                {batchSubmitting ? "Submitting Batch..." : `Submit Batch (${batchValidation.events.length})`}
              </button>
            </div>
          </div>

          {batchResult && (
            <div style={{ marginTop: "1.25rem" }}>
              <h4>Batch Ingestion Result (Partial-Success Breakdown)</h4>
              <div className="vg-kv-grid">
                <div className="vg-kv-item">
                  <span className="vg-muted">Total Submitted</span>
                  <strong>{batchResult.total}</strong>
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">Accepted</span>
                  <strong>{batchResult.accepted}</strong>
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">Duplicates</span>
                  <strong>{batchResult.duplicates}</strong>
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">Rejected</span>
                  <strong className={batchResult.rejected > 0 ? "vg-text-danger" : ""}>
                    {batchResult.rejected}
                  </strong>
                </div>
              </div>
              {batchResult.results.some((r) => r.error) && (
                <div className="vg-finding-list" style={{ marginTop: "0.75rem" }}>
                  {batchResult.results
                    .filter((r) => r.error)
                    .map((r) => (
                      <div key={r.index} className="vg-alert vg-alert-error" style={{ marginBottom: 0 }}>
                        Item #{r.index + 1} ({r.event_id || "unknown"}): {r.error}
                      </div>
                    ))}
                </div>
              )}
            </div>
          )}

          <ConfirmationDialog
            open={batchConfirmOpen}
            title="Confirm Batch Submission"
            message={`Submit ${batchValidation.events.length} transcript event(s) to POST /api/v1/events/batch?`}
            confirmLabel="Submit Batch"
            busy={batchSubmitting}
            onConfirm={() => void handleBatchConfirm()}
            onCancel={() => setBatchConfirmOpen(false)}
          />
        </section>
      )}

      {activeTab === "audio" &&
        (audioTabContent || (
          <EmptyState
            title="Audio Upload (STT)"
            description="Audio upload and faster-whisper transcription preview will be wired in Phase 9."
          />
        ))}
    </div>
  );
}

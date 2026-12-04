import { useState } from "react";
import { ApiError } from "../api/client";
import { EmptyState, ErrorState } from "./ui/CardsAndStates";
import { FormField } from "./ui/OverlaysAndForms";
import { StatusBadge } from "./ui/StatusBadge";

interface STTSegment {
  start?: number;
  end?: number;
  text?: string;
}

interface STTResponse {
  status?: string;
  provider?: string;
  model?: string;
  language?: string;
  duration_seconds?: number;
  transcript?: string;
  segments?: STTSegment[];
  submitted_to_audit?: boolean;
  ingestion?: { ack?: { call_id?: string; event_id?: string } } | null;
}

interface AudioUploadPanelProps {
  hasIngestToken: boolean;
  onTranscribe: (formData: FormData) => Promise<Record<string, unknown>>;
  onOpenCallDetail: (callId: string) => void;
}

export function AudioUploadPanel({
  hasIngestToken,
  onTranscribe,
  onOpenCallDetail,
}: AudioUploadPanelProps) {
  const [file, setFile] = useState<File | null>(null);
  const [submitToAudit, setSubmitToAudit] = useState(false);
  const [callId, setCallId] = useState("");
  const [agentId, setAgentId] = useState("audio-agent");
  const [sequenceNumber, setSequenceNumber] = useState(1);
  const [speaker, setSpeaker] = useState<"agent" | "customer">("agent");

  const [uploading, setUploading] = useState(false);
  const [sttUnavailable, setSttUnavailable] = useState(false);
  const [error, setError] = useState("");
  const [result, setResult] = useState<STTResponse | null>(null);

  const handleUpload = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!file) {
      setError("Please select an audio file to upload.");
      return;
    }
    setUploading(true);
    setError("");
    setSttUnavailable(false);
    setResult(null);

    const fd = new FormData();
    fd.append("file", file);
    fd.append("submit_to_audit", String(submitToAudit));
    if (callId.trim()) fd.append("call_id", callId.trim());
    fd.append("agent_id", agentId.trim() || "audio-agent");
    fd.append("sequence_number", String(sequenceNumber));
    fd.append("speaker", speaker);

    try {
      const res = (await onTranscribe(fd)) as STTResponse;
      setResult(res);
    } catch (err) {
      if (err instanceof ApiError && err.status === 503) {
        setSttUnavailable(true);
        setError(err.message);
      } else {
        setError(err instanceof Error ? err.message : "Audio transcription failed.");
      }
    } finally {
      setUploading(false);
    }
  };

  const ingestedCallId = result?.ingestion?.ack?.call_id;

  return (
    <div className="vg-two-col">
      <section className="vg-card">
        <h3>Upload Audio for Transcription (STT)</h3>
        <p className="vg-muted">
          Endpoint: <code>POST /api/v1/transcribe</code> (optional <code>faster-whisper</code>). Audio is only
          submitted to the audit pipeline if you explicitly check <strong>Submit to Audit</strong>.
        </p>

        {sttUnavailable && (
          <div style={{ marginTop: "0.85rem" }}>
            <EmptyState
              title="STT Not Installed in This Deployment"
              description="faster-whisper is not installed in the default runtime image. Direct single and batch transcript ingestion remain available."
            />
          </div>
        )}

        {!sttUnavailable && error && <ErrorState title="Transcription Error" message={error} />}

        <form className="vg-auth-form" onSubmit={(e) => void handleUpload(e)} style={{ marginTop: "1rem" }}>
          <FormField
            label="Audio File"
            htmlFor="stt-file"
            required
            hint="Supported formats: .wav, .mp3, .flac, .ogg, .m4a (per backend limits)"
          >
            <input
              id="stt-file"
              type="file"
              accept="audio/*,.wav,.mp3,.flac,.ogg,.m4a"
              onChange={(e) => {
                setFile(e.target.files?.[0] || null);
                setError("");
                setSttUnavailable(false);
              }}
              required
            />
          </FormField>

          {file && (
            <div className="vg-muted">
              Selected: <strong>{file.name}</strong> ({(file.size / 1024).toFixed(1)} KB)
            </div>
          )}

          <label className="vg-checkbox-row">
            <input
              type="checkbox"
              checked={submitToAudit}
              onChange={(e) => setSubmitToAudit(e.target.checked)}
            />
            <span>Submit transcribed text directly to audit pipeline</span>
          </label>

          {submitToAudit && (
            <>
              <div className="vg-two-col">
                <FormField label="Call ID (Optional)" htmlFor="stt-call-id" hint="Auto-generated if blank">
                  <input
                    id="stt-call-id"
                    value={callId}
                    onChange={(e) => setCallId(e.target.value)}
                    placeholder="Auto-generated if blank"
                  />
                </FormField>
                <FormField label="Agent ID" htmlFor="stt-agent-id">
                  <input
                    id="stt-agent-id"
                    value={agentId}
                    onChange={(e) => setAgentId(e.target.value)}
                  />
                </FormField>
              </div>
              <div className="vg-two-col">
                <FormField label="Sequence Number" htmlFor="stt-seq">
                  <input
                    id="stt-seq"
                    type="number"
                    min={1}
                    value={sequenceNumber}
                    onChange={(e) => setSequenceNumber(Math.max(1, Number(e.target.value) || 1))}
                  />
                </FormField>
                <FormField label="Speaker" htmlFor="stt-speaker">
                  <select
                    id="stt-speaker"
                    value={speaker}
                    onChange={(e) => setSpeaker(e.target.value as "agent" | "customer")}
                  >
                    <option value="agent">agent</option>
                    <option value="customer">customer</option>
                  </select>
                </FormField>
              </div>
            </>
          )}

          <div>
            <button
              type="submit"
              className="vg-btn vg-btn-primary"
              disabled={uploading || !hasIngestToken || !file}
            >
              {uploading ? "Transcribing..." : submitToAudit ? "Transcribe & Submit to Audit" : "Transcribe Audio"}
            </button>
          </div>
        </form>
      </section>

      <section className="vg-card">
        <h3>Transcription Result</h3>
        {!result ? (
          <p className="vg-muted">
            Upload an audio file to inspect its language, duration, STT provider/model, and timestamped segments.
          </p>
        ) : (
          <div className="vg-page-stack">
            <div className="vg-kv-grid">
              <div className="vg-kv-item">
                <span className="vg-muted">Status</span>
                <StatusBadge status={result.status || "OK"} size="sm" />
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Provider / Model</span>
                <code>
                  {result.provider || "N/A"} / {result.model || "N/A"}
                </code>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Language</span>
                <strong>{result.language || "N/A"}</strong>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Duration</span>
                <strong>
                  {result.duration_seconds != null ? `${result.duration_seconds.toFixed(2)}s` : "N/A"}
                </strong>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Submitted to Audit</span>
                <strong>{String(Boolean(result.submitted_to_audit))}</strong>
              </div>
            </div>

            {result.transcript && (
              <div className="vg-finding-card">
                <strong>Full Transcript</strong>
                <p style={{ margin: "0.35rem 0 0" }}>{result.transcript}</p>
              </div>
            )}

            {Array.isArray(result.segments) && result.segments.length > 0 && (
              <div>
                <h4>Timestamped Segments ({result.segments.length})</h4>
                <div className="vg-finding-list">
                  {result.segments.map((seg, i) => (
                    <div key={i} className="vg-finding-card">
                      <span className="vg-muted">
                        [{(seg.start ?? 0).toFixed(2)}s – {(seg.end ?? 0).toFixed(2)}s]
                      </span>{" "}
                      <span>{seg.text || ""}</span>
                    </div>
                  ))}
                </div>
              </div>
            )}

            {ingestedCallId && (
              <div>
                <button
                  type="button"
                  className="vg-btn vg-btn-primary"
                  onClick={() => onOpenCallDetail(ingestedCallId)}
                >
                  Open Call Detail ({ingestedCallId})
                </button>
              </div>
            )}
          </div>
        )}
      </section>
    </div>
  );
}

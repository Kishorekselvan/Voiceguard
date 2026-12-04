import { useMemo, useState } from "react";
import { ErrorState } from "../components/ui/CardsAndStates";
import { FormField } from "../components/ui/OverlaysAndForms";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { WorkflowEventAck } from "../types/api";

type WorkflowSection = "verification" | "handover" | "transfer";

const WORKFLOW_TYPES: Record<WorkflowSection, Array<{ value: string; label: string }>> = {
  verification: [
    { value: "VERIFICATION_CHALLENGE", label: "VERIFICATION_CHALLENGE" },
    { value: "VERIFICATION_CONFIRMED", label: "VERIFICATION_CONFIRMED" },
    { value: "VERIFICATION_FAILED", label: "VERIFICATION_FAILED" },
    { value: "VERIFICATION_EXPIRED", label: "VERIFICATION_EXPIRED" },
  ],
  handover: [
    { value: "HANDOVER_REQUESTED", label: "HANDOVER_REQUESTED" },
    { value: "HANDOVER_INITIATED", label: "HANDOVER_INITIATED" },
    { value: "HANDOVER_ACCEPTED", label: "HANDOVER_ACCEPTED" },
    { value: "HANDOVER_COMPLETED", label: "HANDOVER_COMPLETED" },
    { value: "HANDOVER_FAILED", label: "HANDOVER_FAILED" },
  ],
  transfer: [{ value: "AGENT_TRANSFER", label: "AGENT_TRANSFER" }],
};

function makeExternalId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `wf-${crypto.randomUUID().slice(0, 12)}`;
  }
  return `wf-${Date.now()}`;
}

function toLocalInput(date: Date): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(
    date.getHours()
  )}:${pad(date.getMinutes())}`;
}

interface WorkflowEventsPageProps {
  hasWorkflowToken: boolean;
  onOpenCredentials: () => void;
  onSubmitWorkflowEvent: (callId: string, payload: Record<string, unknown>) => Promise<WorkflowEventAck>;
  onOpenCallDetail: (callId: string) => void;
}

export function WorkflowEventsPage({
  hasWorkflowToken,
  onOpenCredentials,
  onSubmitWorkflowEvent,
  onOpenCallDetail,
}: WorkflowEventsPageProps) {
  const [section, setSection] = useState<WorkflowSection>("verification");
  const [eventType, setEventType] = useState("VERIFICATION_CONFIRMED");
  const [callId, setCallId] = useState("");
  const [externalEventId, setExternalEventId] = useState(() => makeExternalId());
  const [actorId, setActorId] = useState("kyc-service");
  const [provenance, setProvenance] = useState("trusted-workflow-ui");
  const [occurredAtLocal, setOccurredAtLocal] = useState(() => toLocalInput(new Date()));

  // Verification-specific fields
  const [verificationSessionId, setVerificationSessionId] = useState("vs-gen-1");
  const [verificationGeneration, setVerificationGeneration] = useState(1);
  const [permittedActionsRaw, setPermittedActionsRaw] = useState("account_disclosure");
  const [expiresAtLocal, setExpiresAtLocal] = useState("");

  // Handover / Transfer fields
  const [targetAgentId, setTargetAgentId] = useState("supervisor-01");
  const [detailsRaw, setDetailsRaw] = useState("{}");

  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState("");
  const [ack, setAck] = useState<WorkflowEventAck | null>(null);

  const isVerification = eventType.startsWith("VERIFICATION_");
  const isHandoverOrTransfer = eventType.startsWith("HANDOVER_") || eventType === "AGENT_TRANSFER";

  const detailsValidation = useMemo(() => {
    const trimmed = detailsRaw.trim();
    if (!trimmed) return { parsed: {} as Record<string, unknown>, error: "" };
    try {
      const obj = JSON.parse(trimmed);
      if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
        return { parsed: {}, error: "Details must be a JSON object." };
      }
      return { parsed: obj as Record<string, unknown>, error: "" };
    } catch {
      return { parsed: {}, error: "Invalid JSON syntax in details." };
    }
  }, [detailsRaw]);

  const handleSectionChange = (next: WorkflowSection) => {
    setSection(next);
    setEventType(WORKFLOW_TYPES[next][0].value);
    setError("");
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError("");
    if (!callId.trim()) {
      setError("Call ID is required.");
      return;
    }
    if (detailsValidation.error) {
      setError(detailsValidation.error);
      return;
    }
    if (isVerification && !verificationSessionId.trim()) {
      setError("Verification Session ID is required for verification workflow events.");
      return;
    }

    const payload: Record<string, unknown> = {
      external_event_id: externalEventId.trim(),
      event_type: eventType,
      actor_id: actorId.trim(),
      provenance: provenance.trim(),
      occurred_at: new Date(occurredAtLocal).toISOString(),
      details: detailsValidation.parsed,
    };

    if (isVerification) {
      payload.verification_session_id = verificationSessionId.trim();
      payload.verification_generation = Number(verificationGeneration);
      payload.permitted_actions = permittedActionsRaw
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      if (expiresAtLocal) {
        payload.expires_at = new Date(expiresAtLocal).toISOString();
      }
    }

    if (isHandoverOrTransfer && targetAgentId.trim()) {
      payload.target_agent_id = targetAgentId.trim();
    }

    setSubmitting(true);
    try {
      const res = await onSubmitWorkflowEvent(callId.trim(), payload);
      setAck(res);
      setExternalEventId(makeExternalId());
    } catch (err) {
      setError(err instanceof Error ? err.message : "Workflow event submission failed.");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="vg-page-stack">
      <div className="vg-warning-banner" role="note">
        <strong>Trusted Operational Workflow Events:</strong> These are trusted operational workflow events. They are
        not ordinary transcript statements and require the workflow authorization credential (<code>API_WORKFLOW_TOKEN</code>).
      </div>

      {!hasWorkflowToken && (
        <div className="vg-error-state" role="alert">
          <div>
            <strong>Workflow Token Not Configured</strong>
            <p className="vg-muted">
              Submitting trusted workflow transitions requires <code>API_WORKFLOW_TOKEN</code>.
            </p>
          </div>
          <button type="button" className="vg-btn vg-btn-primary" onClick={onOpenCredentials}>
            Configure Workflow Token
          </button>
        </div>
      )}

      <div className="vg-tabs" role="tablist" aria-label="Workflow event categories">
        <button
          type="button"
          role="tab"
          aria-selected={section === "verification"}
          className={`vg-tab ${section === "verification" ? "vg-tab-active" : ""}`}
          onClick={() => handleSectionChange("verification")}
        >
          1. Customer Verification
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={section === "handover"}
          className={`vg-tab ${section === "handover" ? "vg-tab-active" : ""}`}
          onClick={() => handleSectionChange("handover")}
        >
          2. Escalation &amp; Handover
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={section === "transfer"}
          className={`vg-tab ${section === "transfer" ? "vg-tab-active" : ""}`}
          onClick={() => handleSectionChange("transfer")}
        >
          3. Agent Transfer
        </button>
      </div>

      <div className="vg-two-col">
        <section className="vg-card">
          <h3>Submit Trusted Workflow Event</h3>
          <p className="vg-muted">
            Endpoint: <code>POST /api/v1/calls/{"{call_id}"}/workflow-events</code>
          </p>

          {error && <ErrorState title="Workflow Event Rejected" message={error} />}

          <form className="vg-auth-form" onSubmit={(e) => void handleSubmit(e)} style={{ marginTop: "1rem" }}>
            <div className="vg-two-col">
              <FormField label="Call ID" htmlFor="wf-call-id" required>
                <input
                  id="wf-call-id"
                  value={callId}
                  onChange={(e) => setCallId(e.target.value)}
                  placeholder="e.g. call-demo-compliant-001"
                  required
                />
              </FormField>

              <FormField label="Event Type" htmlFor="wf-event-type" required>
                <select
                  id="wf-event-type"
                  value={eventType}
                  onChange={(e) => setEventType(e.target.value)}
                >
                  {WORKFLOW_TYPES[section].map((t) => (
                    <option key={t.value} value={t.value}>
                      {t.label}
                    </option>
                  ))}
                </select>
              </FormField>
            </div>

            <FormField label="External Event ID" htmlFor="wf-ext-id" required>
              <div className="vg-inline-input">
                <input
                  id="wf-ext-id"
                  value={externalEventId}
                  onChange={(e) => setExternalEventId(e.target.value)}
                  required
                />
                <button
                  type="button"
                  className="vg-btn vg-btn-secondary"
                  onClick={() => setExternalEventId(makeExternalId())}
                >
                  New ID
                </button>
              </div>
            </FormField>

            <div className="vg-two-col">
              <FormField label="Actor ID" htmlFor="wf-actor" required>
                <input
                  id="wf-actor"
                  value={actorId}
                  onChange={(e) => setActorId(e.target.value)}
                  required
                />
              </FormField>
              <FormField label="Provenance" htmlFor="wf-prov" required>
                <input
                  id="wf-prov"
                  value={provenance}
                  onChange={(e) => setProvenance(e.target.value)}
                  required
                />
              </FormField>
            </div>

            <FormField label="Occurred At (Local → UTC)" htmlFor="wf-occurred" required>
              <input
                id="wf-occurred"
                type="datetime-local"
                value={occurredAtLocal}
                onChange={(e) => setOccurredAtLocal(e.target.value)}
                required
              />
            </FormField>

            {isVerification && (
              <>
                <div className="vg-two-col">
                  <FormField label="Verification Session ID" htmlFor="wf-v-sess" required>
                    <input
                      id="wf-v-sess"
                      value={verificationSessionId}
                      onChange={(e) => setVerificationSessionId(e.target.value)}
                      required
                    />
                  </FormField>
                  <FormField label="Verification Generation" htmlFor="wf-v-gen" required>
                    <input
                      id="wf-v-gen"
                      type="number"
                      min={1}
                      value={verificationGeneration}
                      onChange={(e) => setVerificationGeneration(Math.max(1, Number(e.target.value) || 1))}
                      required
                    />
                  </FormField>
                </div>

                <div className="vg-two-col">
                  <FormField
                    label="Permitted Actions (comma-separated)"
                    htmlFor="wf-v-actions"
                    hint="Max 10 actions"
                  >
                    <input
                      id="wf-v-actions"
                      value={permittedActionsRaw}
                      onChange={(e) => setPermittedActionsRaw(e.target.value)}
                    />
                  </FormField>
                  <FormField label="Expires At (Optional)" htmlFor="wf-v-exp">
                    <input
                      id="wf-v-exp"
                      type="datetime-local"
                      value={expiresAtLocal}
                      onChange={(e) => setExpiresAtLocal(e.target.value)}
                    />
                  </FormField>
                </div>
              </>
            )}

            {isHandoverOrTransfer && (
              <FormField label="Target Agent ID" htmlFor="wf-target-agent">
                <input
                  id="wf-target-agent"
                  value={targetAgentId}
                  onChange={(e) => setTargetAgentId(e.target.value)}
                  placeholder="e.g. supervisor-01"
                />
              </FormField>
            )}

            <FormField label="Details (JSON Object)" htmlFor="wf-details" error={detailsValidation.error}>
              <textarea
                id="wf-details"
                rows={3}
                value={detailsRaw}
                onChange={(e) => setDetailsRaw(e.target.value)}
              />
            </FormField>

            <div>
              <button
                type="submit"
                className="vg-btn vg-btn-primary"
                disabled={submitting || !hasWorkflowToken || !!detailsValidation.error}
              >
                {submitting ? "Submitting..." : "Submit Workflow Event"}
              </button>
            </div>
          </form>
        </section>

        <section className="vg-card">
          <h3>Workflow Event Acknowledgement</h3>
          {!ack ? (
            <p className="vg-muted">
              Submit a trusted workflow event to view its backend acknowledgement, duplicate status, and state acceptance.
            </p>
          ) : (
            <div>
              <div className="vg-kv-grid">
                <div className="vg-kv-item">
                  <span className="vg-muted">Workflow Event ID</span>
                  <code>{ack.workflow_event_id}</code>
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">External Event ID</span>
                  <code>{ack.external_event_id}</code>
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">Call ID</span>
                  <code>{ack.call_id}</code>
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">Event Type</span>
                  <strong>{ack.event_type}</strong>
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">Status</span>
                  <StatusBadge status={ack.status} size="sm" />
                </div>
                <div className="vg-kv-item">
                  <span className="vg-muted">Duplicate</span>
                  <strong>{String(ack.duplicate)}</strong>
                </div>
              </div>
              <div style={{ marginTop: "0.9rem" }}>
                <button
                  type="button"
                  className="vg-btn vg-btn-primary"
                  onClick={() => onOpenCallDetail(ack.call_id)}
                >
                  Open Call Detail ({ack.call_id})
                </button>
              </div>
            </div>
          )}
        </section>
      </div>
    </div>
  );
}

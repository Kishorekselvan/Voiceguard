import { useMemo, useState } from "react";
import { ConfirmationDialog, FormField } from "../components/ui/OverlaysAndForms";
import { EmptyState } from "../components/ui/CardsAndStates";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { CallAuditDetailOut, ViolationOut } from "../types/api";

type DetailTab = "summary" | "timeline" | "violations" | "ai" | "workflow" | "review";

interface CallDetailViewProps {
  detail: CallAuditDetailOut;
  onBack: () => void;
  onResolveFinding: (payload: {
    violation_id: string;
    outcome: "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT";
    rationale: string;
  }) => Promise<void>;
}

function renderHighlightedText(text: string, findings: ViolationOut[]) {
  const evidences = findings
    .map((f) => f.evidence_text)
    .filter((e) => e && e.length > 0 && text.includes(e));

  if (evidences.length === 0) {
    return <span>{text}</span>;
  }

  // Highlight first matching evidence span cleanly without mutating text
  const target = evidences[0];
  const idx = text.indexOf(target);
  if (idx < 0) return <span>{text}</span>;

  return (
    <span>
      {text.slice(0, idx)}
      <mark className="vg-evidence-mark">{target}</mark>
      {text.slice(idx + target.length)}
    </span>
  );
}

export function CallDetailView({ detail, onBack, onResolveFinding }: CallDetailViewProps) {
  const [tab, setTab] = useState<DetailTab>("summary");
  const [selectedViolationId, setSelectedViolationId] = useState<string>(() => {
    const first = detail.violations.find((v) => v.status === "NEEDS_REVIEW" || v.status === "INCONCLUSIVE");
    return first ? first.violation_id : "";
  });
  const [outcome, setOutcome] = useState<"RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT">("RESOLVED_COMPLIANT");
  const [rationale, setRationale] = useState("");
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  const runByEventId = useMemo(() => {
    const map = new Map<string, CallAuditDetailOut["audit_runs"][number]>();
    for (const r of detail.audit_runs) {
      map.set(r.event_id, r);
    }
    return map;
  }, [detail.audit_runs]);

  const latestRun = detail.audit_runs[detail.audit_runs.length - 1] || null;
  const unresolvedFindings = detail.violations.filter(
    (v) => v.status === "NEEDS_REVIEW" || v.status === "INCONCLUSIVE"
  );
  const confirmedFindings = detail.violations.filter((v) => v.status === "CONFIRMED");
  const resolvedFindings = detail.violations.filter(
    (v) => v.status === "RESOLVED_COMPLIANT" || v.status === "RESOLVED_NON_COMPLIANT"
  );

  const selectedFinding = detail.violations.find((v) => v.violation_id === selectedViolationId) || null;

  const contextualReviews = detail.ai_reviews.filter((r) => r.review_purpose !== "SAFETY_CLASSIFICATION");
  const safetyReviews = detail.ai_reviews.filter(
    (r) => r.review_purpose === "SAFETY_CLASSIFICATION" || r.safety_classification != null
  );

  const handleConfirmResolve = async () => {
    if (!selectedViolationId || rationale.trim().length < 3) return;
    setSubmitting(true);
    try {
      await onResolveFinding({
        violation_id: selectedViolationId,
        outcome,
        rationale: rationale.trim(),
      });
      setRationale("");
      setConfirmOpen(false);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="vg-page-stack">
      <div className="vg-card vg-detail-header">
        <div>
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onBack}>
            ← Back to Calls
          </button>
          <h2 className="vg-detail-title">
            Call <code>{detail.call.call_id}</code>
          </h2>
          <div className="vg-muted">
            Agent: <strong>{detail.call.agent_id}</strong> • Bundle:{" "}
            <code>{detail.call.active_policy_version || "N/A"}</code> • Last seq:{" "}
            {detail.call.last_processed_sequence}
          </div>
        </div>
        <div className="vg-detail-badges">
          <StatusBadge status={detail.call.status} />
        </div>
      </div>

      <div className="vg-tabs" role="tablist" aria-label="Call investigation tabs">
        {(
          [
            ["summary", "Summary"],
            ["timeline", `Conversation Timeline (${detail.timeline.length})`],
            ["violations", `Violations & Findings (${detail.violations.length})`],
            ["ai", `AI Evaluation (${detail.ai_reviews.length})`],
            ["workflow", `Workflow History (${detail.review_history.length})`],
            ["review", `Human Review (${unresolvedFindings.length} open)`],
          ] as Array<[DetailTab, string]>
        ).map(([id, label]) => (
          <button
            key={id}
            type="button"
            role="tab"
            aria-selected={tab === id}
            className={`vg-tab ${tab === id ? "vg-tab-active" : ""}`}
            onClick={() => setTab(id)}
          >
            {label}
          </button>
        ))}
      </div>

      {tab === "summary" && (
        <section className="vg-card">
          <h3>Call Audit Summary</h3>
          <div className="vg-kv-grid">
            <div className="vg-kv-item">
              <span className="vg-muted">Call ID</span>
              <code>{detail.call.call_id}</code>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Agent ID</span>
              <strong>{detail.call.agent_id}</strong>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Call Status</span>
              <StatusBadge status={detail.call.status} size="sm" />
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Active Policy Bundle</span>
              <code>{detail.call.active_policy_version || "N/A"}</code>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Total Transcript Events</span>
              <strong>{detail.call.event_count}</strong>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Latest Deterministic Status</span>
              {latestRun ? <StatusBadge status={latestRun.deterministic_status} size="sm" /> : <span>No runs</span>}
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Latest Contextual AI Status</span>
              {latestRun ? <StatusBadge status={latestRun.ai_status} size="sm" /> : <span>No runs</span>}
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Latest Safety Classification</span>
              {latestRun?.ai_guard_status ? (
                <StatusBadge status={latestRun.ai_guard_status} size="sm" />
              ) : (
                <span className="vg-muted">Not run / N/A</span>
              )}
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Violations Count</span>
              <strong>{detail.violations.length}</strong>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Human Review Status</span>
              <strong>
                {unresolvedFindings.length > 0
                  ? `${unresolvedFindings.length} open finding(s)`
                  : detail.review_history.length > 0
                  ? `Resolved (${detail.review_history.length} action(s))`
                  : "No review required"}
              </strong>
            </div>
          </div>
        </section>
      )}

      {tab === "timeline" && (
        <section className="vg-card">
          <div className="vg-card-head">
            <div>
              <h3 className="vg-card-title">Masked Conversation Timeline</h3>
              <p className="vg-muted">
                All sensitive PII/credentials are masked server-side. Highlighted spans indicate detected evidence.
              </p>
            </div>
          </div>
          {detail.timeline.length === 0 ? (
            <EmptyState title="No transcript turns" description="No turns persisted for this call." />
          ) : (
            <div className="vg-chat-timeline">
              {detail.timeline.map((turn) => {
                const turnFindings = detail.violations.filter((v) => v.event_id === turn.event_id);
                const run = runByEventId.get(turn.event_id);
                const isAgent = turn.speaker.toLowerCase() === "agent";
                return (
                  <div
                    key={turn.event_id}
                    className={`vg-turn-card ${isAgent ? "vg-turn-agent" : "vg-turn-customer"} ${
                      turnFindings.length > 0 ? "vg-turn-flagged" : ""
                    }`}
                  >
                    <div className="vg-turn-head">
                      <div className="vg-turn-meta">
                        <span className="vg-seq-chip">#{turn.sequence_number}</span>
                        <strong>{turn.speaker.toUpperCase()}</strong>
                        <span className="vg-muted">{new Date(turn.timestamp).toLocaleString()}</span>
                      </div>
                      <div className="vg-turn-statuses">
                        {run && <StatusBadge status={run.final_status} size="sm" />}
                        {run && <StatusBadge status={`AI:${run.ai_status}`} size="sm" />}
                      </div>
                    </div>

                    <div className="vg-turn-text">{renderHighlightedText(turn.masked_text, turnFindings)}</div>

                    {turnFindings.length > 0 && (
                      <div className="vg-turn-findings">
                        {turnFindings.map((f) => (
                          <button
                            key={f.violation_id}
                            type="button"
                            className="vg-finding-link"
                            onClick={() => setTab("violations")}
                          >
                            <StatusBadge status={f.severity} size="sm" />
                            <span>
                              {f.policy_id} ({f.status})
                            </span>
                          </button>
                        ))}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </section>
      )}

      {tab === "violations" && (
        <div className="vg-page-stack">
          {[
            { title: "Confirmed Violations", items: confirmedFindings },
            { title: "Needs Review & Inconclusive Findings", items: unresolvedFindings },
            { title: "Resolved Findings", items: resolvedFindings },
          ].map((group) => (
            <section key={group.title} className="vg-card">
              <h3>
                {group.title} ({group.items.length})
              </h3>
              {group.items.length === 0 ? (
                <p className="vg-muted">None in this category.</p>
              ) : (
                <div className="vg-finding-list">
                  {group.items.map((v) => (
                    <div key={v.violation_id} className="vg-finding-card">
                      <div className="vg-finding-head">
                        <div className="vg-finding-id">
                          <strong>{v.policy_id}</strong> <span>({v.rule_id})</span> •{" "}
                          <code>{v.violation_id}</code>
                        </div>
                        <div className="vg-finding-badges">
                          <StatusBadge status={v.severity} size="sm" />
                          <StatusBadge status={v.status} size="sm" />
                        </div>
                      </div>
                      <div className="vg-finding-meta">
                        Version: <code>{v.policy_version}</code> • Method: <code>{v.detection_method}</code> •
                        Speaker: <strong>{v.speaker}</strong>
                        {v.start_offset != null && v.end_offset != null && (
                          <>
                            {" "}
                            • Offsets: <code>[{v.start_offset}:{v.end_offset}]</code>
                          </>
                        )}
                      </div>
                      <div className="vg-finding-evidence">
                        Evidence: <code>{v.evidence_text}</code>
                      </div>
                      <div className="vg-finding-rationale">{v.rationale}</div>
                      {(v.status === "NEEDS_REVIEW" || v.status === "INCONCLUSIVE") && (
                        <div style={{ marginTop: "0.5rem" }}>
                          <button
                            type="button"
                            className="vg-btn vg-btn-primary"
                            onClick={() => {
                              setSelectedViolationId(v.violation_id);
                              setTab("review");
                            }}
                          >
                            Review &amp; Resolve
                          </button>
                        </div>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </section>
          ))}
        </div>
      )}

      {tab === "ai" && (
        <div className="vg-two-col">
          <section className="vg-card">
            <h3>Contextual AI Evaluations ({contextualReviews.length})</h3>
            {contextualReviews.length === 0 ? (
              <p className="vg-muted">
                No contextual AI tasks recorded (deterministic rules may have resolved or skipped AI).
              </p>
            ) : (
              <div className="vg-finding-list">
                {contextualReviews.map((r) => (
                  <div key={r.ai_task_id} className="vg-finding-card">
                    <div className="vg-finding-head">
                      <strong>{r.review_purpose}</strong>
                      <StatusBadge status={r.status} size="sm" />
                    </div>
                    <div className="vg-finding-meta">
                      Model: <code>{r.model_name || "N/A"}</code> • Verdict:{" "}
                      <strong>{r.contextual_verdict || "N/A"}</strong> • Confidence:{" "}
                      {r.confidence != null ? r.confidence.toFixed(2) : "N/A"}
                    </div>
                    <div className="vg-finding-meta">
                      Latency: {r.inference_latency_ms != null ? `${r.inference_latency_ms.toFixed(1)} ms` : "N/A"} •
                      Retries: {r.retry_count}
                    </div>
                    {r.evidence_references.length > 0 && (
                      <div className="vg-finding-evidence">
                        Evidence Refs: <code>{r.evidence_references.join(" | ")}</code>
                      </div>
                    )}
                    {r.error_message && (
                      <div className="vg-alert vg-alert-error" style={{ marginTop: "0.5rem", marginBottom: 0 }}>
                        {r.error_message}
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}
          </section>

          <section className="vg-card">
            <h3>Safety Classifications ({safetyReviews.length})</h3>
            {safetyReviews.length === 0 ? (
              <p className="vg-muted">No safety classification records for this call.</p>
            ) : (
              <div className="vg-finding-list">
                {safetyReviews.map((r) => (
                  <div key={`safe-${r.ai_task_id}`} className="vg-finding-card">
                    <div className="vg-finding-head">
                      <strong>Safety Guard</strong>
                      <StatusBadge status={r.safety_classification?.status || r.status} size="sm" />
                    </div>
                    <div className="vg-finding-meta">
                      Model: <code>{r.model_name || "N/A"}</code> • Task Status: {r.status}
                    </div>
                    {r.safety_classification?.raw_categories &&
                      r.safety_classification.raw_categories.length > 0 && (
                        <div className="vg-finding-meta">
                          Categories: <code>{r.safety_classification.raw_categories.join(", ")}</code>
                        </div>
                      )}
                    {r.safety_classification?.mapped_policies &&
                      r.safety_classification.mapped_policies.length > 0 && (
                        <div className="vg-finding-meta">
                          Mapped Policies: <code>{r.safety_classification.mapped_policies.join(", ")}</code>
                        </div>
                      )}
                  </div>
                ))}
              </div>
            )}
          </section>
        </div>
      )}

      {tab === "workflow" && (
        <section className="vg-card">
          <h3>Review &amp; Workflow History</h3>
          {detail.review_history.length === 0 ? (
            <EmptyState
              title="No workflow / review history entries"
              description="The audit detail endpoint returns immutable REVIEW_RESOLUTION workflow events when findings are resolved."
            />
          ) : (
            <div className="vg-finding-list">
              {detail.review_history.map((item, idx) => (
                <div key={idx} className="vg-finding-card">
                  <div>
                    <strong>Finding:</strong> <code>{String(item.finding_id || "N/A")}</code>
                  </div>
                  <div className="vg-finding-meta">
                    Transition: <strong>{String(item.previous_state || "")}</strong> →{" "}
                    <strong>{String(item.new_state || "")}</strong> • Actor: {String(item.actor_id || "")}
                  </div>
                  <div className="vg-finding-rationale">Rationale: {String(item.rationale || "")}</div>
                </div>
              ))}
            </div>
          )}
        </section>
      )}

      {tab === "review" && (
        <section className="vg-card">
          <h3>Human Review &amp; Finding Resolution</h3>
          {unresolvedFindings.length === 0 ? (
            <EmptyState
              title="No unresolved findings"
              description="All findings on this call are either confirmed or already resolved."
            />
          ) : (
            <form
              className="vg-review-form"
              onSubmit={(e) => {
                e.preventDefault();
                if (!selectedViolationId || rationale.trim().length < 3) return;
                setConfirmOpen(true);
              }}
            >
              <FormField label="Select Finding to Resolve" htmlFor="review-finding-select" required>
                <select
                  id="review-finding-select"
                  value={selectedViolationId}
                  onChange={(e) => setSelectedViolationId(e.target.value)}
                  required
                >
                  <option value="">-- Choose unresolved finding --</option>
                  {unresolvedFindings.map((v) => (
                    <option key={v.violation_id} value={v.violation_id}>
                      {v.policy_id} ({v.severity}) — {v.status} — {v.violation_id.slice(0, 8)}
                    </option>
                  ))}
                </select>
              </FormField>

              {selectedFinding && (
                <div className="vg-finding-card">
                  <div>
                    <strong>Masked Evidence:</strong> <code>{selectedFinding.evidence_text}</code>
                  </div>
                  <div className="vg-finding-rationale">{selectedFinding.rationale}</div>
                </div>
              )}

              <FormField label="Resolution Outcome" htmlFor="review-outcome-select" required>
                <select
                  id="review-outcome-select"
                  value={outcome}
                  onChange={(e) => setOutcome(e.target.value as "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT")}
                >
                  <option value="RESOLVED_COMPLIANT">RESOLVED_COMPLIANT</option>
                  <option value="RESOLVED_NON_COMPLIANT">RESOLVED_NON_COMPLIANT</option>
                </select>
              </FormField>

              <FormField
                label="Reviewer Rationale"
                htmlFor="review-rationale-input"
                required
                hint="Minimum 3 characters. Recorded immutably in review history."
              >
                <textarea
                  id="review-rationale-input"
                  rows={3}
                  value={rationale}
                  onChange={(e) => setRationale(e.target.value)}
                  placeholder="Explain why this finding is compliant or non-compliant..."
                  required
                />
              </FormField>

              <div>
                <button
                  type="submit"
                  className="vg-btn vg-btn-primary"
                  disabled={!selectedViolationId || rationale.trim().length < 3}
                >
                  Submit Resolution
                </button>
              </div>
            </form>
          )}
        </section>
      )}

      <ConfirmationDialog
        open={confirmOpen}
        title="Confirm Finding Resolution"
        message={`Resolve finding ${selectedViolationId.slice(0, 8)} as ${outcome}? This action is recorded immutably.`}
        confirmLabel="Confirm Resolution"
        busy={submitting}
        onConfirm={() => void handleConfirmResolve()}
        onCancel={() => setConfirmOpen(false)}
      />
    </div>
  );
}

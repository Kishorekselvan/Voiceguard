import { useCallback, useEffect, useState } from "react";

interface Metrics {
  total_calls: number;
  total_events: number;
  events_processed: number;
  events_pending: number;
  events_dlq: number;
  outbox_pending: number;
  outbox_retry_pending: number;
  outbox_failed: number;
  total_violations: number;
  confirmed_violations: number;
  needs_review_findings: number;
  processing_failures: number;
  calls_by_status: Record<string, number>;
  ai_pending_evaluations: number;
  ai_completed_evaluations: number;
  ai_failed_evaluations: number;
  ai_avg_latency_ms: number;
  policy_violation_counts: Record<string, number>;
  audit_completion_pct: number;
}

interface CallSummary {
  call_id: string;
  agent_id: string;
  status: string;
  last_processed_sequence: number;
  active_policy_version: string | null;
  event_count: number;
  violation_count: number;
  updated_at: string;
}

interface Violation {
  violation_id: string;
  policy_id: string;
  policy_version: string;
  rule_id: string;
  event_id: string;
  severity: string;
  status: string;
  detection_method: string;
  speaker: string;
  evidence_text: string;
  rationale: string;
}

interface AIReview {
  ai_task_id: string;
  event_id: string;
  review_purpose: string;
  status: string;
  model_name: string | null;
  prompt_version: string | null;
  contextual_verdict: string | null;
  confidence: number | null;
  safety_classification: { status?: string; raw_categories?: string[]; mapped_policies?: string[] } | null;
  inference_latency_ms: number | null;
  retry_count: number;
  error_message: string | null;
}

interface TimelineTurn {
  event_id: string;
  sequence_number: number;
  speaker: string;
  masked_text: string;
  timestamp: string;
}

interface CallDetail {
  call: CallSummary;
  violations: Violation[];
  timeline: TimelineTurn[];
  ai_reviews: AIReview[];
  review_history: Array<Record<string, unknown>>;
}

interface AIProviderStatus {
  provider?: string;
  reachable: boolean;
  api_key_configured?: boolean;
  available_models?: string[];
  installed_models: string[];
  context_model: string;
  context_model_available: boolean;
  guard_model: string;
  guard_model_available: boolean;
  guard_model_preview?: boolean;
  error?: string;
}

export default function App() {
  const [token, setToken] = useState<string>(() => sessionStorage.getItem("vg_reviewer_token") || "");
  const [apiBase, setApiBase] = useState<string>("http://127.0.0.1:8000");
  const [metrics, setMetrics] = useState<Metrics | null>(null);
  const [aiStatus, setAiStatus] = useState<AIProviderStatus | null>(null);
  const [calls, setCalls] = useState<CallSummary[]>([]);
  const [totalCalls, setTotalCalls] = useState<number>(0);
  const [pageOffset, setPageOffset] = useState<number>(0);
  const [statusFilter, setStatusFilter] = useState<string>("");
  const [selectedCallId, setSelectedCallId] = useState<string | null>(null);
  const [detail, setDetail] = useState<CallDetail | null>(null);
  const [resolveId, setResolveId] = useState<string>("");
  const [resolveOutcome, setResolveOutcome] = useState<"RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT">(
    "RESOLVED_COMPLIANT"
  );
  const [resolveRationale, setResolveRationale] = useState<string>("");
  const [error, setError] = useState<string>("");
  const [banner, setBanner] = useState<string>("");

  const authHeaders = useCallback(
    () => ({ Authorization: `Bearer ${token}`, "Content-Type": "application/json" }),
    [token]
  );

  const loadDashboard = useCallback(async () => {
    if (!token) return;
    setError("");
    try {
      const qs = new URLSearchParams({ limit: "15", offset: String(pageOffset) });
      if (statusFilter) qs.set("status", statusFilter);
      const [mResp, cResp, oResp] = await Promise.all([
        fetch(`${apiBase}/api/v1/metrics`, { headers: authHeaders() }),
        fetch(`${apiBase}/api/v1/calls?${qs.toString()}`, { headers: authHeaders() }),
        fetch(`${apiBase}/api/v1/monitoring/ai`, { headers: authHeaders() }),
      ]);
      if (!mResp.ok || !cResp.ok) {
        setError(`API auth/request error (${mResp.status}/${cResp.status}). Verify reviewer token.`);
        return;
      }
      setMetrics(await mResp.json());
      const cData = await cResp.json();
      setCalls(cData.items || []);
      setTotalCalls(cData.total || 0);
      if (oResp.ok) setAiStatus(await oResp.json());
    } catch (err) {
      setError(`Failed to reach VoiceGuard API: ${String(err)}`);
    }
  }, [apiBase, authHeaders, pageOffset, statusFilter, token]);

  const loadCallDetail = useCallback(
    async (callId: string) => {
      if (!token) return;
      setSelectedCallId(callId);
      setBanner("");
      const resp = await fetch(`${apiBase}/api/v1/calls/${encodeURIComponent(callId)}/audit`, {
        headers: authHeaders(),
      });
      if (resp.ok) {
        const data: CallDetail = await resp.json();
        setDetail(data);
        const pending = data.violations.find((v) => v.status === "NEEDS_REVIEW" || v.status === "INCONCLUSIVE");
        setResolveId(pending ? pending.violation_id : "");
      }
    },
    [apiBase, authHeaders, token]
  );

  useEffect(() => {
    void loadDashboard();
  }, [loadDashboard]);

  const submitResolution = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedCallId || !resolveId || resolveRationale.trim().length < 3) {
      setError("Select a pending finding and enter a rationale (min 3 characters).");
      return;
    }
    setError("");
    const resp = await fetch(`${apiBase}/api/v1/calls/${encodeURIComponent(selectedCallId)}/reviews/resolve`, {
      method: "POST",
      headers: authHeaders(),
      body: JSON.stringify({
        violation_id: resolveId,
        outcome: resolveOutcome,
        rationale: resolveRationale.trim(),
      }),
    });
    if (!resp.ok) {
      const body = await resp.json().catch(() => ({}));
      setError(`Resolution failed (${resp.status}): ${body.detail || "Unknown error"}`);
      return;
    }
    setResolveRationale("");
    setBanner(`Finding ${resolveId} resolved as ${resolveOutcome}.`);
    await Promise.all([loadDashboard(), loadCallDetail(selectedCallId)]);
  };

  return (
    <div className="vg-shell">
      <header className="vg-header">
        <div>
          <h1>VoiceGuard Audit &amp; AI Monitoring</h1>
          <p className="vg-sub">Prototype Compliance Dashboard (Reviewer Token Only • Masked Transcripts)</p>
        </div>
        <div className="vg-auth-bar">
          <input
            aria-label="API URL"
            value={apiBase}
            onChange={(e) => setApiBase(e.target.value)}
            placeholder="http://127.0.0.1:8000"
          />
          <input
            aria-label="Reviewer Token"
            type="password"
            value={token}
            onChange={(e) => {
              setToken(e.target.value);
              sessionStorage.setItem("vg_reviewer_token", e.target.value);
            }}
            placeholder="Enter Reviewer Token"
          />
          <button onClick={() => void loadDashboard()}>Refresh</button>
        </div>
      </header>

      {error && <div className="vg-alert vg-error">{error}</div>}
      {banner && <div className="vg-alert vg-ok">{banner}</div>}

      {metrics && (
        <section className="vg-grid">
          <div className="vg-card">
            <h3>Calls Overview</h3>
            <p>Total: {metrics.total_calls}</p>
            <p>Compliant: {metrics.calls_by_status.COMPLIANT || 0}</p>
            <p>Non-Compliant: {metrics.calls_by_status.NON_COMPLIANT || 0}</p>
            <p>Needs Review: {metrics.calls_by_status.NEEDS_REVIEW || 0}</p>
            <p>Inconclusive: {metrics.calls_by_status.INCONCLUSIVE || 0}</p>
          </div>
          <div className="vg-card">
            <h3>AI &amp; Safety Queue</h3>
            <p>Pending AI: {metrics.ai_pending_evaluations}</p>
            <p>Completed AI: {metrics.ai_completed_evaluations}</p>
            <p>Failed / Inconclusive AI: {metrics.ai_failed_evaluations}</p>
            <p>Avg AI Latency: {metrics.ai_avg_latency_ms} ms</p>
            <p>
              AI ({aiStatus?.provider || "groq"}): {aiStatus ? (aiStatus.reachable ? "Online" : "Offline") : "Unknown"} (
              {aiStatus?.context_model || "openai/gpt-oss-20b"})
            </p>
          </div>
          <div className="vg-card">
            <h3>Pipeline Health</h3>
            <p>Audit Completion: {metrics.audit_completion_pct}%</p>
            <p>Events Processed: {metrics.events_processed} / {metrics.total_events}</p>
            <p>Outbox Pending/Retry: {metrics.outbox_pending + metrics.outbox_retry_pending}</p>
            <p>DLQ Events: {metrics.events_dlq}</p>
            <p>Failures/Retries: {metrics.processing_failures}</p>
          </div>
          <div className="vg-card">
            <h3>Policy Violations</h3>
            {Object.entries(metrics.policy_violation_counts).length === 0 && <p>No violations recorded.</p>}
            {Object.entries(metrics.policy_violation_counts).map(([pid, cnt]) => (
              <p key={pid}>
                <strong>{pid}</strong>: {cnt}
              </p>
            ))}
          </div>
        </section>
      )}

      <main className="vg-main">
        <section className="vg-panel">
          <div className="vg-panel-head">
            <h2>Calls ({totalCalls})</h2>
            <select value={statusFilter} onChange={(e) => { setStatusFilter(e.target.value); setPageOffset(0); }}>
              <option value="">All Statuses</option>
              <option value="COMPLIANT">COMPLIANT</option>
              <option value="NON_COMPLIANT">NON_COMPLIANT</option>
              <option value="NEEDS_REVIEW">NEEDS_REVIEW</option>
              <option value="INCONCLUSIVE">INCONCLUSIVE</option>
              <option value="PENDING">PENDING</option>
            </select>
          </div>
          <table className="vg-table">
            <thead>
              <tr>
                <th>Call ID</th>
                <th>Agent</th>
                <th>Status</th>
                <th>Events</th>
                <th>Violations</th>
              </tr>
            </thead>
            <tbody>
              {calls.map((c) => (
                <tr
                  key={c.call_id}
                  className={selectedCallId === c.call_id ? "selected" : ""}
                  onClick={() => void loadCallDetail(c.call_id)}
                >
                  <td>{c.call_id}</td>
                  <td>{c.agent_id}</td>
                  <td><span className={`badge badge-${c.status}`}>{c.status}</span></td>
                  <td>{c.event_count}</td>
                  <td>{c.violation_count}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <div className="vg-pager">
            <button disabled={pageOffset === 0} onClick={() => setPageOffset(Math.max(0, pageOffset - 15))}>
              Prev
            </button>
            <span>Page {Math.floor(pageOffset / 15) + 1}</span>
            <button disabled={pageOffset + 15 >= totalCalls} onClick={() => setPageOffset(pageOffset + 15)}>
              Next
            </button>
          </div>
        </section>

        <section className="vg-panel">
          <h2>Call Audit Details</h2>
          {!detail && <p>Select a call to inspect masked timeline, AI reviews, and resolve findings.</p>}
          {detail && (
            <div className="vg-detail">
              <p>
                <strong>{detail.call.call_id}</strong> | Status: <strong>{detail.call.status}</strong> | Bundle:{" "}
                <code>{detail.call.active_policy_version}</code>
              </p>

              <h3>Masked Conversation Timeline</h3>
              <ul className="vg-list">
                {detail.timeline.map((t) => (
                  <li key={t.event_id}>
                    <strong>#{t.sequence_number} [{t.speaker}]</strong>: {t.masked_text}
                  </li>
                ))}
              </ul>

              <h3>Findings ({detail.violations.length})</h3>
              <ul className="vg-list">
                {detail.violations.map((v) => (
                  <li key={v.violation_id}>
                    <strong>{v.policy_id}</strong> ({v.severity}) — <em>{v.status}</em> [{v.detection_method}]
                    <div>Evidence: <code>{v.evidence_text}</code></div>
                    <div>Rationale: {v.rationale}</div>
                  </li>
                ))}
              </ul>

              <h3>Contextual AI &amp; Llama Guard Reviews ({detail.ai_reviews.length})</h3>
              <ul className="vg-list">
                {detail.ai_reviews.map((r) => (
                  <li key={r.ai_task_id}>
                    <strong>{r.review_purpose}</strong> ({r.status}) | Model: {r.model_name || "-"} | Verdict:{" "}
                    {r.contextual_verdict || "-"} | Guard: {r.safety_classification?.status || "-"} | Retries:{" "}
                    {r.retry_count}
                    {r.error_message && <div className="vg-err-text">Error: {r.error_message}</div>}
                  </li>
                ))}
              </ul>

              <h3>Human Review Resolution</h3>
              <form className="vg-form" onSubmit={(e) => void submitResolution(e)}>
                <select value={resolveId} onChange={(e) => setResolveId(e.target.value)}>
                  <option value="">-- Select Pending Finding --</option>
                  {detail.violations
                    .filter((v) => v.status === "NEEDS_REVIEW" || v.status === "INCONCLUSIVE")
                    .map((v) => (
                      <option key={v.violation_id} value={v.violation_id}>
                        {v.policy_id} ({v.violation_id.slice(0, 8)})
                      </option>
                    ))}
                </select>
                <select
                  value={resolveOutcome}
                  onChange={(e) => setResolveOutcome(e.target.value as "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT")}
                >
                  <option value="RESOLVED_COMPLIANT">RESOLVED_COMPLIANT</option>
                  <option value="RESOLVED_NON_COMPLIANT">RESOLVED_NON_COMPLIANT</option>
                </select>
                <input
                  value={resolveRationale}
                  onChange={(e) => setResolveRationale(e.target.value)}
                  placeholder="Enter reviewer rationale"
                />
                <button type="submit">Resolve Finding</button>
              </form>

              {detail.review_history.length > 0 && (
                <>
                  <h3>Immutable Review History</h3>
                  <ul className="vg-list">
                    {detail.review_history.map((h, i) => (
                      <li key={i}>
                        <code>{String(h.finding_id)}</code>: {String(h.previous_state)} → {String(h.new_state)} by{" "}
                        {String(h.actor_id)} ({String(h.rationale)})
                      </li>
                    ))}
                  </ul>
                </>
              )}
            </div>
          )}
        </section>
      </main>
    </div>
  );
}

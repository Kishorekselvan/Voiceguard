import { ChartCard, ErrorState, LoadingSkeleton } from "../components/ui/CardsAndStates";
import { DataTable, type TableColumn } from "../components/ui/DataTable";
import { MetricCard } from "../components/ui/MetricCard";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { AIProviderStatusOut, AIReviewTaskOut, MetricsOut } from "../types/api";

interface AIMonitoringPageProps {
  aiStatus: AIProviderStatusOut | null;
  aiTasks: AIReviewTaskOut[];
  metrics: MetricsOut | null;
  loading: boolean;
  error: string;
  onRefresh: () => void;
  onSelectCall: (callId: string) => void;
}

export function AIMonitoringPage({
  aiStatus,
  aiTasks,
  metrics,
  loading,
  error,
  onRefresh,
  onSelectCall,
}: AIMonitoringPageProps) {
  const completedContextual = aiTasks.filter(
    (t) =>
      t.review_purpose !== "SAFETY_CLASSIFICATION" &&
      ["SAFE", "VIOLATION_SUSPECTED", "NEEDS_REVIEW", "COMPLETED"].includes(t.status.toUpperCase())
  ).length;
  const completedSafety = aiTasks.filter(
    (t) => t.safety_classification != null && Boolean(t.safety_classification.status)
  ).length;
  const inconclusiveCount = aiTasks.filter((t) => t.status.toUpperCase() === "INCONCLUSIVE").length;

  const lastSuccess = aiTasks.find((t) =>
    ["SAFE", "VIOLATION_SUSPECTED", "NEEDS_REVIEW", "COMPLETED"].includes(t.status.toUpperCase())
  );
  const lastFailure = aiTasks.find((t) => ["FAILED", "TIMEOUT"].includes(t.status.toUpperCase()));

  const pendingCount = metrics?.ai_pending_evaluations ?? 0;
  const completedCount = metrics?.ai_completed_evaluations ?? 0;
  const failedCount = metrics?.ai_failed_evaluations ?? 0;
  const totalTasks = Math.max(1, pendingCount + completedCount + failedCount);

  const taskColumns: TableColumn<AIReviewTaskOut>[] = [
    {
      key: "ai_task_id",
      header: "Task ID",
      render: (t) => <code>{t.ai_task_id.slice(0, 10)}</code>,
    },
    {
      key: "call_id",
      header: "Call ID",
      render: (t) => <code>{t.call_id}</code>,
    },
    {
      key: "event_id",
      header: "Event ID",
      render: (t) => <code>{t.event_id}</code>,
    },
    {
      key: "review_purpose",
      header: "Type",
      render: (t) => <span>{t.review_purpose}</span>,
    },
    {
      key: "model_name",
      header: "Model",
      render: (t) => <code>{t.model_name || "N/A"}</code>,
    },
    {
      key: "status",
      header: "Status",
      render: (t) => <StatusBadge status={t.status} size="sm" />,
    },
    {
      key: "latency",
      header: "Latency",
      align: "right",
      render: (t) => (
        <span>{t.inference_latency_ms != null ? `${t.inference_latency_ms.toFixed(1)} ms` : "N/A"}</span>
      ),
    },
    {
      key: "created_at",
      header: "Created",
      render: (t) => <span className="vg-muted">{new Date(t.created_at).toLocaleString()}</span>,
    },
    {
      key: "error_message",
      header: "Error",
      render: (t) =>
        t.error_message ? <span className="vg-text-danger">{t.error_message.slice(0, 60)}</span> : <span className="vg-muted">-</span>,
    },
  ];

  return (
    <div className="vg-page-stack">
      {error && <ErrorState message={error} onRetry={onRefresh} />}

      {/* Provider Health */}
      <ChartCard
        title="AI Provider Health"
        subtitle="Readiness and configuration from /api/v1/monitoring/ai (no credentials exposed)"
        actions={
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onRefresh} disabled={loading}>
            {loading ? "Refreshing..." : "Refresh"}
          </button>
        }
      >
        {!aiStatus && loading ? (
          <LoadingSkeleton rows={3} />
        ) : aiStatus ? (
          <div className="vg-kv-grid">
            <div className="vg-kv-item">
              <span className="vg-muted">Provider</span>
              <strong>{aiStatus.provider || "openai_compatible"}</strong>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Connectivity / Readiness</span>
              <StatusBadge status={aiStatus.reachable ? "CONNECTED" : "OFFLINE"} size="sm" />
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">AI Mode</span>
              <strong>
                {aiStatus.ai_enabled ? "Enabled" : "Disabled"} •{" "}
                {aiStatus.ai_required ? "Fail-Closed" : "Best-Effort"}
              </strong>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Contextual Model</span>
              <code>{aiStatus.context_model || "proxy-managed"}</code>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Safety Model</span>
              <code>{aiStatus.guard_model || "proxy-managed"}</code>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Last Successful Inference</span>
              <span className="vg-muted">
                {lastSuccess ? new Date(lastSuccess.completed_at || lastSuccess.created_at).toLocaleString() : "None recorded"}
              </span>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Last Failure</span>
              <span className="vg-muted">
                {lastFailure ? new Date(lastFailure.completed_at || lastFailure.created_at).toLocaleString() : "None recorded"}
              </span>
            </div>
          </div>
        ) : null}
        {aiStatus?.error && (
          <div className="vg-alert vg-alert-error" style={{ marginTop: "0.75rem", marginBottom: 0 }}>
            Provider note: {aiStatus.error}
          </div>
        )}
      </ChartCard>

      {/* Evaluation Summary */}
      <section className="vg-kpi-grid" aria-label="AI Evaluation Summary">
        <MetricCard label="Contextual Completed (Recent)" value={completedContextual} tone="green" />
        <MetricCard label="Safety Classifications (Recent)" value={completedSafety} tone="green" />
        <MetricCard label="Pending Evaluations" value={pendingCount} tone="blue" />
        <MetricCard label="Failed Evaluations" value={failedCount} tone="red" />
        <MetricCard label="Inconclusive (Recent)" value={inconclusiveCount} tone="amber" />
        <MetricCard
          label="Avg Inference Latency"
          value={metrics ? `${metrics.ai_avg_latency_ms} ms` : "N/A"}
        />
      </section>

      {/* Stacked Bar + Status Explanations */}
      <div className="vg-two-col">
        <ChartCard title="AI Evaluation Status Breakdown" subtitle="Completed vs Pending vs Failed tasks">
          <div className="vg-stacked-bar" role="img" aria-label="AI evaluation status stacked bar">
            <div
              className="vg-stack-seg vg-stack-green"
              style={{ width: `${(completedCount / totalTasks) * 100}%` }}
              title={`Completed: ${completedCount}`}
            />
            <div
              className="vg-stack-seg vg-stack-blue"
              style={{ width: `${(pendingCount / totalTasks) * 100}%` }}
              title={`Pending: ${pendingCount}`}
            />
            <div
              className="vg-stack-seg vg-stack-red"
              style={{ width: `${(failedCount / totalTasks) * 100}%` }}
              title={`Failed: ${failedCount}`}
            />
          </div>
          <div className="vg-stack-legend">
            <span>Completed: {completedCount}</span>
            <span>Pending: {pendingCount}</span>
            <span>Failed: {failedCount}</span>
          </div>
        </ChartCard>

        <ChartCard title="AI Status Reference" subtitle="How VoiceGuard handles AI states">
          <ul className="vg-ref-list">
            <li><strong>AI disabled:</strong> <code>AI_ENABLED=false</code>; only deterministic rules run.</li>
            <li><strong>AI unavailable / failed:</strong> Proxy unreachable or error; deterministic results kept when <code>AI_REQUIRED=false</code>.</li>
            <li><strong>AI rate limited (429):</strong> Not retried in-request (<code>AI_MAX_RETRIES=0</code>); recorded as <code>FAILED</code>.</li>
            <li><strong>AI pending:</strong> Queued in <code>AIReviewTask</code> for async <code>ai_worker</code> processing.</li>
            <li><strong>AI completed:</strong> Contextual &amp; safety models returned validated verdicts.</li>
          </ul>
        </ChartCard>
      </div>

      {/* AI Task History */}
      <ChartCard title={`AI Task History (${aiTasks.length})`} subtitle="Click a task row to inspect the call">
        <DataTable
          columns={taskColumns}
          rows={aiTasks}
          rowKey={(t) => t.ai_task_id}
          onRowClick={(t) => onSelectCall(t.call_id)}
          emptyTitle="No AI review tasks recorded"
          emptyDescription="AI tasks are created for ambiguous or escalated turns when AI is enabled."
        />
      </ChartCard>
    </div>
  );
}

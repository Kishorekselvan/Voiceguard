import type { AIReviewTaskOut, CallSummaryOut, MetricsOut, ViolationOut } from "../types/api";
import type { NavPage } from "../types/navigation";
import { CallStatusDonutChart, PolicyViolationBarChart } from "../components/charts/ComplianceCharts";
import { ChartCard, EmptyState, LoadingSkeleton } from "../components/ui/CardsAndStates";
import { MetricCard } from "../components/ui/MetricCard";
import { StatusBadge } from "../components/ui/StatusBadge";
import { Timeline, type TimelineEntry } from "../components/ui/Timeline";

interface OverviewPageProps {
  metrics: MetricsOut | null;
  recentCalls: CallSummaryOut[];
  recentViolations: ViolationOut[];
  recentAiReviews: AIReviewTaskOut[];
  loadingActivity: boolean;
  onNavigate: (page: NavPage) => void;
  onFilterCallsByStatus: (status: string) => void;
  onInspectCall: (callId: string) => void;
  onSelectPolicy: (policyId: string) => void;
  onOpenIngestionTab: (tab: "single" | "batch" | "audio") => void;
}

export function OverviewPage({
  metrics,
  recentCalls,
  recentViolations,
  recentAiReviews,
  loadingActivity,
  onNavigate,
  onFilterCallsByStatus,
  onInspectCall,
  onSelectPolicy,
  onOpenIngestionTab,
}: OverviewPageProps) {
  if (!metrics) {
    return <LoadingSkeleton rows={6} />;
  }

  const aiTotal =
    metrics.ai_completed_evaluations + metrics.ai_pending_evaluations + metrics.ai_failed_evaluations;

  const eventCompletionPct =
    metrics.total_events > 0 ? ((metrics.events_processed / metrics.total_events) * 100).toFixed(1) : "0.0";

  const activityItems: Array<TimelineEntry & { sortTime: number }> = [
    ...recentCalls.map((c) => ({
      id: `call-${c.call_id}`,
      timestamp: new Date(c.updated_at).toLocaleString(),
      sortTime: Date.parse(c.updated_at) || 0,
      title: `Call ${c.call_id} (${c.agent_id})`,
      subtitle: `${c.event_count} turn(s) • ${c.violation_count} finding(s)`,
      badge: <StatusBadge status={c.status} size="sm" />,
    })),
    ...recentViolations.map((v) => ({
      id: `viol-${v.violation_id}`,
      timestamp: new Date(v.created_at).toLocaleString(),
      sortTime: Date.parse(v.created_at) || 0,
      title: `Violation ${v.policy_id} on ${v.call_id}`,
      subtitle: `${v.severity} • ${v.detection_method}`,
      badge: <StatusBadge status={v.status} size="sm" />,
    })),
    ...recentAiReviews.map((r) => {
      const ts = r.completed_at || r.created_at;
      return {
        id: `ai-${r.ai_task_id}`,
        timestamp: new Date(ts).toLocaleString(),
        sortTime: Date.parse(ts) || 0,
        title: `AI ${r.review_purpose} on ${r.call_id}`,
        subtitle: r.model_name ? `Model ${r.model_name}` : "Awaiting/skipped model",
        badge: <StatusBadge status={r.status} size="sm" />,
      };
    }),
  ]
    .sort((a, b) => b.sortTime - a.sortTime)
    .slice(0, 10);

  return (
    <div className="vg-page-stack">
      {/* Empty State when zero calls exist */}
      {metrics.total_calls === 0 && (
        <EmptyState
          title="No calls ingested yet"
          description="VoiceGuard is ready. Submit a transcript through Transcript Ingestion or run `make demo` to evaluate synthetic conversations."
          action={
            <button
              type="button"
              className="vg-btn vg-btn-primary"
              onClick={() => onOpenIngestionTab("single")}
            >
              Submit First Transcript
            </button>
          }
        />
      )}

      {/* Quick Actions */}
      <section className="vg-card vg-quick-actions" aria-label="Quick Actions">
        <div className="vg-quick-title">Quick Actions</div>
        <div className="vg-quick-btns">
          <button
            type="button"
            className="vg-btn vg-btn-primary"
            onClick={() => onOpenIngestionTab("single")}
          >
            Submit Transcript
          </button>
          <button
            type="button"
            className="vg-btn vg-btn-secondary"
            onClick={() => onOpenIngestionTab("batch")}
          >
            Submit Batch
          </button>
          <button
            type="button"
            className="vg-btn vg-btn-secondary"
            onClick={() => onOpenIngestionTab("audio")}
          >
            Upload Audio
          </button>
          <button
            type="button"
            className="vg-btn vg-btn-secondary"
            onClick={() => onNavigate("review-queue")}
          >
            View Review Queue
          </button>
          <button
            type="button"
            className="vg-btn vg-btn-secondary"
            onClick={() => {
              onFilterCallsByStatus("");
              onNavigate("calls");
            }}
          >
            View Calls
          </button>
        </div>
      </section>

      {/* 8 Summary Metric Cards */}
      <section className="vg-kpi-grid" aria-label="Summary Metrics">
        <MetricCard
          label="Total Calls"
          value={metrics.total_calls}
          subtitle={`${metrics.audit_completion_pct}% call audits completed`}
          tooltip="Total voice-agent calls registered in PostgreSQL"
          onClick={() => {
            onFilterCallsByStatus("");
            onNavigate("calls");
          }}
        />
        <MetricCard
          label="Transcript Events"
          value={metrics.total_events}
          subtitle={`${metrics.events_processed} processed`}
          tooltip="Total transcript turns ingested via /api/v1/events"
        />
        <MetricCard
          label="Compliant Calls"
          value={metrics.calls_by_status.COMPLIANT || 0}
          tone="green"
          tooltip="Calls passing all deterministic and AI checks"
          onClick={() => onFilterCallsByStatus("COMPLIANT")}
        />
        <MetricCard
          label="Non-Compliant Calls"
          value={metrics.calls_by_status.NON_COMPLIANT || 0}
          tone="red"
          tooltip="Calls with at least one confirmed policy violation"
          onClick={() => onFilterCallsByStatus("NON_COMPLIANT")}
        />
        <MetricCard
          label="Calls Needing Review"
          value={metrics.calls_by_status.NEEDS_REVIEW || 0}
          tone="amber"
          subtitle={`${metrics.needs_review_findings} open finding(s)`}
          tooltip="Calls escalated for human reviewer decision"
          onClick={() => onNavigate("review-queue")}
        />
        <MetricCard
          label="Pending Audits"
          value={metrics.calls_by_status.PENDING || 0}
          tone="blue"
          tooltip="Calls awaiting worker audit completion"
          onClick={() => onFilterCallsByStatus("PENDING")}
        />
        <MetricCard
          label="Confirmed Violations"
          value={metrics.confirmed_violations}
          tone="red"
          subtitle={`${metrics.total_violations} total findings`}
          tooltip="Deterministic or reviewer-confirmed policy violations"
          onClick={() => onNavigate("policies")}
        />
        <MetricCard
          label="AI Evaluations"
          value={aiTotal}
          tone="blue"
          subtitle={`${metrics.ai_completed_evaluations} ok • ${metrics.ai_pending_evaluations} pending • ${metrics.ai_failed_evaluations} failed`}
          tooltip="Contextual and safety AIReviewTask records"
          onClick={() => onNavigate("ai-monitoring")}
        />
      </section>

      {/* Charts Row */}
      <div className="vg-two-col">
        <CallStatusDonutChart
          callsByStatus={metrics.calls_by_status}
          totalCalls={metrics.total_calls}
          onSelectStatus={onFilterCallsByStatus}
        />
        <PolicyViolationBarChart
          policyCounts={metrics.policy_violation_counts}
          onSelectPolicy={onSelectPolicy}
        />
      </div>

      {/* Processing Overview + Recent Activity */}
      <div className="vg-two-col">
        <ChartCard
          title="Processing Overview"
          subtitle="Event-level pipeline throughput vs. call-level audit completion"
        >
          <div className="vg-proc-grid">
            <div className="vg-proc-item">
              <span className="vg-muted">Total Transcript Events</span>
              <strong>{metrics.total_events}</strong>
            </div>
            <div className="vg-proc-item">
              <span className="vg-muted">Processed Events</span>
              <strong>
                {metrics.events_processed} ({eventCompletionPct}%)
              </strong>
            </div>
            <div className="vg-proc-item">
              <span className="vg-muted">Pending Events</span>
              <strong>{metrics.events_pending}</strong>
            </div>
            <div className="vg-proc-item">
              <span className="vg-muted">Outbox Pending</span>
              <strong>{metrics.outbox_pending}</strong>
            </div>
            <div className="vg-proc-item">
              <span className="vg-muted">Retry-Pending Events</span>
              <strong>{metrics.outbox_retry_pending}</strong>
            </div>
            <div className="vg-proc-item">
              <span className="vg-muted">DLQ Messages</span>
              <strong className={metrics.events_dlq > 0 ? "vg-text-danger" : ""}>
                {metrics.events_dlq}
              </strong>
            </div>
          </div>
          <div className="vg-proc-note">
            <strong>Call-Level Audit Completion:</strong> {metrics.audit_completion_pct}% of registered calls have
            completed initial evaluation (distinct from per-turn event processing above).
          </div>
        </ChartCard>

        <ChartCard
          title="Recent Activity"
          subtitle="Latest persisted calls, violations, and AI review tasks"
          actions={
            recentCalls[0] && (
              <button
                type="button"
                className="vg-btn vg-btn-secondary"
                onClick={() => onInspectCall(recentCalls[0].call_id)}
              >
                Inspect Latest Call
              </button>
            )
          }
        >
          {loadingActivity && activityItems.length === 0 ? (
            <LoadingSkeleton rows={4} />
          ) : (
            <Timeline
              entries={activityItems}
              emptyText="No recent calls, violations, or AI tasks recorded yet."
            />
          )}
        </ChartCard>
      </div>
    </div>
  );
}

import { ChartCard, ErrorState, LoadingSkeleton } from "../components/ui/CardsAndStates";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { AIProviderStatusOut, MetricsOut, ReadyResponse } from "../types/api";

interface SystemHealthPageProps {
  ready: ReadyResponse | null;
  readyError: string;
  metrics: MetricsOut | null;
  aiStatus: AIProviderStatusOut | null;
  lastCheck: Date | null;
  loading: boolean;
  onRefresh: () => void;
}

export function SystemHealthPage({
  ready,
  readyError,
  metrics,
  aiStatus,
  lastCheck,
  loading,
  onRefresh,
}: SystemHealthPageProps) {
  const services = [
    {
      name: "FastAPI Backend",
      state: ready ? "READY" : "OFFLINE",
      detail: ready ? `Bundle ${ready.policy_bundle_version} (${ready.policy_count} policies)` : readyError || "Unreachable",
    },
    {
      name: "PostgreSQL 16",
      state: ready?.database === "ok" ? "OK" : "OFFLINE",
      detail: ready ? `Database health: ${ready.database}` : "Unavailable",
    },
    {
      name: "Apache Kafka (KRaft)",
      state: ready?.kafka === "ok" ? "OK" : ready?.kafka === "disabled" ? "DISABLED" : "OFFLINE",
      detail: ready ? `Kafka enabled: ${String(ready.kafka_enabled)} (${ready.kafka})` : "Unavailable",
    },
    {
      name: "Redis Cache & Rate Limiter",
      state: ready?.redis_connected ? "CONNECTED" : "DISABLED",
      detail: ready?.redis_connected ? "Connected" : "Not configured / optional in dev profile",
    },
    {
      name: "Audit Worker & Outbox Publisher",
      state: !ready ? "OFFLINE" : (metrics?.outbox_failed ?? 0) > 0 || (metrics?.events_dlq ?? 0) > 0 ? "DEGRADED" : "OK",
      detail: metrics
        ? `Processed: ${metrics.events_processed}/${metrics.total_events} • Outbox published: ${metrics.outbox_published}`
        : "Metrics unavailable",
    },
    {
      name: "AI Worker",
      state: !aiStatus?.ai_enabled ? "DISABLED" : (metrics?.ai_failed_evaluations ?? 0) > 0 ? "DEGRADED" : "OK",
      detail: metrics
        ? `Completed: ${metrics.ai_completed_evaluations} • Pending: ${metrics.ai_pending_evaluations} • Failed: ${metrics.ai_failed_evaluations}`
        : "Metrics unavailable",
    },
    {
      name: "Cloudflare AI Proxy",
      state: !aiStatus ? "OFFLINE" : !aiStatus.ai_enabled ? "DISABLED" : aiStatus.reachable ? "CONNECTED" : "OFFLINE",
      detail: aiStatus
        ? `Provider: ${aiStatus.provider || "openai_compatible"} • ${aiStatus.error || "Healthy"}`
        : "Readiness unavailable",
    },
    {
      name: "Frontend SPA",
      state: "ACTIVE",
      detail: "React + Vite client running in browser",
    },
  ];

  return (
    <div className="vg-page-stack">
      {readyError && <ErrorState title="Backend Readiness Issue" message={readyError} onRetry={onRefresh} />}

      <ChartCard
        title="Service & Infrastructure Readiness"
        subtitle={`Last health check: ${lastCheck ? lastCheck.toLocaleString() : "Pending"}`}
        actions={
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onRefresh} disabled={loading}>
            {loading ? "Checking..." : "Refresh Health"}
          </button>
        }
      >
        {loading && !ready ? (
          <LoadingSkeleton rows={4} />
        ) : (
          <div className="vg-health-grid">
            {services.map((svc) => (
              <div key={svc.name} className="vg-finding-card">
                <div className="vg-finding-head">
                  <strong>{svc.name}</strong>
                  <StatusBadge status={svc.state} size="sm" />
                </div>
                <p className="vg-muted" style={{ marginTop: "0.4rem" }}>
                  {svc.detail}
                </p>
              </div>
            ))}
          </div>
        )}
      </ChartCard>

      <div className="vg-two-col">
        <ChartCard title="Outbox, DLQ & Queue Metrics" subtitle="Live counters from /api/v1/metrics">
          {metrics ? (
            <div className="vg-kv-grid">
              <div className="vg-kv-item">
                <span className="vg-muted">Outbox Pending</span>
                <strong>{metrics.outbox_pending}</strong>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Retry-Pending</span>
                <strong>{metrics.outbox_retry_pending}</strong>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Outbox Failed</span>
                <strong className={metrics.outbox_failed > 0 ? "vg-text-danger" : ""}>
                  {metrics.outbox_failed}
                </strong>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">DLQ Messages</span>
                <strong className={metrics.events_dlq > 0 ? "vg-text-danger" : ""}>
                  {metrics.events_dlq}
                </strong>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Processing Failures</span>
                <strong>{metrics.processing_failures}</strong>
              </div>
              <div className="vg-kv-item">
                <span className="vg-muted">Events Pending</span>
                <strong>{metrics.events_pending}</strong>
              </div>
            </div>
          ) : (
            <LoadingSkeleton rows={3} />
          )}
        </ChartCard>

        <ChartCard
          title="Host & Broker Telemetry"
          subtitle="Uninstrumented low-level metrics are reported honestly"
        >
          <div className="vg-kv-grid">
            <div className="vg-kv-item">
              <span className="vg-muted">Kafka Consumer Lag (Per Partition)</span>
              <span className="vg-muted">Not instrumented</span>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Container CPU Usage</span>
              <span className="vg-muted">Not instrumented</span>
            </div>
            <div className="vg-kv-item">
              <span className="vg-muted">Container Memory Usage</span>
              <span className="vg-muted">Not instrumented</span>
            </div>
          </div>
        </ChartCard>
      </div>
    </div>
  );
}

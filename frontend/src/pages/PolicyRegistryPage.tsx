import { ChartCard, ErrorState, LoadingSkeleton } from "../components/ui/CardsAndStates";
import { DataTable, type TableColumn } from "../components/ui/DataTable";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { MetricsOut, PoliciesResponseOut, PolicySummaryOut, ViolationOut } from "../types/api";

interface PolicyRegistryPageProps {
  bundle: PoliciesResponseOut | null;
  metrics: MetricsOut | null;
  selectedPolicyId: string | null;
  policyViolations: ViolationOut[];
  loading: boolean;
  loadingViolations: boolean;
  error: string;
  onRefresh: () => void;
  onSelectPolicy: (policyId: string) => void;
  onSelectCall: (callId: string) => void;
}

export function PolicyRegistryPage({
  bundle,
  metrics,
  selectedPolicyId,
  policyViolations,
  loading,
  loadingViolations,
  error,
  onRefresh,
  onSelectPolicy,
  onSelectCall,
}: PolicyRegistryPageProps) {
  const policies = bundle?.policies || [];
  const activePolicy: PolicySummaryOut | null =
    policies.find((p) => p.policy_id === selectedPolicyId) || policies[0] || null;

  const violationColumns: TableColumn<ViolationOut>[] = [
    { key: "call_id", header: "Call ID", render: (v) => <code>{v.call_id}</code> },
    { key: "severity", header: "Severity", render: (v) => <StatusBadge status={v.severity} size="sm" /> },
    { key: "status", header: "Status", render: (v) => <StatusBadge status={v.status} size="sm" /> },
    { key: "method", header: "Method", render: (v) => <code>{v.detection_method}</code> },
    { key: "evidence", header: "Evidence", render: (v) => <code>{v.evidence_text}</code> },
  ];

  return (
    <div className="vg-page-stack">
      <div className="vg-warning-banner" role="note">
        <strong>Prototype Policy Assumptions:</strong> Current <code>P01</code>–<code>P07</code> policies (bundle{" "}
        <code>{bundle?.bundle_version || "N/A"}</code>) are prototype assumptions (
        <code>approved_by_yubi: false</code>), not confirmed Yubi-approved internal policies.
      </div>

      {error && <ErrorState message={error} onRetry={onRefresh} />}

      <ChartCard
        title={`Policy Registry (${policies.length} policies)`}
        subtitle={bundle ? `Provenance: ${bundle.provenance}` : "Loading policy bundle..."}
        actions={
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onRefresh} disabled={loading}>
            {loading ? "Loading..." : "Refresh"}
          </button>
        }
      >
        {loading && policies.length === 0 ? (
          <LoadingSkeleton rows={4} />
        ) : (
          <div className="vg-policy-grid">
            {policies.map((p) => {
              const count = metrics?.policy_violation_counts?.[p.policy_id] ?? 0;
              const isSelected = activePolicy?.policy_id === p.policy_id;
              return (
                <button
                  key={p.policy_id}
                  type="button"
                  className={`vg-policy-card ${isSelected ? "vg-policy-selected" : ""}`}
                  onClick={() => onSelectPolicy(p.policy_id)}
                >
                  <div className="vg-finding-head">
                    <strong>
                      {p.policy_id} — {p.name}
                    </strong>
                    <StatusBadge status={p.severity} size="sm" />
                  </div>
                  <p className="vg-muted">{p.description}</p>
                  <div className="vg-policy-meta">
                    <span>Version: <code>{p.version}</code></span>
                    <span>Method: <code>{p.detection_method}</code></span>
                    <span>Enabled: <strong>{p.enabled ? "Yes" : "No"}</strong></span>
                    <span>Yubi Approved: <strong>{p.approved_by_yubi ? "Yes" : "No"}</strong></span>
                    <span>Findings: <strong>{count}</strong></span>
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </ChartCard>

      {activePolicy && (
        <ChartCard
          title={`${activePolicy.policy_id}: ${activePolicy.name} — Associated Findings (${policyViolations.length})`}
          subtitle={`Provenance: ${activePolicy.source_provenance} • Rules: ${activePolicy.rule_count} • Speaker scope: ${activePolicy.applicable_speaker}`}
        >
          {loadingViolations ? (
            <LoadingSkeleton rows={3} />
          ) : (
            <DataTable
              columns={violationColumns}
              rows={policyViolations}
              rowKey={(v) => v.violation_id}
              onRowClick={(v) => onSelectCall(v.call_id)}
              emptyTitle={`No findings recorded for ${activePolicy.policy_id}`}
              emptyDescription="Violations matching this policy will appear here once audited."
            />
          )}
        </ChartCard>
      )}
    </div>
  );
}

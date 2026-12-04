import { ChartCard, EmptyState } from "../ui/CardsAndStates";

const CALL_STATUS_SERIES = [
  { key: "COMPLIANT", label: "COMPLIANT", color: "#16a34a" },
  { key: "NON_COMPLIANT", label: "NON_COMPLIANT", color: "#dc2626" },
  { key: "NEEDS_REVIEW", label: "NEEDS_REVIEW", color: "#d97706" },
  { key: "INCONCLUSIVE", label: "INCONCLUSIVE", color: "#64748b" },
  { key: "PENDING", label: "PENDING", color: "#2563eb" },
];

export const POLICY_LABELS: Array<{ id: string; name: string }> = [
  { id: "P01", name: "P01 Data Privacy" },
  { id: "P02", name: "P02 Authentication & Security" },
  { id: "P03", name: "P03 Procedural Compliance" },
  { id: "P04", name: "P04 Financial Communication" },
  { id: "P05", name: "P05 Content Safety" },
  { id: "P06", name: "P06 Information Integrity" },
  { id: "P07", name: "P07 Escalation & Handover" },
];

export function CallStatusDonutChart({
  callsByStatus,
  totalCalls,
  onSelectStatus,
}: {
  callsByStatus: Record<string, number>;
  totalCalls: number;
  onSelectStatus?: (status: string) => void;
}) {
  const radius = 56;
  const circumference = 2 * Math.PI * radius;
  const total = CALL_STATUS_SERIES.reduce((sum, s) => sum + (callsByStatus[s.key] || 0), 0);

  let cumulativeOffset = 0;

  return (
    <ChartCard
      title="Compliance Overview"
      subtitle="Call status distribution across audited conversations"
    >
      {totalCalls === 0 || total === 0 ? (
        <EmptyState
          title="No calls recorded yet"
          description="Submit a transcript or run the sample evaluation to populate call compliance distribution."
        />
      ) : (
        <div className="vg-donut-layout">
          <svg
            viewBox="0 0 160 160"
            className="vg-donut-svg"
            role="img"
            aria-label="Call status distribution donut chart"
          >
            <circle
              cx="80"
              cy="80"
              r={radius}
              fill="transparent"
              stroke="#e2e8f0"
              strokeWidth="22"
            />
            {CALL_STATUS_SERIES.map((series) => {
              const count = callsByStatus[series.key] || 0;
              if (count === 0) return null;
              const fraction = count / total;
              const dashLength = fraction * circumference;
              const dashArray = `${dashLength} ${circumference - dashLength}`;
              const dashOffset = -cumulativeOffset;
              cumulativeOffset += dashLength;
              return (
                <circle
                  key={series.key}
                  cx="80"
                  cy="80"
                  r={radius}
                  fill="transparent"
                  stroke={series.color}
                  strokeWidth="22"
                  strokeDasharray={dashArray}
                  strokeDashoffset={dashOffset}
                  transform="rotate(-90 80 80)"
                >
                  <title>{`${series.label}: ${count} (${((count / total) * 100).toFixed(1)}%)`}</title>
                </circle>
              );
            })}
            <text x="80" y="76" textAnchor="middle" className="vg-donut-total">
              {totalCalls}
            </text>
            <text x="80" y="94" textAnchor="middle" className="vg-donut-sub">
              Calls
            </text>
          </svg>

          <ul className="vg-legend-list">
            {CALL_STATUS_SERIES.map((series) => {
              const count = callsByStatus[series.key] || 0;
              const pct = total > 0 ? ((count / total) * 100).toFixed(1) : "0.0";
              return (
                <li key={series.key}>
                  <button
                    type="button"
                    className="vg-legend-btn"
                    onClick={() => onSelectStatus?.(series.key)}
                    title={`Filter calls by ${series.label}`}
                  >
                    <span className="vg-legend-swatch" style={{ background: series.color }} aria-hidden="true" />
                    <span className="vg-legend-name">{series.label}</span>
                    <span className="vg-legend-val">
                      {count} ({pct}%)
                    </span>
                  </button>
                </li>
              );
            })}
          </ul>
        </div>
      )}
    </ChartCard>
  );
}

export function PolicyViolationBarChart({
  policyCounts,
  onSelectPolicy,
}: {
  policyCounts: Record<string, number>;
  onSelectPolicy?: (policyId: string) => void;
}) {
  const maxVal = Math.max(1, ...POLICY_LABELS.map((p) => policyCounts[p.id] || 0));

  return (
    <ChartCard
      title="Policy Violation Analytics"
      subtitle="Findings by prototype policy P01–P07 (click a bar to inspect)"
    >
      <div className="vg-hbar-list" role="list" aria-label="Policy violation counts">
        {POLICY_LABELS.map((p) => {
          const count = policyCounts[p.id] || 0;
          const widthPct = (count / maxVal) * 100;
          return (
            <button
              key={p.id}
              type="button"
              role="listitem"
              className="vg-hbar-row"
              onClick={() => onSelectPolicy?.(p.id)}
              title={`${p.name}: ${count} finding(s)`}
            >
              <span className="vg-hbar-label">{p.name}</span>
              <span className="vg-hbar-track">
                <span
                  className="vg-hbar-fill"
                  style={{ width: `${count > 0 ? Math.max(widthPct, 4) : 0}%` }}
                />
              </span>
              <span className="vg-hbar-count">{count}</span>
            </button>
          );
        })}
      </div>
    </ChartCard>
  );
}

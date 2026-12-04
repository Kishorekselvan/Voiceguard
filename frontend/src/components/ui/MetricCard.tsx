interface MetricCardProps {
  label: string;
  value: string | number;
  subtitle?: string;
  tooltip?: string;
  tone?: "default" | "green" | "red" | "amber" | "blue";
  onClick?: () => void;
}

export function MetricCard({ label, value, subtitle, tooltip, tone = "default", onClick }: MetricCardProps) {
  const Tag = onClick ? "button" : "div";
  return (
    <Tag
      type={onClick ? "button" : undefined}
      className={`vg-metric-card vg-metric-${tone} ${onClick ? "vg-metric-clickable" : ""}`}
      onClick={onClick}
      title={tooltip}
    >
      <div className="vg-metric-head">
        <span className="vg-metric-label">{label}</span>
        {tooltip && (
          <span className="vg-tooltip-icon" aria-label={tooltip} title={tooltip}>
            ?
          </span>
        )}
      </div>
      <div className="vg-metric-value">{value}</div>
      {subtitle && <div className="vg-metric-sub">{subtitle}</div>}
    </Tag>
  );
}

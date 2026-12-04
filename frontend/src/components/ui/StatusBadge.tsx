interface StatusBadgeProps {
  status: string;
  size?: "sm" | "md";
}

function getTone(status: string): string {
  const s = status.toUpperCase();
  if (["COMPLIANT", "SAFE", "RESOLVED_COMPLIANT", "OK", "READY", "CONNECTED", "PUBLISHED", "ACTIVE"].includes(s)) {
    return "green";
  }
  if (["NON_COMPLIANT", "CRITICAL", "FAILED", "UNSAFE", "RESOLVED_NON_COMPLIANT", "ERROR", "OFFLINE"].includes(s)) {
    return "red";
  }
  if (["NEEDS_REVIEW", "HIGH", "VIOLATION_SUSPECTED", "RETRY_PENDING", "DEGRADED"].includes(s)) {
    return "amber";
  }
  if (["PENDING", "MEDIUM", "PUBLISHING", "IN_PROGRESS"].includes(s)) {
    return "blue";
  }
  return "grey";
}

export function StatusBadge({ status, size = "md" }: StatusBadgeProps) {
  const tone = getTone(status);
  return (
    <span className={`vg-badge vg-badge-${tone} vg-badge-${size}`} aria-label={`Status: ${status}`}>
      <span className="vg-badge-dot" aria-hidden="true" />
      <span>{status}</span>
    </span>
  );
}

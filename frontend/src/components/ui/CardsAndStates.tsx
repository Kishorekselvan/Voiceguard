import type { ReactNode } from "react";

interface ChartCardProps {
  title: string;
  subtitle?: string;
  actions?: ReactNode;
  children: ReactNode;
}

export function ChartCard({ title, subtitle, actions, children }: ChartCardProps) {
  return (
    <section className="vg-card vg-chart-card">
      <div className="vg-card-head">
        <div>
          <h3 className="vg-card-title">{title}</h3>
          {subtitle && <p className="vg-muted">{subtitle}</p>}
        </div>
        {actions && <div className="vg-card-actions">{actions}</div>}
      </div>
      <div className="vg-chart-body">{children}</div>
    </section>
  );
}

export function EmptyState({
  title,
  description,
  action,
}: {
  title: string;
  description: string;
  action?: ReactNode;
}) {
  return (
    <div className="vg-empty-state" role="status">
      <div className="vg-empty-title">{title}</div>
      <p className="vg-muted">{description}</p>
      {action && <div className="vg-empty-action">{action}</div>}
    </div>
  );
}

export function ErrorState({
  title = "Unable to load data",
  message,
  onRetry,
}: {
  title?: string;
  message: string;
  onRetry?: () => void;
}) {
  return (
    <div className="vg-error-state" role="alert">
      <div>
        <strong>{title}</strong>
        <p className="vg-muted">{message}</p>
      </div>
      {onRetry && (
        <button type="button" className="vg-btn vg-btn-secondary" onClick={onRetry}>
          Retry
        </button>
      )}
    </div>
  );
}

export function LoadingSkeleton({ rows = 4 }: { rows?: number }) {
  return (
    <div className="vg-skeleton-wrap" aria-busy="true" aria-label="Loading content">
      {Array.from({ length: rows }).map((_, i) => (
        <div key={i} className="vg-skeleton-line" />
      ))}
    </div>
  );
}

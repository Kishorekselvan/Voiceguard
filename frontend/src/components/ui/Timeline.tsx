import type { ReactNode } from "react";

export interface TimelineEntry {
  id: string;
  timestamp: string;
  title: string;
  subtitle?: string;
  badge?: ReactNode;
}

export function Timeline({
  entries,
  emptyText = "No timeline events recorded yet.",
}: {
  entries: TimelineEntry[];
  emptyText?: string;
}) {
  if (entries.length === 0) {
    return <p className="vg-muted">{emptyText}</p>;
  }

  return (
    <ol className="vg-timeline">
      {entries.map((item) => (
        <li key={item.id} className="vg-timeline-item">
          <div className="vg-timeline-dot" aria-hidden="true" />
          <div className="vg-timeline-content">
            <div className="vg-timeline-head">
              <strong>{item.title}</strong>
              {item.badge}
            </div>
            {item.subtitle && <div className="vg-timeline-sub">{item.subtitle}</div>}
            <div className="vg-timeline-time">{item.timestamp}</div>
          </div>
        </li>
      ))}
    </ol>
  );
}

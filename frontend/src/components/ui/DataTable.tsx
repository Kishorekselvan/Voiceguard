import type { ReactNode } from "react";

export interface TableColumn<T> {
  key: string;
  header: string;
  align?: "left" | "right";
  render: (row: T) => ReactNode;
}

interface DataTableProps<T> {
  columns: TableColumn<T>[];
  rows: T[];
  rowKey: (row: T) => string;
  onRowClick?: (row: T) => void;
  selectedKey?: string | null;
  emptyTitle?: string;
  emptyDescription?: string;
}

export function DataTable<T>({
  columns,
  rows,
  rowKey,
  onRowClick,
  selectedKey,
  emptyTitle = "No records found",
  emptyDescription = "Try adjusting your filters or submitting new data.",
}: DataTableProps<T>) {
  if (rows.length === 0) {
    return (
      <div className="vg-empty-state">
        <div className="vg-empty-title">{emptyTitle}</div>
        <p className="vg-muted">{emptyDescription}</p>
      </div>
    );
  }

  return (
    <div className="vg-table-wrap">
      <table className="vg-table">
        <thead>
          <tr>
            {columns.map((col) => (
              <th key={col.key} style={{ textAlign: col.align || "left" }}>
                {col.header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const key = rowKey(row);
            const selected = selectedKey === key;
            return (
              <tr
                key={key}
                className={`${onRowClick ? "vg-row-clickable" : ""} ${selected ? "vg-row-selected" : ""}`}
                onClick={onRowClick ? () => onRowClick(row) : undefined}
              >
                {columns.map((col) => (
                  <td key={col.key} style={{ textAlign: col.align || "left" }}>
                    {col.render(row)}
                  </td>
                ))}
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

export function SearchBar({
  value,
  onChange,
  placeholder = "Search...",
  label = "Search",
}: {
  value: string;
  onChange: (val: string) => void;
  placeholder?: string;
  label?: string;
}) {
  return (
    <div className="vg-search-bar">
      <label className="vg-sr-only" htmlFor={`search-${label}`}>
        {label}
      </label>
      <input
        id={`search-${label}`}
        type="search"
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder={placeholder}
      />
    </div>
  );
}

export function FilterPanel({ children }: { children: ReactNode }) {
  return <div className="vg-filter-panel">{children}</div>;
}

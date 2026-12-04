import { useMemo, useState } from "react";
import { CallDetailView } from "../components/CallDetailView";
import { ChartCard, ErrorState, LoadingSkeleton } from "../components/ui/CardsAndStates";
import { DataTable, FilterPanel, SearchBar, type TableColumn } from "../components/ui/DataTable";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { CallAuditDetailOut, CallSummaryOut } from "../types/api";

interface CallsPageProps {
  calls: CallSummaryOut[];
  total: number;
  offset: number;
  limit: number;
  statusFilter: string;
  loading: boolean;
  error: string;
  selectedDetail: CallAuditDetailOut | null;
  loadingDetail: boolean;
  onStatusFilterChange: (status: string) => void;
  onPageChange: (nextOffset: number) => void;
  onRefresh: () => void;
  onSelectCall: (callId: string) => void;
  onClearSelectedCall: () => void;
  onResolveFinding: (
    callId: string,
    payload: { violation_id: string; outcome: "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT"; rationale: string }
  ) => Promise<void>;
}

export function CallsPage({
  calls,
  total,
  offset,
  limit,
  statusFilter,
  loading,
  error,
  selectedDetail,
  loadingDetail,
  onStatusFilterChange,
  onPageChange,
  onRefresh,
  onSelectCall,
  onClearSelectedCall,
  onResolveFinding,
}: CallsPageProps) {
  const [search, setSearch] = useState("");
  const [agentFilter, setAgentFilter] = useState("");
  const [sortBy, setSortBy] = useState<"updated_desc" | "violations_desc" | "call_id_asc">("updated_desc");

  const filteredCalls = useMemo(() => {
    const q = search.trim().toLowerCase();
    const ag = agentFilter.trim().toLowerCase();
    const list = calls.filter((c) => {
      if (q && !c.call_id.toLowerCase().includes(q)) return false;
      if (ag && !c.agent_id.toLowerCase().includes(ag)) return false;
      return true;
    });

    if (sortBy === "violations_desc") {
      return [...list].sort((a, b) => b.violation_count - a.violation_count);
    }
    if (sortBy === "call_id_asc") {
      return [...list].sort((a, b) => a.call_id.localeCompare(b.call_id));
    }
    return list;
  }, [agentFilter, calls, search, sortBy]);

  if (loadingDetail) {
    return (
      <div className="vg-card">
        <LoadingSkeleton rows={6} />
      </div>
    );
  }

  if (selectedDetail) {
    return (
      <CallDetailView
        detail={selectedDetail}
        onBack={onClearSelectedCall}
        onResolveFinding={(payload) => onResolveFinding(selectedDetail.call.call_id, payload)}
      />
    );
  }

  const columns: TableColumn<CallSummaryOut>[] = [
    {
      key: "call_id",
      header: "Call ID",
      render: (c) => <code>{c.call_id}</code>,
    },
    {
      key: "agent_id",
      header: "Agent ID",
      render: (c) => <span>{c.agent_id}</span>,
    },
    {
      key: "event_count",
      header: "Turns",
      align: "right",
      render: (c) => <span>{c.event_count}</span>,
    },
    {
      key: "status",
      header: "Call Status",
      render: (c) => <StatusBadge status={c.status} size="sm" />,
    },
    {
      key: "violation_count",
      header: "Violations",
      align: "right",
      render: (c) => <strong>{c.violation_count}</strong>,
    },
    {
      key: "updated_at",
      header: "Last Activity",
      render: (c) => <span className="vg-muted">{new Date(c.updated_at).toLocaleString()}</span>,
    },
    {
      key: "actions",
      header: "Actions",
      align: "right",
      render: (c) => (
        <button
          type="button"
          className="vg-btn vg-btn-secondary"
          onClick={(e) => {
            e.stopPropagation();
            onSelectCall(c.call_id);
          }}
        >
          Investigate
        </button>
      ),
    },
  ];

  const currentPage = Math.floor(offset / limit) + 1;
  const totalPages = Math.max(1, Math.ceil(total / limit));

  return (
    <div className="vg-page-stack">
      {error && <ErrorState message={error} onRetry={onRefresh} />}

      <ChartCard
        title={`Calls Directory (${total} total)`}
        subtitle="Select any call to inspect its masked conversation timeline, violations, AI reviews, and resolution history."
        actions={
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onRefresh} disabled={loading}>
            {loading ? "Loading..." : "Refresh"}
          </button>
        }
      >
        <div className="vg-toolbar">
          <FilterPanel>
            <SearchBar value={search} onChange={setSearch} placeholder="Search Call ID (current page)..." label="Search Call ID" />
            <SearchBar value={agentFilter} onChange={setAgentFilter} placeholder="Filter Agent ID..." label="Filter Agent ID" />
            <select
              aria-label="Filter by Call Status"
              value={statusFilter}
              onChange={(e) => onStatusFilterChange(e.target.value)}
            >
              <option value="">All Statuses</option>
              <option value="COMPLIANT">COMPLIANT</option>
              <option value="NON_COMPLIANT">NON_COMPLIANT</option>
              <option value="NEEDS_REVIEW">NEEDS_REVIEW</option>
              <option value="INCONCLUSIVE">INCONCLUSIVE</option>
              <option value="PENDING">PENDING</option>
            </select>
            <select
              aria-label="Sort calls"
              value={sortBy}
              onChange={(e) => setSortBy(e.target.value as typeof sortBy)}
            >
              <option value="updated_desc">Sort: Latest Activity</option>
              <option value="violations_desc">Sort: Most Violations</option>
              <option value="call_id_asc">Sort: Call ID (A-Z)</option>
            </select>
          </FilterPanel>
        </div>

        {loading && calls.length === 0 ? (
          <LoadingSkeleton rows={6} />
        ) : (
          <DataTable
            columns={columns}
            rows={filteredCalls}
            rowKey={(c) => c.call_id}
            onRowClick={(c) => onSelectCall(c.call_id)}
            emptyTitle="No calls found"
            emptyDescription="Submit your first transcript or run the sample audit to populate calls."
          />
        )}

        <div className="vg-pager">
          <button
            type="button"
            className="vg-btn vg-btn-secondary"
            disabled={offset === 0 || loading}
            onClick={() => onPageChange(Math.max(0, offset - limit))}
          >
            Previous
          </button>
          <span className="vg-muted">
            Page {currentPage} of {totalPages} ({total} calls)
          </span>
          <button
            type="button"
            className="vg-btn vg-btn-secondary"
            disabled={offset + limit >= total || loading}
            onClick={() => onPageChange(offset + limit)}
          >
            Next
          </button>
        </div>
      </ChartCard>
    </div>
  );
}

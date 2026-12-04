import { useMemo, useState } from "react";
import { ChartCard, ErrorState, LoadingSkeleton } from "../components/ui/CardsAndStates";
import { DataTable, FilterPanel, type TableColumn } from "../components/ui/DataTable";
import { ConfirmationDialog, FormField, Modal } from "../components/ui/OverlaysAndForms";
import { StatusBadge } from "../components/ui/StatusBadge";
import type { AIReviewTaskOut, ViolationOut } from "../types/api";

interface ReviewQueuePageProps {
  violations: ViolationOut[];
  aiTasks: AIReviewTaskOut[];
  loading: boolean;
  error: string;
  onRefresh: () => void;
  onSelectCall: (callId: string) => void;
  onResolveFinding: (
    callId: string,
    payload: { violation_id: string; outcome: "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT"; rationale: string }
  ) => Promise<void>;
}

function formatAge(iso: string): string {
  const diffMs = Math.max(0, Date.now() - Date.parse(iso));
  const mins = Math.floor(diffMs / 60000);
  if (mins < 60) return `${mins}m`;
  const hrs = Math.floor(mins / 60);
  if (hrs < 24) return `${hrs}h ${mins % 60}m`;
  return `${Math.floor(hrs / 24)}d ${hrs % 24}h`;
}

export function ReviewQueuePage({
  violations,
  aiTasks,
  loading,
  error,
  onRefresh,
  onSelectCall,
  onResolveFinding,
}: ReviewQueuePageProps) {
  const [severityFilter, setSeverityFilter] = useState("");
  const [statusFilter, setStatusFilter] = useState("");
  const [aiFilter, setAiFilter] = useState("");

  const [resolvingItem, setResolvingItem] = useState<ViolationOut | null>(null);
  const [outcome, setOutcome] = useState<"RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT">("RESOLVED_COMPLIANT");
  const [rationale, setRationale] = useState("");
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  const aiByEventId = useMemo(() => {
    const map = new Map<string, AIReviewTaskOut>();
    for (const t of aiTasks) {
      map.set(t.event_id, t);
    }
    return map;
  }, [aiTasks]);

  const filtered = useMemo(() => {
    return violations.filter((v) => {
      if (severityFilter && v.severity !== severityFilter) return false;
      if (statusFilter && v.status !== statusFilter) return false;
      if (aiFilter) {
        const aiStatus = (aiByEventId.get(v.event_id)?.status || "").toUpperCase();
        if (aiFilter === "AI_UNAVAILABLE" && !["FAILED", "TIMEOUT", "DISABLED"].includes(aiStatus)) {
          return false;
        }
        if (aiFilter === "AI_PENDING" && aiStatus !== "PENDING") {
          return false;
        }
      }
      return true;
    });
  }, [aiByEventId, aiFilter, severityFilter, statusFilter, violations]);

  const handleConfirmResolve = async () => {
    if (!resolvingItem || rationale.trim().length < 3) return;
    setSubmitting(true);
    try {
      await onResolveFinding(resolvingItem.call_id, {
        violation_id: resolvingItem.violation_id,
        outcome,
        rationale: rationale.trim(),
      });
      setConfirmOpen(false);
      setResolvingItem(null);
      setRationale("");
    } finally {
      setSubmitting(false);
    }
  };

  const columns: TableColumn<ViolationOut>[] = [
    {
      key: "call_id",
      header: "Call ID",
      render: (v) => <code>{v.call_id}</code>,
    },
    {
      key: "policy_id",
      header: "Policy",
      render: (v) => (
        <span>
          <strong>{v.policy_id}</strong> <span className="vg-muted">({v.rule_id})</span>
        </span>
      ),
    },
    {
      key: "severity",
      header: "Severity",
      render: (v) => <StatusBadge status={v.severity} size="sm" />,
    },
    {
      key: "detection_method",
      header: "Detection Source",
      render: (v) => <code>{v.detection_method}</code>,
    },
    {
      key: "evidence_text",
      header: "Evidence Preview",
      render: (v) => <code>{v.evidence_text.slice(0, 45)}</code>,
    },
    {
      key: "ai_status",
      header: "AI Status",
      render: (v) => {
        const ai = aiByEventId.get(v.event_id);
        return ai ? <StatusBadge status={ai.status} size="sm" /> : <span className="vg-muted">N/A</span>;
      },
    },
    {
      key: "status",
      header: "Finding Status",
      render: (v) => <StatusBadge status={v.status} size="sm" />,
    },
    {
      key: "age",
      header: "Age",
      align: "right",
      render: (v) => <span className="vg-muted">{formatAge(v.created_at)}</span>,
    },
    {
      key: "actions",
      header: "Actions",
      align: "right",
      render: (v) => (
        <button
          type="button"
          className="vg-btn vg-btn-primary"
          onClick={(e) => {
            e.stopPropagation();
            setResolvingItem(v);
            setOutcome("RESOLVED_COMPLIANT");
            setRationale("");
          }}
        >
          Resolve
        </button>
      ),
    },
  ];

  return (
    <div className="vg-page-stack">
      {error && <ErrorState message={error} onRetry={onRefresh} />}

      <ChartCard
        title={`Human Review Queue (${filtered.length} open)`}
        subtitle="Unresolved NEEDS_REVIEW and INCONCLUSIVE findings queried directly from /api/v1/violations."
        actions={
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onRefresh} disabled={loading}>
            {loading ? "Loading..." : "Refresh"}
          </button>
        }
      >
        <div className="vg-toolbar">
          <FilterPanel>
            <select
              aria-label="Filter by Severity"
              value={severityFilter}
              onChange={(e) => setSeverityFilter(e.target.value)}
            >
              <option value="">All Severities</option>
              <option value="CRITICAL">CRITICAL</option>
              <option value="HIGH">HIGH</option>
              <option value="MEDIUM">MEDIUM</option>
            </select>
            <select
              aria-label="Filter by Finding Status"
              value={statusFilter}
              onChange={(e) => setStatusFilter(e.target.value)}
            >
              <option value="">NEEDS_REVIEW + INCONCLUSIVE</option>
              <option value="NEEDS_REVIEW">NEEDS_REVIEW</option>
              <option value="INCONCLUSIVE">INCONCLUSIVE</option>
            </select>
            <select
              aria-label="Filter by AI Availability"
              value={aiFilter}
              onChange={(e) => setAiFilter(e.target.value)}
            >
              <option value="">All AI States</option>
              <option value="AI_UNAVAILABLE">AI unavailable</option>
              <option value="AI_PENDING">AI pending</option>
            </select>
          </FilterPanel>
        </div>

        {loading && violations.length === 0 ? (
          <LoadingSkeleton rows={5} />
        ) : (
          <DataTable
            columns={columns}
            rows={filtered}
            rowKey={(v) => v.violation_id}
            onRowClick={(v) => onSelectCall(v.call_id)}
            emptyTitle="No unresolved findings"
            emptyDescription="Your review queue is clear."
          />
        )}
      </ChartCard>

      <Modal
        open={!!resolvingItem && !confirmOpen}
        title={resolvingItem ? `Resolve Finding ${resolvingItem.policy_id}` : "Resolve Finding"}
        onClose={() => setResolvingItem(null)}
      >
        {resolvingItem && (
          <form
            className="vg-review-form"
            onSubmit={(e) => {
              e.preventDefault();
              if (rationale.trim().length < 3) return;
              setConfirmOpen(true);
            }}
          >
            <div className="vg-finding-card">
              <div>
                <strong>Call:</strong> <code>{resolvingItem.call_id}</code> • <strong>Finding:</strong>{" "}
                <code>{resolvingItem.violation_id}</code>
              </div>
              <div className="vg-finding-evidence">
                Masked Evidence: <code>{resolvingItem.evidence_text}</code>
              </div>
              <div className="vg-finding-rationale">{resolvingItem.rationale}</div>
            </div>

            <FormField label="Resolution Outcome" htmlFor="rq-outcome" required>
              <select
                id="rq-outcome"
                value={outcome}
                onChange={(e) => setOutcome(e.target.value as "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT")}
              >
                <option value="RESOLVED_COMPLIANT">RESOLVED_COMPLIANT</option>
                <option value="RESOLVED_NON_COMPLIANT">RESOLVED_NON_COMPLIANT</option>
              </select>
            </FormField>

            <FormField label="Reviewer Rationale" htmlFor="rq-rationale" required hint="Minimum 3 characters">
              <textarea
                id="rq-rationale"
                rows={3}
                value={rationale}
                onChange={(e) => setRationale(e.target.value)}
                required
              />
            </FormField>

            <div className="vg-confirm-actions">
              <button type="button" className="vg-btn vg-btn-secondary" onClick={() => setResolvingItem(null)}>
                Cancel
              </button>
              <button type="submit" className="vg-btn vg-btn-primary" disabled={rationale.trim().length < 3}>
                Review &amp; Confirm
              </button>
            </div>
          </form>
        )}
      </Modal>

      <ConfirmationDialog
        open={confirmOpen}
        title="Confirm Finding Resolution"
        message={
          resolvingItem
            ? `Resolve finding ${resolvingItem.violation_id.slice(0, 8)} on call ${resolvingItem.call_id} as ${outcome}?`
            : ""
        }
        confirmLabel="Confirm Resolution"
        busy={submitting}
        onConfirm={() => void handleConfirmResolve()}
        onCancel={() => setConfirmOpen(false)}
      />
    </div>
  );
}

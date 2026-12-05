import { useCallback, useEffect, useMemo, useState } from "react";
import { ApiError, VoiceGuardApiClient } from "./api/client";
import { AuthScreen } from "./components/AuthScreen";
import { Header } from "./components/Header";
import { Sidebar } from "./components/Sidebar";
import { EmptyState, ErrorState } from "./components/ui/CardsAndStates";
import { Modal, ToastContainer, type ToastItem } from "./components/ui/OverlaysAndForms";
import { AIMonitoringPage } from "./pages/AIMonitoringPage";
import { CallsPage } from "./pages/CallsPage";
import { IngestionPage } from "./pages/IngestionPage";
import { OverviewPage } from "./pages/OverviewPage";
import { PolicyRegistryPage } from "./pages/PolicyRegistryPage";
import { ReviewQueuePage } from "./pages/ReviewQueuePage";
import { SystemHealthPage } from "./pages/SystemHealthPage";
import { WorkflowEventsPage } from "./pages/WorkflowEventsPage";
import type {
  AIProviderStatusOut,
  AIReviewTaskOut,
  AuthTokens,
  CallAuditDetailOut,
  CallSummaryOut,
  MetricsOut,
  PoliciesResponseOut,
  ReadyResponse,
  ViolationOut,
} from "./types/api";
import { NAV_ITEMS, type NavPage } from "./types/navigation";

const EMPTY_TOKENS: AuthTokens = { reviewer: "", ingest: "", workflow: "" };
const CALLS_PAGE_LIMIT = 20;

export default function App() {
  const [tokens, setTokens] = useState<AuthTokens>(EMPTY_TOKENS);
  const [authenticated, setAuthenticated] = useState(false);
  const [activePage, setActivePage] = useState<NavPage>("overview");
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const [showCredModal, setShowCredModal] = useState(false);

  // Cross-page drill-down state
  const [callStatusFilter, setCallStatusFilter] = useState("");
  const [callsOffset, setCallsOffset] = useState(0);
  const [selectedCallDetail, setSelectedCallDetail] = useState<CallAuditDetailOut | null>(null);
  const [loadingCallDetail, setLoadingCallDetail] = useState(false);
  const [selectedPolicyId, setSelectedPolicyId] = useState<string | null>(null);
  const [ingestionTab, setIngestionTab] = useState<"single" | "batch">("single");

  const [ready, setReady] = useState<ReadyResponse | null>(null);
  const [readyError, setReadyError] = useState("");
  const [authError, setAuthError] = useState("");
  const [verifying, setVerifying] = useState(false);

  const [metrics, setMetrics] = useState<MetricsOut | null>(null);
  const [recentCalls, setRecentCalls] = useState<CallSummaryOut[]>([]);
  const [recentViolations, setRecentViolations] = useState<ViolationOut[]>([]);
  const [recentAiReviews, setRecentAiReviews] = useState<AIReviewTaskOut[]>([]);
  const [loadingActivity, setLoadingActivity] = useState(false);
  const [metricsError, setMetricsError] = useState("");

  const [callsList, setCallsList] = useState<CallSummaryOut[]>([]);
  const [callsTotal, setCallsTotal] = useState(0);
  const [loadingCalls, setLoadingCalls] = useState(false);
  const [callsError, setCallsError] = useState("");

  const [reviewQueueViolations, setReviewQueueViolations] = useState<ViolationOut[]>([]);
  const [loadingReviewQueue, setLoadingReviewQueue] = useState(false);
  const [reviewQueueError, setReviewQueueError] = useState("");

  const [aiStatus, setAiStatus] = useState<AIProviderStatusOut | null>(null);
  const [aiTasks, setAiTasks] = useState<AIReviewTaskOut[]>([]);
  const [loadingAi, setLoadingAi] = useState(false);
  const [aiError, setAiError] = useState("");

  const [policyBundle, setPolicyBundle] = useState<PoliciesResponseOut | null>(null);
  const [policyViolations, setPolicyViolations] = useState<ViolationOut[]>([]);
  const [loadingPolicies, setLoadingPolicies] = useState(false);
  const [loadingPolicyViolations, setLoadingPolicyViolations] = useState(false);
  const [policiesError, setPoliciesError] = useState("");

  const [loadingHealth, setLoadingHealth] = useState(false);

  const [refreshing, setRefreshing] = useState(false);
  const [lastRefresh, setLastRefresh] = useState<Date | null>(null);
  const [toasts, setToasts] = useState<ToastItem[]>([]);

  const client = useMemo(() => new VoiceGuardApiClient(tokens), [tokens]);

  const addToast = useCallback((tone: ToastItem["tone"], message: string) => {
    const id = `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
    setToasts((prev) => [...prev, { id, tone, message }]);
    window.setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.id !== id));
    }, 5000);
  }, []);

  const dismissToast = useCallback((id: string) => {
    setToasts((prev) => prev.filter((t) => t.id !== id));
  }, []);

  const checkReady = useCallback(async () => {
    try {
      const data = await new VoiceGuardApiClient(EMPTY_TOKENS).getReady();
      setReady(data);
      setReadyError("");
    } catch (err) {
      setReady(null);
      const msg = err instanceof Error ? err.message : "Backend readiness check failed.";
      const transient = /\b(502|503|504)\b|fetch|network|connect/i.test(msg);
      setReadyError(transient ? "Connecting to VoiceGuard API..." : msg);
    }
  }, []);

  const loadOverview = useCallback(
    async (silent = false) => {
      if (!authenticated) return;
      if (!silent) setRefreshing(true);
      setLoadingActivity(true);
      try {
        const [m, callsPage, viols, aiTasks] = await Promise.all([
          client.getMetrics(),
          client.listCalls({ limit: 8, offset: 0 }),
          client.listViolations({ limit: 8, offset: 0 }),
          client.listAIReviews({ limit: 8, offset: 0 }),
        ]);
        setMetrics(m);
        setRecentCalls(callsPage.items);
        setRecentViolations(viols);
        setRecentAiReviews(aiTasks);
        setMetricsError("");
        setLastRefresh(new Date());
        void checkReady();
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Failed to refresh overview.";
        setMetricsError(msg);
        if (!silent) addToast("error", msg);
      } finally {
        setRefreshing(false);
        setLoadingActivity(false);
      }
    },
    [addToast, authenticated, checkReady, client]
  );

  const loadCalls = useCallback(
    async (silent = false) => {
      if (!authenticated) return;
      if (!silent) setLoadingCalls(true);
      try {
        const res = await client.listCalls({
          status: callStatusFilter || undefined,
          limit: CALLS_PAGE_LIMIT,
          offset: callsOffset,
        });
        setCallsList(res.items);
        setCallsTotal(res.total);
        setCallsError("");
        setLastRefresh(new Date());
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Failed to load calls.";
        setCallsError(msg);
        if (!silent) addToast("error", msg);
      } finally {
        setLoadingCalls(false);
      }
    },
    [addToast, authenticated, callStatusFilter, callsOffset, client]
  );

  const openCallDetail = useCallback(
    async (callId: string) => {
      setActivePage("calls");
      setLoadingCallDetail(true);
      try {
        const detail = await client.getCallAudit(callId);
        setSelectedCallDetail(detail);
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Failed to load call detail.";
        addToast("error", msg);
      } finally {
        setLoadingCallDetail(false);
      }
    },
    [addToast, client]
  );

  const handleResolveFinding = useCallback(
    async (
      callId: string,
      payload: { violation_id: string; outcome: "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT"; rationale: string }
    ) => {
      try {
        await client.resolveFinding(callId, payload);
        addToast("success", `Finding resolved as ${payload.outcome}.`);
        const [updatedDetail, updatedMetrics] = await Promise.all([
          client.getCallAudit(callId),
          client.getMetrics(),
        ]);
        setSelectedCallDetail(updatedDetail);
        setMetrics(updatedMetrics);
        void loadCalls(true);
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Failed to resolve finding.";
        addToast("error", msg);
        throw err;
      }
    },
    [addToast, client, loadCalls]
  );

  const loadReviewQueue = useCallback(async () => {
    if (!authenticated) return;
    setLoadingReviewQueue(true);
    try {
      const [needsRev, inconclusive, tasks] = await Promise.all([
        client.listViolations({ status: "NEEDS_REVIEW", limit: 200 }),
        client.listViolations({ status: "INCONCLUSIVE", limit: 200 }),
        client.listAIReviews({ limit: 200 }),
      ]);
      setReviewQueueViolations([...needsRev, ...inconclusive]);
      setAiTasks(tasks);
      setReviewQueueError("");
      setLastRefresh(new Date());
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Failed to load review queue.";
      setReviewQueueError(msg);
      addToast("error", msg);
    } finally {
      setLoadingReviewQueue(false);
    }
  }, [addToast, authenticated, client]);

  const loadAiMonitoring = useCallback(async () => {
    if (!authenticated) return;
    setLoadingAi(true);
    try {
      const [status, tasks, m] = await Promise.all([
        client.getAIMonitoring(),
        client.listAIReviews({ limit: 100 }),
        client.getMetrics(),
      ]);
      setAiStatus(status);
      setAiTasks(tasks);
      setMetrics(m);
      setAiError("");
      setLastRefresh(new Date());
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Failed to load AI monitoring.";
      setAiError(msg);
      addToast("error", msg);
    } finally {
      setLoadingAi(false);
    }
  }, [addToast, authenticated, client]);

  const loadPolicies = useCallback(async () => {
    if (!authenticated) return;
    setLoadingPolicies(true);
    try {
      const [bundle, m] = await Promise.all([client.listPolicies(), client.getMetrics()]);
      setPolicyBundle(bundle);
      setMetrics(m);
      setPoliciesError("");
      if (!selectedPolicyId && bundle.policies.length > 0) {
        setSelectedPolicyId(bundle.policies[0].policy_id);
      }
      setLastRefresh(new Date());
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Failed to load policies.";
      setPoliciesError(msg);
      addToast("error", msg);
    } finally {
      setLoadingPolicies(false);
    }
  }, [addToast, authenticated, client, selectedPolicyId]);

  const loadPolicyViolations = useCallback(
    async (policyId: string) => {
      if (!authenticated) return;
      setLoadingPolicyViolations(true);
      try {
        const list = await client.listViolations({ policy_id: policyId, limit: 100 });
        setPolicyViolations(list);
      } catch (err) {
        addToast("error", err instanceof Error ? err.message : "Failed to load policy findings.");
      } finally {
        setLoadingPolicyViolations(false);
      }
    },
    [addToast, authenticated, client]
  );

  const loadSystemHealth = useCallback(async () => {
    if (!authenticated) return;
    setLoadingHealth(true);
    try {
      const [m, ai] = await Promise.all([client.getMetrics(), client.getAIMonitoring(), checkReady()]);
      setMetrics(m);
      setAiStatus(ai);
      setLastRefresh(new Date());
    } catch (err) {
      addToast("error", err instanceof Error ? err.message : "Failed to refresh system health.");
    } finally {
      setLoadingHealth(false);
    }
  }, [addToast, authenticated, checkReady, client]);

  useEffect(() => {
    void checkReady();
    if (ready !== null) return;
    const id = window.setInterval(() => {
      void checkReady();
    }, 2000);
    return () => window.clearInterval(id);
  }, [checkReady, ready]);

  useEffect(() => {
    if (!authenticated || activePage !== "overview") return;
    void loadOverview(true);
    const id = window.setInterval(() => {
      void loadOverview(true);
    }, 10000);
    return () => window.clearInterval(id);
  }, [activePage, authenticated, loadOverview]);

  useEffect(() => {
    if (!authenticated || activePage !== "calls") return;
    void loadCalls(false);
  }, [activePage, authenticated, loadCalls]);

  useEffect(() => {
    if (!authenticated || activePage !== "review-queue") return;
    void loadReviewQueue();
  }, [activePage, authenticated, loadReviewQueue]);

  useEffect(() => {
    if (!authenticated || activePage !== "ai-monitoring") return;
    void loadAiMonitoring();
  }, [activePage, authenticated, loadAiMonitoring]);

  useEffect(() => {
    if (!authenticated || activePage !== "policies") return;
    void loadPolicies();
  }, [activePage, authenticated, loadPolicies]);

  useEffect(() => {
    if (!authenticated || activePage !== "policies" || !selectedPolicyId) return;
    void loadPolicyViolations(selectedPolicyId);
  }, [activePage, authenticated, loadPolicyViolations, selectedPolicyId]);

  useEffect(() => {
    if (!authenticated || activePage !== "system-health") return;
    void loadSystemHealth();
  }, [activePage, authenticated, loadSystemHealth]);

  const handleConnect = async (nextTokens: AuthTokens) => {
    setVerifying(true);
    setAuthError("");
    try {
      const nextClient = new VoiceGuardApiClient(nextTokens);
      const m = await nextClient.getMetrics();
      setTokens(nextTokens);
      setMetrics(m);
      setMetricsError("");
      setAuthenticated(true);
      setShowCredModal(false);
      setLastRefresh(new Date());
      addToast("success", "Connected to VoiceGuard API.");
    } catch (err) {
      if (err instanceof ApiError) {
        setAuthError(err.message);
      } else {
        setAuthError("Unable to verify reviewer credentials.");
      }
    } finally {
      setVerifying(false);
    }
  };

  const handleLogout = () => {
    setTokens(EMPTY_TOKENS);
    setAuthenticated(false);
    setMetrics(null);
    setRecentCalls([]);
    setRecentViolations([]);
    setRecentAiReviews([]);
    setCallsList([]);
    setSelectedCallDetail(null);
    setAuthError("");
    setShowCredModal(false);
    setActivePage("overview");
  };

  if (!authenticated) {
    return (
      <AuthScreen
        tokens={tokens}
        ready={ready}
        readyError={readyError}
        verifying={verifying}
        authError={authError}
        onConnect={handleConnect}
        onRetryReady={() => void checkReady()}
      />
    );
  }

  const currentNav = NAV_ITEMS.find((n) => n.id === activePage) || NAV_ITEMS[0];

  const handleHeaderRefresh = () => {
    if (activePage === "calls") {
      if (selectedCallDetail) {
        void openCallDetail(selectedCallDetail.call.call_id);
      } else {
        void loadCalls(false);
      }
      return;
    }
    if (activePage === "review-queue") {
      void loadReviewQueue();
      return;
    }
    if (activePage === "ai-monitoring") {
      void loadAiMonitoring();
      return;
    }
    if (activePage === "policies") {
      void loadPolicies();
      return;
    }
    if (activePage === "system-health") {
      void loadSystemHealth();
      return;
    }
    void loadOverview(false);
  };

  return (
    <div className="vg-app-shell">
      <Sidebar
        activePage={activePage}
        collapsed={sidebarCollapsed}
        mobileOpen={mobileNavOpen}
        needsReviewCount={metrics?.needs_review_findings ?? 0}
        onSelectPage={(page) => {
          if (page !== "calls") setSelectedCallDetail(null);
          setActivePage(page);
        }}
        onToggleCollapse={() => setSidebarCollapsed((c) => !c)}
        onCloseMobile={() => setMobileNavOpen(false)}
      />

      <div className="vg-content-column">
        <Header
          pageTitle={currentNav.label}
          lastRefresh={lastRefresh}
          refreshing={refreshing || loadingCalls}
          ready={ready}
          tokens={tokens}
          onRefresh={handleHeaderRefresh}
          onOpenMobileNav={() => setMobileNavOpen(true)}
          onOpenCredentials={() => setShowCredModal(true)}
          onLogout={handleLogout}
        />

        <main className="vg-main-area">
          {metricsError && activePage === "overview" && (
            <ErrorState message={metricsError} onRetry={() => void loadOverview(false)} />
          )}

          {activePage === "overview" && (
            <OverviewPage
              metrics={metrics}
              recentCalls={recentCalls}
              recentViolations={recentViolations}
              recentAiReviews={recentAiReviews}
              loadingActivity={loadingActivity}
              onNavigate={setActivePage}
              onFilterCallsByStatus={(status) => {
                setCallStatusFilter(status);
                setCallsOffset(0);
                setSelectedCallDetail(null);
                setActivePage("calls");
              }}
              onInspectCall={(callId) => void openCallDetail(callId)}
              onSelectPolicy={(policyId) => {
                setSelectedPolicyId(policyId);
                setActivePage("policies");
              }}
              onOpenIngestionTab={(tab) => {
                setIngestionTab(tab);
                setActivePage("ingestion");
              }}
            />
          )}

          {activePage === "calls" && (
            <CallsPage
              calls={callsList}
              total={callsTotal}
              offset={callsOffset}
              limit={CALLS_PAGE_LIMIT}
              statusFilter={callStatusFilter}
              loading={loadingCalls}
              error={callsError}
              selectedDetail={selectedCallDetail}
              loadingDetail={loadingCallDetail}
              onStatusFilterChange={(status) => {
                setCallStatusFilter(status);
                setCallsOffset(0);
              }}
              onPageChange={setCallsOffset}
              onRefresh={() => void loadCalls(false)}
              onSelectCall={(callId) => void openCallDetail(callId)}
              onClearSelectedCall={() => setSelectedCallDetail(null)}
              onResolveFinding={handleResolveFinding}
            />
          )}

          {activePage === "ingestion" && (
            <IngestionPage
              activeTab={ingestionTab}
              hasIngestToken={!!tokens.ingest.trim()}
              onTabChange={setIngestionTab}
              onOpenCredentials={() => setShowCredModal(true)}
              onIngestSingle={async (payload) => {
                const ack = await client.ingestEvent(payload);
                addToast("success", `Event ${ack.event_id} accepted (HTTP 202).`);
                return ack;
              }}
              onCreateBatch={(sourceType) => client.createBatch(sourceType)}
              onBulkImportBatch={(batchId, ndjson) => client.bulkImportBatch(batchId, ndjson)}
              onFinalizeBatch={async (batchId) => {
                const res = await client.finalizeBatch(batchId);
                addToast("success", `Batch ${batchId.slice(0, 8)} finalized (${res.queued_count} queued).`);
                return res;
              }}
              onGetBatchStatus={(batchId) => client.getBatchStatus(batchId)}
              onListBatchItems={(batchId, params) => client.listBatchItems(batchId, params)}
              onRetryBatch={async (batchId) => {
                const res = await client.retryBatch(batchId);
                addToast("info", `Retried ${res.retried_count} item(s) in batch ${batchId.slice(0, 8)}.`);
                return res;
              }}
              onOpenCallDetail={(callId) => void openCallDetail(callId)}
            />
          )}

          {activePage === "workflow" && (
            <WorkflowEventsPage
              hasWorkflowToken={!!tokens.workflow.trim()}
              onOpenCredentials={() => setShowCredModal(true)}
              onSubmitWorkflowEvent={async (callId, payload) => {
                const ack = await client.submitWorkflowEvent(callId, payload);
                addToast("success", `Workflow event ${ack.event_type} accepted for ${ack.call_id}.`);
                return ack;
              }}
              onOpenCallDetail={(callId) => void openCallDetail(callId)}
            />
          )}

          {activePage === "review-queue" && (
            <ReviewQueuePage
              violations={reviewQueueViolations}
              aiTasks={aiTasks}
              loading={loadingReviewQueue}
              error={reviewQueueError}
              onRefresh={() => void loadReviewQueue()}
              onSelectCall={(callId) => void openCallDetail(callId)}
              onResolveFinding={async (callId, payload) => {
                await handleResolveFinding(callId, payload);
                await loadReviewQueue();
              }}
            />
          )}

          {activePage === "ai-monitoring" && (
            <AIMonitoringPage
              aiStatus={aiStatus}
              aiTasks={aiTasks}
              metrics={metrics}
              loading={loadingAi}
              error={aiError}
              onRefresh={() => void loadAiMonitoring()}
              onSelectCall={(callId) => void openCallDetail(callId)}
            />
          )}

          {activePage === "policies" && (
            <PolicyRegistryPage
              bundle={policyBundle}
              metrics={metrics}
              selectedPolicyId={selectedPolicyId}
              policyViolations={policyViolations}
              loading={loadingPolicies}
              loadingViolations={loadingPolicyViolations}
              error={policiesError}
              onRefresh={() => void loadPolicies()}
              onSelectPolicy={setSelectedPolicyId}
              onSelectCall={(callId) => void openCallDetail(callId)}
            />
          )}

          {activePage === "system-health" && (
            <SystemHealthPage
              ready={ready}
              readyError={readyError}
              metrics={metrics}
              aiStatus={aiStatus}
              lastCheck={lastRefresh}
              loading={loadingHealth}
              onRefresh={() => void loadSystemHealth()}
            />
          )}

          {activePage !== "overview" &&
            activePage !== "calls" &&
            activePage !== "ingestion" &&
            activePage !== "workflow" &&
            activePage !== "review-queue" &&
            activePage !== "ai-monitoring" &&
            activePage !== "policies" &&
            activePage !== "system-health" && (
            <EmptyState
              title={`${currentNav.label} Workspace`}
              description={`${currentNav.description}. Full interactive workspace will be implemented in the upcoming phase.`}
              action={
                <button
                  type="button"
                  className="vg-btn vg-btn-primary"
                  onClick={() => setActivePage("overview")}
                >
                  Back to Overview
                </button>
              }
            />
          )}
        </main>
      </div>

      <Modal
        open={showCredModal}
        title="Role Credentials (In-Memory Only)"
        onClose={() => setShowCredModal(false)}
      >
        <AuthScreen
          tokens={tokens}
          ready={ready}
          readyError={readyError}
          verifying={verifying}
          authError={authError}
          onConnect={handleConnect}
          onRetryReady={() => void checkReady()}
        />
      </Modal>

      <ToastContainer toasts={toasts} onDismiss={dismissToast} />
    </div>
  );
}

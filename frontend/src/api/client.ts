import type {
  AIProviderStatusOut,
  AIReviewTaskOut,
  AuthTokens,
  BatchBulkImportOut,
  BatchCreateOut,
  BatchIngestionResponse,
  BatchRetryOut,
  BatchStatusOut,
  CallAuditDetailOut,
  CallSummaryOut,
  MetricsOut,
  PaginatedBatchItemsOut,
  PaginatedCallsOut,
  PoliciesResponseOut,
  ReadyResponse,
  TokenRole,
  TranscriptEventAck,
  ViolationOut,
  WorkflowEventAck,
} from "../types/api";

export class ApiError extends Error {
  status: number;
  role?: TokenRole;

  constructor(status: number, message: string, role?: TokenRole) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.role = role;
  }
}

function formatHttpError(status: number, detail: string, role?: TokenRole): string {
  const roleLabel = role ? `${role} ` : "";
  switch (status) {
    case 401:
      return `Authentication failed (401): Missing or invalid ${roleLabel}token.`;
    case 403:
      return `Access denied (403): ${detail || `Insufficient permissions for ${roleLabel}action.`}`;
    case 409:
      return `Conflict (409): ${detail || "Duplicate or conflicting sequence/state transition."}`;
    case 422:
      return `Validation error (422): ${detail || "Request payload failed schema validation."}`;
    case 429:
      return `Rate limited (429): ${detail || "Too many requests. Please wait before retrying."}`;
    default:
      if (status >= 500) {
        return `Server error (${status}): ${detail || "VoiceGuard backend encountered an internal error."}`;
      }
      return `Request failed (${status}): ${detail || "Unexpected API response."}`;
  }
}

async function parseErrorDetail(resp: Response): Promise<string> {
  try {
    const data = await resp.json();
    if (typeof data?.detail === "string") return data.detail;
    if (Array.isArray(data?.detail)) {
      return data.detail
        .map((item: { loc?: unknown[]; msg?: string }) =>
          `${Array.isArray(item.loc) ? item.loc.join(".") : "field"}: ${item.msg || "invalid"}`
        )
        .join("; ");
    }
    return JSON.stringify(data);
  } catch {
    return resp.statusText || "No error details returned";
  }
}

export class VoiceGuardApiClient {
  private tokens: AuthTokens;

  constructor(tokens: AuthTokens) {
    this.tokens = tokens;
  }

  private getTokenForRole(role: TokenRole): string {
    const token = this.tokens[role].trim();
    if (!token) {
      throw new ApiError(401, `Missing ${role} token. Configure your ${role} credential first.`, role);
    }
    return token;
  }

  private async request<T>(
    path: string,
    options: RequestInit & { role?: TokenRole; isFormData?: boolean } = {}
  ): Promise<T> {
    const { role, isFormData, headers: extraHeaders, ...init } = options;
    const headers = new Headers(extraHeaders);

    if (role) {
      const token = this.getTokenForRole(role);
      headers.set("Authorization", `Bearer ${token}`);
    }
    if (!isFormData && init.body && !headers.has("Content-Type")) {
      headers.set("Content-Type", "application/json");
    }

    let resp: Response;
    try {
      resp = await fetch(path, { ...init, headers });
    } catch (err) {
      throw new ApiError(
        0,
        `Cannot reach VoiceGuard API (${err instanceof Error ? err.message : String(err)}). Ensure the backend is running.`,
        role
      );
    }

    if (!resp.ok) {
      const detail = await parseErrorDetail(resp);
      throw new ApiError(resp.status, formatHttpError(resp.status, detail, role), role);
    }

    return (await resp.json()) as T;
  }

  getHealth(): Promise<{ status: string; service: string }> {
    return this.request("/health");
  }

  getReady(): Promise<ReadyResponse> {
    return this.request("/ready");
  }

  getMetrics(): Promise<MetricsOut> {
    return this.request("/api/v1/metrics", { role: "reviewer" });
  }

  getAIMonitoring(): Promise<AIProviderStatusOut> {
    return this.request("/api/v1/monitoring/ai", { role: "reviewer" });
  }

  listCalls(params: { status?: string; limit?: number; offset?: number } = {}): Promise<PaginatedCallsOut> {
    const qs = new URLSearchParams();
    if (params.status) qs.set("status", params.status);
    qs.set("limit", String(params.limit ?? 20));
    qs.set("offset", String(params.offset ?? 0));
    return this.request(`/api/v1/calls?${qs.toString()}`, { role: "reviewer" });
  }

  getCall(callId: string): Promise<CallSummaryOut> {
    return this.request(`/api/v1/calls/${encodeURIComponent(callId)}`, { role: "reviewer" });
  }

  getCallAudit(callId: string): Promise<CallAuditDetailOut> {
    return this.request(`/api/v1/calls/${encodeURIComponent(callId)}/audit`, { role: "reviewer" });
  }

  listViolations(params: {
    call_id?: string;
    policy_id?: string;
    severity?: string;
    status?: string;
    limit?: number;
    offset?: number;
  } = {}): Promise<ViolationOut[]> {
    const qs = new URLSearchParams();
    if (params.call_id) qs.set("call_id", params.call_id);
    if (params.policy_id) qs.set("policy_id", params.policy_id);
    if (params.severity) qs.set("severity", params.severity);
    if (params.status) qs.set("status", params.status);
    qs.set("limit", String(params.limit ?? 100));
    qs.set("offset", String(params.offset ?? 0));
    return this.request(`/api/v1/violations?${qs.toString()}`, { role: "reviewer" });
  }

  listAIReviews(params: {
    call_id?: string;
    status?: string;
    limit?: number;
    offset?: number;
  } = {}): Promise<AIReviewTaskOut[]> {
    const qs = new URLSearchParams();
    if (params.call_id) qs.set("call_id", params.call_id);
    if (params.status) qs.set("status", params.status);
    qs.set("limit", String(params.limit ?? 50));
    qs.set("offset", String(params.offset ?? 0));
    return this.request(`/api/v1/ai-reviews?${qs.toString()}`, { role: "reviewer" });
  }

  listPolicies(): Promise<PoliciesResponseOut> {
    return this.request("/api/v1/policies", { role: "reviewer" });
  }

  resolveFinding(
    callId: string,
    payload: { violation_id: string; outcome: "RESOLVED_COMPLIANT" | "RESOLVED_NON_COMPLIANT"; rationale: string }
  ): Promise<Record<string, unknown>> {
    return this.request(`/api/v1/calls/${encodeURIComponent(callId)}/reviews/resolve`, {
      method: "POST",
      role: "reviewer",
      body: JSON.stringify(payload),
    });
  }

  recoverOutbox(includeDeadLetter = false): Promise<{ recovered_outbox_events: number }> {
    return this.request(`/api/v1/admin/outbox/recover?include_dead_letter=${String(includeDeadLetter)}`, {
      method: "POST",
      role: "reviewer",
    });
  }

  ingestEvent(payload: Record<string, unknown>): Promise<TranscriptEventAck> {
    return this.request("/api/v1/events", {
      method: "POST",
      role: "ingest",
      body: JSON.stringify(payload),
    });
  }

  ingestBatch(events: Array<Record<string, unknown>>): Promise<BatchIngestionResponse> {
    return this.request("/api/v1/events/batch", {
      method: "POST",
      role: "ingest",
      body: JSON.stringify({ events }),
    });
  }

  submitWorkflowEvent(callId: string, payload: Record<string, unknown>): Promise<WorkflowEventAck> {
    return this.request(`/api/v1/calls/${encodeURIComponent(callId)}/workflow-events`, {
      method: "POST",
      role: "workflow",
      body: JSON.stringify(payload),
    });
  }

  createBatch(sourceType = "UI_STREAM"): Promise<BatchCreateOut> {
    return this.request(`/api/v1/batches?source_type=${encodeURIComponent(sourceType)}`, {
      method: "POST",
      role: "ingest",
    });
  }

  bulkImportBatch(batchId: string, ndjsonPayload: string): Promise<BatchBulkImportOut> {
    return this.request(`/api/v1/batches/${encodeURIComponent(batchId)}/items:bulk`, {
      method: "POST",
      role: "ingest",
      headers: { "Content-Type": "application/x-ndjson" },
      body: ndjsonPayload,
    });
  }

  finalizeBatch(batchId: string): Promise<BatchStatusOut> {
    return this.request(`/api/v1/batches/${encodeURIComponent(batchId)}/finalize`, {
      method: "POST",
      role: "ingest",
    });
  }

  getBatchStatus(batchId: string): Promise<BatchStatusOut> {
    return this.request(`/api/v1/batches/${encodeURIComponent(batchId)}`, {
      role: "ingest",
    });
  }

  listBatchItems(
    batchId: string,
    params: { after_index?: number; limit?: number; status?: string; call_id?: string } = {}
  ): Promise<PaginatedBatchItemsOut> {
    const qs = new URLSearchParams();
    qs.set("after_index", String(params.after_index ?? 0));
    qs.set("limit", String(params.limit ?? 50));
    if (params.status) qs.set("status", params.status);
    if (params.call_id) qs.set("call_id", params.call_id);
    return this.request(`/api/v1/batches/${encodeURIComponent(batchId)}/items?${qs.toString()}`, {
      role: "ingest",
    });
  }

  retryBatch(batchId: string): Promise<BatchRetryOut> {
    return this.request(`/api/v1/batches/${encodeURIComponent(batchId)}/retry`, {
      method: "POST",
      role: "ingest",
    });
  }
}

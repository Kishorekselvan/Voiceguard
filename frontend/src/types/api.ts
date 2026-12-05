export type TokenRole = "reviewer" | "ingest" | "workflow";

export interface AuthTokens {
  reviewer: string;
  ingest: string;
  workflow: string;
}

export interface ReadyResponse {
  status: string;
  database: string;
  kafka: string;
  policy_bundle_version: string;
  policy_count: number;
  kafka_enabled: boolean;
  ai_enabled: boolean;
  ai_required: boolean;
  ai_provider: string;
  auth_enabled: boolean;
  redis_connected: boolean;
}

export interface MetricsOut {
  total_calls: number;
  total_events: number;
  events_processed: number;
  events_pending: number;
  events_dlq: number;
  outbox_pending: number;
  outbox_retry_pending: number;
  outbox_published: number;
  outbox_failed: number;
  total_audit_runs: number;
  total_violations: number;
  confirmed_violations: number;
  needs_review_findings: number;
  processing_failures: number;
  calls_by_status: Record<string, number>;
  audit_runs_by_status: Record<string, number>;
  ai_pending_evaluations: number;
  ai_completed_evaluations: number;
  ai_failed_evaluations: number;
  ai_avg_latency_ms: number;
  policy_violation_counts: Record<string, number>;
  audit_completion_pct: number;
}

export interface CallSummaryOut {
  call_id: string;
  agent_id: string;
  status: string;
  last_processed_sequence: number;
  active_policy_version: string | null;
  event_count: number;
  violation_count: number;
  updated_at: string;
}

export interface PaginatedCallsOut {
  total: number;
  limit: number;
  offset: number;
  items: CallSummaryOut[];
}

export interface ViolationOut {
  violation_id: string;
  audit_run_id: string;
  policy_id: string;
  policy_version: string;
  rule_id: string;
  call_id: string;
  event_id: string;
  severity: string;
  status: string;
  detection_method: string;
  speaker: string;
  evidence_text: string;
  start_offset: number | null;
  end_offset: number | null;
  event_timestamp: string;
  rationale: string;
  created_at: string;
}

export interface AuditRunOut {
  audit_run_id: string;
  call_id: string;
  event_id: string;
  policy_bundle_version: string;
  policy_versions_snapshot: Record<string, string>;
  deterministic_status: string;
  ai_status: string;
  ai_model: string | null;
  ai_prompt_version: string | null;
  ai_guard_status: string | null;
  ai_context_truncated: boolean;
  final_status: string;
  latency_ms: number;
  started_at: string;
  completed_at: string | null;
}

export interface AIReviewTaskOut {
  ai_task_id: string;
  call_id: string;
  audit_run_id: string;
  event_id: string;
  policy_bundle_version: string;
  policy_ids: string[];
  review_purpose: string;
  status: string;
  model_name: string | null;
  prompt_version: string | null;
  contextual_verdict: string | null;
  confidence: number | null;
  evidence_references: string[];
  safety_classification: {
    status?: string;
    raw_categories?: string[];
    mapped_policies?: string[];
  } | null;
  inference_latency_ms: number | null;
  retry_count: number;
  error_message: string | null;
  created_at: string;
  completed_at: string | null;
}

export interface TimelineTurnOut {
  event_id: string;
  sequence_number: number;
  speaker: string;
  masked_text: string;
  timestamp: string;
}

export interface CallAuditDetailOut {
  call: CallSummaryOut;
  audit_runs: AuditRunOut[];
  violations: ViolationOut[];
  timeline: TimelineTurnOut[];
  ai_reviews: AIReviewTaskOut[];
  review_history: Array<Record<string, unknown>>;
}

export interface AIProviderStatusOut {
  provider?: string;
  reachable: boolean;
  api_key_configured?: boolean;
  available_models?: string[];
  installed_models?: string[];
  context_model?: string;
  context_model_available?: boolean;
  guard_model?: string;
  guard_model_available?: boolean;
  guard_model_preview?: boolean;
  error?: string | null;
  ai_enabled?: boolean;
  ai_required?: boolean;
  pending_ai_tasks?: number;
  completed_ai_tasks?: number;
  failed_ai_tasks?: number;
  avg_latency_ms?: number;
}

export interface PolicySummaryOut {
  policy_id: string;
  name: string;
  description: string;
  severity: string;
  applicable_speaker: string;
  detection_method: string;
  version: string;
  source_provenance: string;
  enabled: boolean;
  approved_by_yubi: boolean;
  rule_count: number;
}

export interface PoliciesResponseOut {
  bundle_version: string;
  provenance: string;
  policies: PolicySummaryOut[];
}

export interface TranscriptEventAck {
  event_id: string;
  call_id: string;
  sequence_number: number;
  status: string;
  duplicate: boolean;
  outbox_id: string | null;
}

export interface BatchIngestionItemResult {
  index: number;
  event_id: string | null;
  status: string;
  duplicate: boolean;
  error: string | null;
}

export interface BatchIngestionResponse {
  total: number;
  accepted: number;
  duplicates: number;
  rejected: number;
  results: BatchIngestionItemResult[];
}

export interface WorkflowEventAck {
  workflow_event_id: string;
  external_event_id: string;
  call_id: string;
  event_type: string;
  status: string;
  duplicate: boolean;
}

export interface BatchCreateOut {
  batch_id: string;
  status: string;
  source_type: string;
  created_at: string;
}

export interface BatchBulkImportOut {
  batch_id: string;
  lines_processed: number;
  validated: number;
  duplicates: number;
  rejected: number;
  total_received: number;
  sample_errors: Array<{ line?: number; event_id?: string; error?: string }>;
}

export interface BatchStatusOut {
  batch_id: string;
  status: string;
  source_type: string;
  total_received: number;
  validated_count: number;
  queued_count: number;
  processing_count: number;
  accepted_count: number;
  duplicate_count: number;
  rejected_count: number;
  failed_count: number;
  retryable_count: number;
  progress_pct: number;
  created_at: string;
  finalized_at: string | null;
  completed_at: string | null;
  updated_at: string;
}

export interface BatchItemOut {
  batch_item_id: string;
  batch_id: string;
  item_index: number;
  source_line: number | null;
  event_id: string | null;
  call_id: string | null;
  status: string;
  duplicate: boolean;
  retry_count: number;
  retryable: boolean;
  text_preview: string | null;
  error_message: string | null;
  outbox_id: string | null;
  created_at: string;
  updated_at: string;
}

export interface PaginatedBatchItemsOut {
  batch_id: string;
  limit: number;
  after_index: number;
  next_after_index: number | null;
  has_more: boolean;
  items: BatchItemOut[];
}

export interface BatchRetryOut {
  batch_id: string;
  retried_count: number;
  status: string;
}

import { useState } from "react";
import type { AuthTokens, ReadyResponse } from "../types/api";

interface AuthScreenProps {
  tokens: AuthTokens;
  ready: ReadyResponse | null;
  readyError: string;
  verifying: boolean;
  authError: string;
  onConnect: (nextTokens: AuthTokens) => Promise<void>;
  onRetryReady: () => void;
}

export function AuthScreen({
  tokens,
  ready,
  readyError,
  verifying,
  authError,
  onConnect,
  onRetryReady,
}: AuthScreenProps) {
  const [draft, setDraft] = useState<AuthTokens>(tokens);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    await onConnect({
      reviewer: draft.reviewer.trim(),
      ingest: draft.ingest.trim(),
      workflow: draft.workflow.trim(),
    });
  };

  return (
    <div className="vg-auth-page">
      <div className="vg-auth-card">
        <div className="vg-auth-brand">
          <div className="vg-logo-mark" aria-hidden="true">VG</div>
          <div>
            <h1>VoiceGuard Compliance Operations</h1>
            <p className="vg-muted">
              Role-scoped authentication. Credentials are held in memory only and cleared on logout or tab close.
            </p>
          </div>
        </div>

        <div className={`vg-conn-banner ${ready ? "vg-conn-ok" : "vg-conn-err"}`}>
          <div>
            <strong>API Connectivity:</strong>{" "}
            {ready ? `Connected (${ready.status} • Bundle ${ready.policy_bundle_version})` : "Unavailable"}
            {readyError && <div className="vg-conn-detail">{readyError}</div>}
          </div>
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onRetryReady}>
            Retry Check
          </button>
        </div>

        {authError && (
          <div className="vg-alert vg-alert-error" role="alert">
            {authError}
          </div>
        )}

        <form onSubmit={(e) => void handleSubmit(e)} className="vg-auth-form">
          <div className="vg-field">
            <label htmlFor="vg-reviewer-token">
              Reviewer Token <span className="vg-req">*</span>
            </label>
            <input
              id="vg-reviewer-token"
              type="password"
              autoComplete="off"
              value={draft.reviewer}
              onChange={(e) => setDraft((prev) => ({ ...prev, reviewer: e.target.value }))}
              placeholder="Enter API_REVIEWER_TOKEN"
              required
            />
            <span className="vg-hint">
              Required for Overview, Calls, Review Queue, AI Monitoring, Policy Registry, and System Health.
            </span>
          </div>

          <div className="vg-field">
            <label htmlFor="vg-ingest-token">Transcript Ingestion Token (Optional)</label>
            <input
              id="vg-ingest-token"
              type="password"
              autoComplete="off"
              value={draft.ingest}
              onChange={(e) => setDraft((prev) => ({ ...prev, ingest: e.target.value }))}
              placeholder="Enter API_INGEST_TOKEN"
            />
            <span className="vg-hint">
              Required only for submitting single/batch transcript events or audio uploads.
            </span>
          </div>

          <div className="vg-field">
            <label htmlFor="vg-workflow-token">Workflow Operations Token (Optional)</label>
            <input
              id="vg-workflow-token"
              type="password"
              autoComplete="off"
              value={draft.workflow}
              onChange={(e) => setDraft((prev) => ({ ...prev, workflow: e.target.value }))}
              placeholder="Enter API_WORKFLOW_TOKEN"
            />
            <span className="vg-hint">
              Required only for submitting trusted KYC verification and handover workflow events.
            </span>
          </div>

          <div className="vg-auth-actions">
            <button type="submit" className="vg-btn vg-btn-primary" disabled={verifying || !draft.reviewer.trim()}>
              {verifying ? "Verifying Reviewer Access..." : "Connect to Dashboard"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}

import { useEffect, useState } from "react";
import type { AuthTokens, ReadyResponse } from "../types/api";

interface HeaderProps {
  pageTitle: string;
  lastRefresh: Date | null;
  refreshing: boolean;
  ready: ReadyResponse | null;
  tokens: AuthTokens;
  onRefresh: () => void;
  onOpenMobileNav: () => void;
  onOpenCredentials: () => void;
  onLogout: () => void;
}

export function Header({
  pageTitle,
  lastRefresh,
  refreshing,
  ready,
  tokens,
  onRefresh,
  onOpenMobileNav,
  onOpenCredentials,
  onLogout,
}: HeaderProps) {
  const [now, setNow] = useState<Date>(() => new Date());
  const [menuOpen, setMenuOpen] = useState(false);

  useEffect(() => {
    const id = window.setInterval(() => setNow(new Date()), 30000);
    return () => window.clearInterval(id);
  }, []);

  return (
    <header className="vg-header">
      <div className="vg-header-left">
        <button
          type="button"
          className="vg-mobile-menu-btn"
          onClick={onOpenMobileNav}
          aria-label="Open navigation menu"
        >
          ☰
        </button>
        <div>
          <h1 className="vg-page-title">{pageTitle}</h1>
          <div className="vg-header-meta">
            <span>{now.toLocaleString()}</span>
            <span>•</span>
            <span>
              Last refresh: {lastRefresh ? lastRefresh.toLocaleTimeString() : "Pending"}
            </span>
          </div>
        </div>
      </div>

      <div className="vg-header-right">
        <span
          className={`vg-pill ${ready ? "vg-pill-ok" : "vg-pill-err"}`}
          title={ready ? `Bundle ${ready.policy_bundle_version} • AI: ${ready.ai_provider}` : "Backend unreachable"}
        >
          {ready ? "API Connected" : "API Offline"}
        </span>
        <span className="vg-pill vg-pill-ok" title="Reviewer token active">
          Reviewer Auth
        </span>

        <button
          type="button"
          className="vg-btn vg-btn-secondary"
          onClick={onRefresh}
          disabled={refreshing}
        >
          {refreshing ? "Refreshing..." : "Refresh"}
        </button>

        <div className="vg-profile-menu-wrap">
          <button
            type="button"
            className="vg-btn vg-btn-secondary"
            onClick={() => setMenuOpen((v) => !v)}
            aria-expanded={menuOpen}
          >
            Session ▾
          </button>
          {menuOpen && (
            <div className="vg-profile-menu" role="menu">
              <div className="vg-profile-status">
                <div>Reviewer: {tokens.reviewer ? "Configured" : "Unset"}</div>
                <div>Ingest: {tokens.ingest ? "Configured" : "Unset"}</div>
                <div>Workflow: {tokens.workflow ? "Configured" : "Unset"}</div>
              </div>
              <button
                type="button"
                role="menuitem"
                className="vg-menu-item"
                onClick={() => {
                  setMenuOpen(false);
                  onOpenCredentials();
                }}
              >
                Manage Credentials
              </button>
              <button
                type="button"
                role="menuitem"
                className="vg-menu-item vg-menu-danger"
                onClick={() => {
                  setMenuOpen(false);
                  onLogout();
                }}
              >
                Logout &amp; Clear Tokens
              </button>
            </div>
          )}
        </div>
      </div>
    </header>
  );
}

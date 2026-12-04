import { NAV_ITEMS, type NavPage } from "../types/navigation";

interface SidebarProps {
  activePage: NavPage;
  collapsed: boolean;
  mobileOpen: boolean;
  needsReviewCount: number;
  onSelectPage: (page: NavPage) => void;
  onToggleCollapse: () => void;
  onCloseMobile: () => void;
}

export function Sidebar({
  activePage,
  collapsed,
  mobileOpen,
  needsReviewCount,
  onSelectPage,
  onToggleCollapse,
  onCloseMobile,
}: SidebarProps) {
  return (
    <>
      {mobileOpen && (
        <div
          className="vg-sidebar-backdrop"
          onClick={onCloseMobile}
          aria-hidden="true"
        />
      )}
      <aside
        className={`vg-sidebar ${collapsed ? "vg-sidebar-collapsed" : ""} ${
          mobileOpen ? "vg-sidebar-mobile-open" : ""
        }`}
        aria-label="Primary Navigation"
      >
        <div className="vg-sidebar-brand">
          <div className="vg-logo-mark" aria-hidden="true">VG</div>
          {!collapsed && (
            <div className="vg-brand-text">
              <div className="vg-brand-name">VoiceGuard</div>
              <div className="vg-brand-sub">Compliance Ops</div>
            </div>
          )}
          <button
            type="button"
            className="vg-collapse-btn"
            onClick={onToggleCollapse}
            aria-label={collapsed ? "Expand sidebar" : "Collapse sidebar"}
            title={collapsed ? "Expand sidebar" : "Collapse sidebar"}
          >
            {collapsed ? "»" : "«"}
          </button>
        </div>

        <nav className="vg-nav-list">
          {NAV_ITEMS.map((item) => {
            const active = activePage === item.id;
            return (
              <button
                key={item.id}
                type="button"
                className={`vg-nav-item ${active ? "vg-nav-active" : ""}`}
                onClick={() => {
                  onSelectPage(item.id);
                  onCloseMobile();
                }}
                title={collapsed ? item.label : item.description}
                aria-current={active ? "page" : undefined}
              >
                <span className="vg-nav-code" aria-hidden="true">
                  {item.shortLabel}
                </span>
                {!collapsed && <span className="vg-nav-label">{item.label}</span>}
                {!collapsed && item.id === "review-queue" && needsReviewCount > 0 && (
                  <span className="vg-nav-count">{needsReviewCount}</span>
                )}
              </button>
            );
          })}
        </nav>

        {!collapsed && (
          <div className="vg-sidebar-footer">
            <div>Prototype Policies P01–P07</div>
            <div>Masked Reviewer View</div>
          </div>
        )}
      </aside>
    </>
  );
}

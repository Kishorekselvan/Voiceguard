import type { ReactNode } from "react";

export interface ToastItem {
  id: string;
  tone: "success" | "error" | "info";
  message: string;
}

export function ToastContainer({
  toasts,
  onDismiss,
}: {
  toasts: ToastItem[];
  onDismiss: (id: string) => void;
}) {
  if (toasts.length === 0) return null;
  return (
    <div className="vg-toast-stack" aria-live="polite">
      {toasts.map((t) => (
        <div key={t.id} className={`vg-toast vg-toast-${t.tone}`} role="status">
          <span>{t.message}</span>
          <button
            type="button"
            className="vg-toast-close"
            onClick={() => onDismiss(t.id)}
            aria-label="Dismiss notification"
          >
            ×
          </button>
        </div>
      ))}
    </div>
  );
}

export function Modal({
  open,
  title,
  onClose,
  children,
}: {
  open: boolean;
  title: string;
  onClose: () => void;
  children: ReactNode;
}) {
  if (!open) return null;
  return (
    <div className="vg-modal-backdrop" role="dialog" aria-modal="true" aria-label={title}>
      <div className="vg-modal-card">
        <div className="vg-modal-head">
          <h2>{title}</h2>
          <button type="button" className="vg-btn vg-btn-secondary" onClick={onClose} aria-label="Close">
            Close
          </button>
        </div>
        <div className="vg-modal-body">{children}</div>
      </div>
    </div>
  );
}

export function ConfirmationDialog({
  open,
  title,
  message,
  confirmLabel = "Confirm",
  danger = false,
  busy = false,
  onConfirm,
  onCancel,
}: {
  open: boolean;
  title: string;
  message: string;
  confirmLabel?: string;
  danger?: boolean;
  busy?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  return (
    <Modal open={open} title={title} onClose={onCancel}>
      <p className="vg-confirm-msg">{message}</p>
      <div className="vg-confirm-actions">
        <button type="button" className="vg-btn vg-btn-secondary" onClick={onCancel} disabled={busy}>
          Cancel
        </button>
        <button
          type="button"
          className={`vg-btn ${danger ? "vg-btn-danger" : "vg-btn-primary"}`}
          onClick={onConfirm}
          disabled={busy}
        >
          {busy ? "Processing..." : confirmLabel}
        </button>
      </div>
    </Modal>
  );
}

export function FormField({
  label,
  htmlFor,
  required,
  hint,
  error,
  children,
}: {
  label: string;
  htmlFor?: string;
  required?: boolean;
  hint?: string;
  error?: string;
  children: ReactNode;
}) {
  return (
    <div className="vg-field">
      <label htmlFor={htmlFor}>
        {label} {required && <span className="vg-req">*</span>}
      </label>
      {children}
      {error && <span className="vg-field-err">{error}</span>}
      {!error && hint && <span className="vg-hint">{hint}</span>}
    </div>
  );
}

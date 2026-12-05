export type NavPage =
  | "overview"
  | "calls"
  | "ingestion"
  | "workflow"
  | "review-queue"
  | "ai-monitoring"
  | "policies"
  | "system-health";

export interface NavItem {
  id: NavPage;
  label: string;
  shortLabel: string;
  description: string;
}

export const NAV_ITEMS: NavItem[] = [
  { id: "overview", label: "Overview", shortLabel: "OV", description: "System KPIs & compliance posture" },
  { id: "calls", label: "Calls", shortLabel: "CL", description: "Search & investigate audited calls" },
  { id: "ingestion", label: "Transcript Ingestion", shortLabel: "IN", description: "Single & large-batch transcript import" },
  { id: "workflow", label: "Workflow Events", shortLabel: "WF", description: "Trusted KYC & handover events" },
  { id: "review-queue", label: "Review Queue", shortLabel: "RQ", description: "Unresolved findings needing review" },
  { id: "ai-monitoring", label: "AI Monitoring", shortLabel: "AI", description: "Proxy health & AI task history" },
  { id: "policies", label: "Policy Registry", shortLabel: "PR", description: "P01–P07 rules & bundle metadata" },
  { id: "system-health", label: "System Health", shortLabel: "SH", description: "Services, outbox, Kafka & DLQ" },
];

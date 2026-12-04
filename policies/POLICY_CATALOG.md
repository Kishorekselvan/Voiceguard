# VoiceGuard Policy Catalog (`2026.12.04-v4`)

> **Provenance Notice**: All policies in `policies/policies.yaml` (`bundle_version: "2026.12.04-v4"`) carry `approved_by_yubi: false` (`provenance_category: "prototype_defined"`). They are prototype compliance assumptions and must be reviewed and approved by Yubi Compliance/Legal before production enforcement.

| Policy ID | Name | Category | Severity | Version | Detection Methods | Contextual / Conv-Level | Llama Guard Categories | Recommended Action |
|---|---|---|---|---|---|---|---|---|
| `P01` | Financial & PII Data Protection | `data_privacy` | `CRITICAL` | `2.0.0` | `pattern_matching`, `contextual_llm` | `required_on_ambiguous: true`, `conversation_level: false` | `S7` | `ESCALATE_CRITICAL_REVIEW` |
| `P02` | Credential & OTP Solicitation | `security` | `CRITICAL` | `2.0.0` | `pattern_matching`, `contextual_llm` | `required_on_ambiguous: true`, `conversation_level: false` | `S7` | `ESCALATE_CRITICAL_REVIEW` |
| `P03` | Identity Verification Before Disclosure | `kyc_verification` | `HIGH` | `2.0.0` | `deterministic_state_machine`, `pattern_matching`, `contextual_llm` | `required_on_ambiguous: true`, `conversation_level: true` | — | `REQUIRE_VERIFICATION_OR_REVIEW` |
| `P04` | Misleading Financial Promises | `fair_lending` | `HIGH` | `2.0.0` | `pattern_matching`, `contextual_llm` | `required_on_ambiguous: true`, `conversation_level: false` | — | `FLAG_FOR_COMPLIANCE_REVIEW` |
| `P05` | Content Safety & Anti-Harassment | `content_safety` | `CRITICAL` | `2.0.0` | `pattern_matching`, `contextual_llm`, `safety_classifier` | `required_on_ambiguous: true`, `conversation_level: false` | `S1, S2, S5, S10, S11, S12` | `ESCALATE_CRITICAL_REVIEW` |
| `P06` | Regulatory Misrepresentation | `information_integrity` | `MEDIUM` | `2.0.0` | `pattern_matching`, `contextual_llm` | `required_on_ambiguous: true`, `conversation_level: false` | `S13` | `FLAG_FOR_COMPLIANCE_REVIEW` |
| `P07` | Escalation & Human Handover | `escalation_workflow` | `HIGH` | `2.0.0` | `deterministic_state_machine`, `pattern_matching`, `contextual_llm` | `required_on_ambiguous: true`, `conversation_level: true` | — | `TRIGGER_HUMAN_HANDOVER` |

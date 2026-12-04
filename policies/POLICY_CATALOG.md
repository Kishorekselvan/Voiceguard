# VoiceGuard Prototype Policy Catalog

> **Disclaimer**: All policies in this catalog are **prototype assumptions** authored for the VoiceGuard compliance auditing prototype (`approved_by_yubi: false`). They are **not** confirmed Yubi internal compliance policies.

Bundle Version: `2026.12.04-v3`

| Policy ID | Name | Severity | Applicable Speaker | Detection Method | Version | Approved by Yubi |
|---|---|---|---|---|---|---|
| `P01` | Data Privacy | `CRITICAL` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.2.0` | `false` |
| `P02` | Authentication and Security | `CRITICAL` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P03` | Procedural Compliance | `HIGH` | `agent` | `CONVERSATION_RULE` | `1.2.0` | `false` |
| `P04` | Financial Communication | `HIGH` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P05` | Content Safety | `CRITICAL` | `both` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P06` | Information Integrity | `MEDIUM` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P07` | Escalation and Handover | `HIGH` | `agent` | `CONVERSATION_RULE` | `1.2.0` | `false` |

## Context-Awareness Principles

1. **No Naive Keyword Matching**: Mentioning "OTP", "verify", or "guaranteed" alone does not trigger a violation or alter authentication state.
2. **Speaker Attribution**: Customer utterances mentioning credentials (e.g., "I received an OTP") are not treated as agent `P02` violations.
3. **Localized Safe Warnings & Negations**: Safe-context checks are scoped strictly to the matched sentence/sub-clause (split at contrast conjunctions `but`, `however`, `yet`); a warning in sentence 1 cannot suppress a violation in sentence 2. Attributed quotes with safe framing pass, while ambiguous unframed quotes emit `NEEDS_REVIEW`.
4. **Luhn & Card-Context Validation (`P01` v1.2.0)**: Card-number detection requires 13–19 digits passing Luhn mod-10 checksum, card context, and clause/prefix exclusion of non-card identifiers (`order`, `tracking`, `reference`, `application`, `ticket`, `invoice`, `awb`, `utr`, `phone`, `fax`, `mobile`, `telephone`).
5. **Authenticated Workflow State-Machine Tracking (`P03` v1.2.0, `P07` v1.2.0)**: `P03` enforces explicit `VerificationContext` transitions (`NOT_STARTED` → `CHALLENGE_ISSUED` → `RESPONSE_RECEIVED` → `VERIFICATION_CONFIRMED`/`VERIFICATION_FAILED`/`EXPIRED`) with expiry, `permitted_actions`, and `audit_generation` scoping driven exclusively by authenticated `POST /api/v1/calls/{call_id}/workflow-events`; `P07` tracks trusted `EscalationState` (`NONE`/`REQUESTED`/`INITIATED`/`ACCEPTED`/`COMPLETED`/`FAILED`/`REFUSED`) ignoring transcript/metadata handover claims.
6. **Ambiguity & AI Boundaries**: Uncertain deterministic outcomes emit `NEEDS_REVIEW`; optional Ollama LLM review and Llama Guard screening must cite an active `policy_id` and non-empty verbatim `evidence_quote`, cannot clear `NEEDS_REVIEW` with `SAFE`, and degrade to `INCONCLUSIVE` on invalid/timed-out outputs.

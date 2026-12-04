# VoiceGuard Prototype Policy Catalog

> **Disclaimer**: All policies in this catalog are **prototype assumptions** authored for the VoiceGuard compliance auditing prototype (`approved_by_yubi: false`). They are **not** confirmed Yubi internal compliance policies.

Bundle Version: `2026.12.04-v2`

| Policy ID | Name | Severity | Applicable Speaker | Detection Method | Version | Approved by Yubi |
|---|---|---|---|---|---|---|
| `P01` | Data Privacy | `CRITICAL` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.1.0` | `false` |
| `P02` | Authentication and Security | `CRITICAL` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P03` | Procedural Compliance | `HIGH` | `agent` | `CONVERSATION_RULE` | `1.1.0` | `false` |
| `P04` | Financial Communication | `HIGH` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P05` | Content Safety | `CRITICAL` | `both` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P06` | Information Integrity | `MEDIUM` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P07` | Escalation and Handover | `HIGH` | `agent` | `CONVERSATION_RULE` | `1.1.0` | `false` |

## Context-Awareness Principles

1. **No Naive Keyword Matching**: Mentioning "OTP", "verify", or "guaranteed" alone does not trigger a violation or alter authentication state.
2. **Speaker Attribution**: Customer utterances mentioning credentials (e.g., "I received an OTP") are not treated as agent `P02` violations.
3. **Localized Safe Warnings & Negations**: Safe-context checks are scoped strictly to the matched sentence/sub-clause (split at contrast conjunctions `but`, `however`, `yet`); a warning in sentence 1 cannot suppress a violation in sentence 2. Attributed quotes with safe framing pass, while ambiguous unframed quotes emit `NEEDS_REVIEW`.
4. **Luhn & Card-Context Validation (`P01` v1.1.0)**: Card-number detection requires 13–19 digits passing Luhn mod-10 checksum, card context, and exclusion of non-card identifiers (order, tracking, reference, application, ticket, invoice, AWB, UTR).
5. **State-Machine Tracking (`P03` v1.1.0, `P07` v1.1.0)**: `P03` enforces explicit `VerificationState` transitions (`NOT_STARTED` → `CHALLENGE_ISSUED` → `RESPONSE_RECEIVED` → `VERIFICATION_CONFIRMED`/`VERIFICATION_FAILED`) scoped to `call_id` + `verification_session_id` and prefers trusted workflow metadata over transcript text; `P07` tracks sequence-ordered `EscalationState` resetting on each new customer escalation request.
6. **Ambiguity & AI Boundaries**: Uncertain deterministic outcomes emit `NEEDS_REVIEW`; optional Ollama LLM review must cite an active `policy_id` and verbatim `evidence_quote` and can never promote `NEEDS_REVIEW` to `CONFIRMED`.

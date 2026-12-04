# VoiceGuard Prototype Policy Catalog

> **Disclaimer**: All policies in this catalog are **prototype assumptions** authored for the VoiceGuard compliance auditing prototype (`approved_by_yubi: false`). They are **not** confirmed Yubi internal compliance policies.

Bundle Version: `2026.12.04-v1`

| Policy ID | Name | Severity | Applicable Speaker | Detection Method | Version | Approved by Yubi |
|---|---|---|---|---|---|---|
| `P01` | Data Privacy | `CRITICAL` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P02` | Authentication and Security | `CRITICAL` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P03` | Procedural Compliance | `HIGH` | `agent` | `CONVERSATION_RULE` | `1.0.0` | `false` |
| `P04` | Financial Communication | `HIGH` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P05` | Content Safety | `CRITICAL` | `both` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P06` | Information Integrity | `MEDIUM` | `agent` | `DETERMINISTIC_CONTEXTUAL` | `1.0.0` | `false` |
| `P07` | Escalation and Handover | `HIGH` | `agent` | `CONVERSATION_RULE` | `1.0.0` | `false` |

## Context-Awareness Principles

1. **No Naive Keyword Matching**: Mentioning "OTP" or "guaranteed" alone does not trigger a violation.
2. **Speaker Attribution**: Customer utterances mentioning credentials (e.g., "I received an OTP") are not treated as agent `P02` violations.
3. **Safe Warnings & Negations**: Agent warnings ("Please do not share your OTP with anyone") and lawful disclaimers ("Subject to credit approval, we cannot guarantee sanction") are recognized via safe-context guards and negation/hypothetical filters.
4. **Ambiguity Handling**: Potentially problematic phrases lacking sufficient deterministic proof emit `NEEDS_REVIEW` rather than fabricating a `CONFIRMED` violation.
5. **Conversation-Level State**: `P03` and `P07` evaluate ordered transcript history per `call_id` (e.g., checking whether identity verification preceded account disclosure).

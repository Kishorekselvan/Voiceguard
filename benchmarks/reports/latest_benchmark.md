# VoiceGuard Benchmark Report

- **Timestamp (UTC)**: `2026-12-04T08:00:37.780090+00:00`
- **OS / Python / CPUs**: `Windows 11` | Python `3.14.10` | `16` logical CPUs
- **Modelled Targets (Not Measured Yubi Traffic)**: ~116 events/s steady state (100,000 calls/day), ~1,160 events/s 10x burst

| Stage | Users | API RPS | HTTP Fail % | API P50/P95/P99 (ms) | Unique Events | Audited (excl. DLQ) | DLQ | E2E P50/P95/P99 (ms) | Eff. ev/s | Lag |
|---|---:|---:|---:|---|---:|---:|---:|---|---:|---:|
| `stage1_smoke` | 10 | 56.24 | 0.0% | 33.0 / 170.0 / 280.0 | 569 | 569 (100.0%) | 0 | 282.83 / 569.56 / 699.19 | 35.0 | 0 |
| `stage2_sustained` | 30 | 61.0 | 0.0% | 290.0 / 780.0 / 980.0 | 1127 | 1127 (100.0%) | 0 | 6278.79 / 8965.28 / 9125.4 | 42.64 | 0 |
| `stage3_burst` | 60 | 64.43 | 0.0% | 740.0 / 1400.0 / 1600.0 | 1033 | 1033 (100.0%) | 0 | 5624.48 / 8359.68 / 8485.75 | 48.04 | 0 |

## Outcome Breakdown by Stage

| Stage | Confirmed Violations | Compliant | Needs Review | Inconclusive | Duplicate Findings |
|---|---:|---:|---:|---:|---:|
| `stage1_smoke` | 240 | 329 | 0 | 0 | 0 |
| `stage2_sustained` | 441 | 686 | 0 | 0 | 0 |
| `stage3_burst` | 374 | 659 | 0 | 0 | 0 |

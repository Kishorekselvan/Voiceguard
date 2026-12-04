# VoiceGuard Benchmark Report

- **Timestamp (UTC)**: `2026-12-04T13:12:25.813004+00:00`
- **OS / Python / CPUs**: `Windows 11` | Python `3.14.10` | `16` logical CPUs
- **Modelled Targets (Not Measured Yubi Traffic)**: ~116 events/s steady state (100,000 calls/day), ~1,160 events/s 10x burst

| Stage | Users | API RPS | HTTP Fail % | API P50/P95/P99 (ms) | Unique Events | Audited (excl. DLQ) | DLQ | E2E P50/P95/P99 (ms) | Eff. ev/s | Lag |
|---|---:|---:|---:|---|---:|---:|---:|---|---:|---:|
| `stage1_smoke` | 10 | 41.83 | 0.0% | 86.0 / 290.0 / 410.0 | 415 | 415 (100.0%) | 0 | 5472.63 / 7719.59 / 7951.09 | 24.56 | 0 |

## Outcome Breakdown by Stage

| Stage | Non-Compliant | Compliant | Needs Review | Inconclusive | Duplicate Findings |
|---|---:|---:|---:|---:|---:|
| `stage1_smoke` | 174 | 241 | 0 | 0 | 0 |

# VoiceGuard Benchmark Report

- **Timestamp (UTC)**: `2026-12-04T09:18:45.298519+00:00`
- **OS / Python / CPUs**: `Windows 11` | Python `3.14.10` | `16` logical CPUs
- **Modelled Targets (Not Measured Yubi Traffic)**: ~116 events/s steady state (100,000 calls/day), ~1,160 events/s 10x burst

| Stage | Users | API RPS | HTTP Fail % | API P50/P95/P99 (ms) | Unique Events | Audited (excl. DLQ) | DLQ | E2E P50/P95/P99 (ms) | Eff. ev/s | Lag |
|---|---:|---:|---:|---|---:|---:|---:|---|---:|---:|
| `stage1_smoke` | 10 | 59.59 | 0.0% | 30.0 / 130.0 / 300.0 | 616 | 616 (100.0%) | 0 | 4811.85 / 7771.44 / 7856.45 | 38.37 | 0 |
| `stage2_sustained` | 30 | 69.66 | 0.0% | 240.0 / 680.0 / 860.0 | 1243 | 1243 (100.0%) | 0 | 17326.74 / 22476.05 / 23198.36 | 47.72 | 0 |
| `stage3_burst` | 60 | 70.89 | 0.0% | 660.0 / 1200.0 / 1300.0 | 1053 | 1053 (100.0%) | 0 | 14585.5 / 19471.1 / 20053.19 | 49.32 | 0 |

## Outcome Breakdown by Stage

| Stage | Non-Compliant | Compliant | Needs Review | Inconclusive | Duplicate Findings |
|---|---:|---:|---:|---:|---:|
| `stage1_smoke` | 248 | 368 | 0 | 0 | 0 |
| `stage2_sustained` | 497 | 746 | 0 | 0 | 0 |
| `stage3_burst` | 401 | 652 | 0 | 0 | 0 |

# VoiceGuard Capacity & Bottleneck Analysis

- **Latest Run**: `5d87a961e134` (`burst`)
- **Modelled Targets (Illustrative Only)**: `116 events/s` sustained (`100,000` calls/day), `1,160 events/s` 10x burst.
- **Observed Bottleneck**: Single-node PostgreSQL transactional intake locking (`calls FOR UPDATE` + `outbox_events`) and single-process Uvicorn HTTP intake bound single-node throughput; deterministic rule evaluation (`worker_latency_ms`) remains sub-20ms P50.

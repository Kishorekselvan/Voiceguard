# VoiceGuard Scalability Report

## Workload Assumptions vs. Measured Local Baseline

- **Modelled Target (Illustrative, Not Measured Yubi Traffic)**:
  - Steady state: `100,000` calls/day (~`1.16` calls/s, ~`116` events/s assuming ~100 events/call or bursty turn streams).
  - 10x burst: ~`1,160` events/s.
- **Measured Local Smoke Benchmark (`scripts/run_benchmark.py --profile smoke`)**:
  - Environment: Single-node Docker Compose (`postgres`, `kafka`, `api`, `outbox`, `worker`, `ai-worker`) on Windows 11 (`15589.0 MB` host RAM used during run, `63.6%` CPU).
  - Results: `10` users (`15s`), `563` HTTP requests, `41.83` API RPS, `0.0%` HTTP failure rate, `415/415` (`100.0%`) audited, `0` DLQ, `0` lag, `audit_worker_p50=17.66ms`, `audit_worker_p95=55.69ms`, `api_p95=290.0ms`, `e2e_audit_p95=7719.59ms`.

## Bottleneck Analysis & Scaling Path

1. **Decoupled Ingestion & Deterministic Audit**:
   - FastAPI ingestion writes to PostgreSQL (`OutboxEvent`) without waiting for Kafka or Ollama, keeping ingestion latency low (`ingest_write_p95=320.0ms` under 10-user local Docker load).
   - `outbox_publisher` uses `FOR UPDATE SKIP LOCKED` + lease tokens to fan out `voiceguard.call-events` and `voiceguard.ai-review`.
2. **Asynchronous AI Worker & Bounded Concurrency**:
   - `ai_worker` (`voiceguard.ai-review`) decouples LLM inference latency (`~1-50s` depending on model/hardware) from deterministic turn evaluation.
   - `OLLAMA_MAX_CONCURRENCY=4` prevents GPU/CPU thrashing per worker instance.
3. **Horizontal Scaling Path Toward 100k Calls/Day**:
   - Increase `KAFKA_NUM_PARTITIONS` (currently `3`) keyed by `call_id` to scale `worker` and `ai-worker` replicas linearly while preserving per-call sequence ordering.
   - Enable Redis (`REDIS_ENABLED=true`) for distributed rate limiting and checksum-verified policy bundle caching to reduce PostgreSQL read load.
   - Run dedicated GPU-backed Ollama / vLLM inference replicas behind a load balancer for `llama3.2:3b` and `llama-guard3:1b` to keep contextual AI queue depth (`AI_QUEUE_MAX_PENDING=500`) drained.

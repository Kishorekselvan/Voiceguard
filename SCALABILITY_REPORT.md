# VoiceGuard Scalability Report

## 1. Workload Assumptions vs. Measured Local Baseline

- **Modelled Targets (Illustrative Only, Not Measured Yubi Traffic)**:
  - Steady state: `100,000` calls/day (`~116 events/s`).
  - 10x burst: `~1,160 events/s`.
- **Measured Environment**: Windows 11, 16 logical CPUs, 16 GB host RAM, Docker Desktop Linux VM (`1.915 GiB` RAM limit), PostgreSQL 16, Kafka 3.9 KRaft (3 partitions), single API/worker/outbox/ai-worker replicas, Dockerized Ollama (`llama3.2:3b` + `llama-guard3:1b` on CPU).

## 2. Measured Experiment Results (Run-ID Isolated)

| Experiment | Mode | Target ev/s | Offered ev/s | Window Completed ev/s | E2E Audited ev/s | Audited % | API P95 (ms) | Worker P50/P99 (ms) | E2E P95 (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|
| `smoke` (10u, 15s) | `deterministic` | — | `31.93` | `18.58` | `21.20` | `100.0%` (`508/508`) | `230.0` | `16.36 / 80.76` | `7,675.65` |
| `sustained` (40u, 20s) | `hybrid` | `116.0` | `12.23` | `0.71` | `0.27` | `8.22%` (`25/304`) | `9,000.0` | `18.45 / 44,459.53` | `75,167.73` |
| `burst` (80u, 15s) | `deterministic` (queued behind AI) | `1,160.0` | `6.19` | `0.00` | `0.00` | `0.0%` (`0/262` in 60s) | `3,600.0` | `N/A` (queued) | `N/A` |

- **`ai-comparison` & `soak`**: `ai-comparison` hit a transient `psycopg.OperationalError` (`server closed the connection unexpectedly`) under `1.915 GiB` Docker VM memory pressure; full 15–60 min `sustained`/`soak` and multi-partition horizontal matrix (`3/6/12` partitions) were not executed on this constrained VM.

## 3. Bottleneck Analysis & Scaling Path

1. **Primary Bottleneck (Hybrid Mode)**: CPU-only Ollama inference (`~44s` P99 worker latency, `605–869 MiB` / `1.915 GiB` VM RAM) saturates single-worker throughput and starves concurrent workloads.
2. **Secondary Bottleneck (Deterministic Mode)**: Single-process Uvicorn HTTP intake + PostgreSQL `calls FOR UPDATE` / `outbox_events` row locking caps deterministic intake well below `1,160 ev/s`.
3. **Scaling Path**: Deploy GPU-backed Ollama/vLLM replicas, scale Uvicorn API instances behind a load balancer, increase Kafka `voiceguard.call-events` partitions (`6`–`12` keyed by `call_id`) with matching `worker`/`ai-worker` replicas, and allocate `>= 8 GiB` VM RAM.

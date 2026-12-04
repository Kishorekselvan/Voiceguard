# VoiceGuard Benchmarking Methodology & Guide

VoiceGuard's benchmark suite (`benchmarks/run.py`, `benchmarks/locustfile.py`, `benchmarks/collectors/`) measures throughput, latency, reliability, Kafka lag, and container resource utilization with strict per-run isolation.

## 1. Measurement Methodology

- **Run Isolation (`benchmark_run_id`)**: Every stage assigns a unique 12-char `benchmark_run_id` embedded in `call_id` (`bench-<run_id>-call-<n>`) and `metadata.extensions.benchmark_run_id`. All PostgreSQL queries (`audit_runs`, `transcript_events`, `violations`, `outbox_events`, `processing_failures`, `ai_review_tasks`) filter strictly by `call_id LIKE 'bench-<run_id>-%'` so historical data never contaminates metrics or duplicate counts.
- **Throughput Separation**:
  - *Measurement-window throughput*: `completed_in_window_events_per_sec` (events reaching `PROCESSED` during the load-generation window) and `offered_events_per_sec` / `accepted_events_per_sec`.
  - *End-to-end completion throughput*: `e2e_audited_events_per_sec` (total audited events divided by load window + drain duration).
- **Exact Percentiles**: `P50`, `P90`, `P95`, `P99`, and `Max` are computed directly from raw PostgreSQL (`PERCENTILE_CONT`) and Locust observations—never averaged across independent runs.
- **Continuous Monitoring**: `kafka_collector.py` samples `voiceguard-audit-workers` lag during the run and after drain; `resource_collector.py` captures `docker stats --no-stream`, container health, and `pg_stat_activity` active/lock-waiting connections.

## 2. Workload Profiles & Commands

```powershell
# Lightweight smoke benchmark (10 users, 15s, deterministic)
python -m benchmarks.run --profile smoke

# Rate-controlled sustained workload (116 ev/s target, 15 min)
python -m benchmarks.run --profile sustained --rate 116 --duration 900

# 10x burst workload (1,160 ev/s target, 3 min)
python -m benchmarks.run --profile burst --rate 1160 --duration 180

# Soak test (116 ev/s target, 30 min)
python -m benchmarks.run --profile soak --rate 116 --duration 1800

# AI mode comparison (deterministic, contextual_ai, safety, hybrid)
python -m benchmarks.run --profile ai-comparison

# Isolated fault-recovery suite (duplicate + out-of-order)
python -m benchmarks.run --profile fault-recovery
```

## 3. Reports & Hardware Requirements

Reports are written to `benchmarks/reports/raw/benchmark_<id>.json`, `benchmarks/reports/latest_benchmark.json`, `benchmarks/reports/latest_benchmark.md`, and `benchmarks/reports/capacity_analysis.md`. Full AI-enabled load tests (`hybrid`, `116+ ev/s`) require >4 GB Docker VM RAM (or GPU-accelerated Ollama); a 2 GB Docker VM is sufficient only for deterministic smoke and fault-recovery runs.

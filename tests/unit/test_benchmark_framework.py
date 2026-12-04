"""Unit tests for VoiceGuard benchmark isolation, throughput, percentiles, collectors, and reports."""

import json
from pathlib import Path

from benchmarks import run as bench_run
from benchmarks.collectors.db_collector import compute_percentiles
from benchmarks.collectors.kafka_collector import collect_kafka_lag, parse_kafka_consumer_groups_output
from benchmarks.collectors.resource_collector import collect_docker_resources, parse_docker_stats_lines
from benchmarks.workloads.utterances import pick_utterance


def test_throughput_breakdown_separates_window_and_drain() -> None:
    tp = bench_run.compute_throughput_breakdown(
        total_submitted=200,
        accepted=180,
        unique_persisted=180,
        completed_during_window=120,
        completed_after_drain=180,
        failed_events=0,
        pending_at_window_end=60,
        window_duration_s=10.0,
        total_e2e_duration_s=15.0,
    )
    assert tp["offered_events_per_sec"] == 20.0
    assert tp["accepted_events_per_sec"] == 18.0
    assert tp["completed_in_window_events_per_sec"] == 12.0
    assert tp["e2e_audited_events_per_sec"] == 12.0
    assert tp["pending_at_window_end"] == 60


def test_compute_percentiles_p50_p90_p95_p99_max() -> None:
    samples = [float(i) for i in range(1, 101)]
    pct = compute_percentiles(samples)
    assert pct["p50"] == 50.5
    assert pct["p90"] == 90.1
    assert pct["p95"] == 95.05
    assert pct["p99"] == 99.01
    assert pct["max"] == 100.0
    assert compute_percentiles([]) == {"p50": None, "p90": None, "p95": None, "p99": None, "max": None}


def test_kafka_lag_parser_and_failure_handling(monkeypatch) -> None:
    sample_out = (
        "GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG\n"
        "voiceguard-audit-workers voiceguard.call-events 0 100 105 5\n"
        "voiceguard-audit-workers voiceguard.call-events 1 200 200 0\n"
        "voiceguard-audit-workers voiceguard.call-events 2 150 153 3\n"
    )
    parsed = parse_kafka_consumer_groups_output(sample_out)
    assert parsed["total_lag"] == 8
    assert len(parsed["partitions"]) == 3

    monkeypatch.setattr(
        "benchmarks.collectors.kafka_collector.subprocess.run",
        lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("docker down")),
    )
    res = collect_kafka_lag()
    assert res["available"] is False
    assert res["total_lag"] is None


def test_resource_collector_parser_and_failure_handling(monkeypatch) -> None:
    ndjson = (
        json.dumps({"Name": "voiceguard-api", "CPUPerc": "12.5%", "MemUsage": "120MiB / 2GiB"})
        + "\n"
        + json.dumps({"Name": "voiceguard-postgres", "CPUPerc": "8.1%", "MemUsage": "90MiB / 2GiB"})
    )
    rows = parse_docker_stats_lines(ndjson)
    assert len(rows) == 2
    assert rows[0]["container"] == "voiceguard-api"

    monkeypatch.setattr(
        "benchmarks.collectors.resource_collector.subprocess.run",
        lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("no docker")),
    )
    res = collect_docker_resources()
    assert res["available"] is False


def test_workload_modes_and_report_consistency(tmp_path: Path, monkeypatch) -> None:
    _, det_txt = pick_utterance("deterministic")
    _, ai_txt = pick_utterance("contextual_ai")
    _, saf_txt = pick_utterance("safety")
    assert det_txt and ai_txt and saf_txt
    assert det_txt != saf_txt

    monkeypatch.setattr(bench_run, "REPORT_DIR", tmp_path)
    monkeypatch.setattr(bench_run, "RAW_DIR", tmp_path / "raw")
    report = {
        "benchmark_suite_id": "run123456",
        "timestamp_utc": "2026-12-04T20:00:00+00:00",
        "profile": "smoke",
        "api_url": "http://127.0.0.1:8000",
        "machine": {
            "os": "Windows 11",
            "python": "3.14.10",
            "cpu_count_logical": 16,
            "ram_total_mb": 16000.0,
            "docker_version": "29.10.1",
            "git_commit_sha": "abc1234",
        },
        "stages": [
            {
                "benchmark_run_id": "sub123",
                "stage": "stage1_smoke",
                "workload_mode": "deterministic",
                "api_latency_ms": {"p50": 10.0, "p90": 20.0, "p95": 25.0, "p99": 30.0, "max": 40.0},
                "throughput": bench_run.compute_throughput_breakdown(100, 90, 90, 80, 90, 0, 10, 10.0, 12.0),
                "successfully_audited_pct": 100.0,
                "kafka_lag": {"peak_during_run": 2},
                "db_metrics": {
                    "e2e_latency_ms": {"p50": 50.0, "p90": 80.0, "p95": 100.0, "p99": 120.0, "max": 150.0},
                    "duplicate_findings": 0,
                },
            }
        ],
        "fault_recovery": None,
    }
    paths = bench_run.write_reports(report)
    assert paths["raw"].exists()
    assert paths["json"].exists()
    assert paths["markdown"].exists()
    assert paths["capacity"].exists()

"""Kafka consumer-group lag collector (per-partition and total) with graceful fallback."""

import subprocess
from typing import Any


def parse_kafka_consumer_groups_output(stdout: str) -> dict[str, Any]:
    """Parse `kafka-consumer-groups.sh --describe` output into per-partition and total lag."""
    partitions: list[dict[str, Any]] = []
    total_lag = 0
    for line in stdout.splitlines():
        parts = line.split()
        # Expected columns: GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
        if len(parts) >= 6 and parts[2].isdigit():
            lag_val = int(parts[5]) if parts[5].isdigit() else 0
            total_lag += lag_val
            partitions.append(
                {
                    "group": parts[0],
                    "topic": parts[1],
                    "partition": int(parts[2]),
                    "current_offset": int(parts[3]) if parts[3].isdigit() else None,
                    "log_end_offset": int(parts[4]) if parts[4].isdigit() else None,
                    "lag": lag_val,
                }
            )
    return {"total_lag": total_lag, "partitions": partitions}


def collect_kafka_lag(group: str = "voiceguard-audit-workers") -> dict[str, Any]:
    """Query Kafka lag from running Docker kafka container; returns available=False on failure."""
    cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        "localhost:19092",
        "--describe",
        "--group",
        group,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=8, check=False)
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "total_lag": None, "partitions": [], "error": str(exc)}
    if proc.returncode != 0:
        return {
            "available": False,
            "total_lag": None,
            "partitions": [],
            "error": proc.stderr.strip() or f"exit {proc.returncode}",
        }
    parsed = parse_kafka_consumer_groups_output(proc.stdout)
    return {"available": True, **parsed}

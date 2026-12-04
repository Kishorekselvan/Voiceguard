"""Lightweight host + Docker container resource collector for VoiceGuard benchmarks."""

import json
import os
import platform
import subprocess
from typing import Any

import psutil


def parse_docker_stats_lines(stdout: str) -> list[dict[str, Any]]:
    """Parse `docker stats --no-stream --format '{{json .}}'` NDJSON lines."""
    items: list[dict[str, Any]] = []
    for line in stdout.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            row = json.loads(stripped)
            items.append(
                {
                    "container": row.get("Name"),
                    "cpu_percent": row.get("CPUPerc"),
                    "mem_usage": row.get("MemUsage"),
                    "mem_percent": row.get("MemPerc"),
                    "net_io": row.get("NetIO"),
                    "pids": row.get("PIDs"),
                }
            )
        except json.JSONDecodeError:
            continue
    return items


def collect_docker_resources() -> dict[str, Any]:
    """Capture Docker container CPU/RAM stats and health without failing if Docker is unreachable."""
    try:
        stats_proc = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        ps_proc = subprocess.run(
            ["docker", "compose", "--profile", "ai", "ps", "--format", "json"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if stats_proc.returncode != 0:
            return {"available": False, "containers": [], "health": [], "error": stats_proc.stderr.strip()}
        health_rows: list[dict[str, Any]] = []
        if ps_proc.returncode == 0:
            for line in ps_proc.stdout.splitlines():
                stripped = line.strip()
                if stripped.startswith("{"):
                    try:
                        obj = json.loads(stripped)
                        health_rows.append(
                            {
                                "service": obj.get("Service"),
                                "state": obj.get("State"),
                                "health": obj.get("Health"),
                            }
                        )
                    except json.JSONDecodeError:
                        continue
        return {
            "available": True,
            "containers": parse_docker_stats_lines(stats_proc.stdout),
            "health": health_rows,
        }
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "containers": [], "health": [], "error": str(exc)}


def collect_machine_metadata() -> dict[str, Any]:
    """Collect host OS, CPU, RAM, Python, Docker, and Git commit SHA metadata."""
    docker_ver = "unavailable"
    git_sha = "unknown"
    try:
        dv = subprocess.run(["docker", "--version"], capture_output=True, text=True, timeout=5, check=False)
        if dv.returncode == 0:
            docker_ver = dv.stdout.strip()
    except Exception:  # noqa: BLE001
        pass
    try:
        gs = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, timeout=5, check=False
        )
        if gs.returncode == 0:
            git_sha = gs.stdout.strip()
    except Exception:  # noqa: BLE001
        pass
    mem = psutil.virtual_memory()
    return {
        "os": f"{platform.system()} {platform.release()}",
        "python": platform.python_version(),
        "cpu_count_logical": os.cpu_count(),
        "ram_total_mb": round(mem.total / (1024 * 1024), 1),
        "ram_available_mb": round(mem.available / (1024 * 1024), 1),
        "docker_version": docker_ver,
        "git_commit_sha": git_sha,
    }

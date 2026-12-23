# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Docker/Colima memory inspection helpers for the quickstart measurements.

Uses the standard library only. Container memory caps come from the quickstart
Compose file (PLAN-quickstart §0): object-store 768 MiB, catalog 512 MiB,
registry 512 MiB, lakeindex 1280 MiB (sum 3072 MiB).
"""

from __future__ import annotations

import re
import shlex
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

DOCKER_COMPOSE_PROJECT = "lakeindex-quickstart"
EXPECTED_SERVICES: tuple[str, ...] = ("object-store", "catalog", "registry", "lakeindex")
SERVICE_CAPS_MIB: dict[str, int] = {
    "object-store": 768,
    "catalog": 512,
    "registry": 512,
    "lakeindex": 1280,
}
SERVICE_CAP_SUM_MIB = sum(SERVICE_CAPS_MIB.values())
DOCKER_VM_MEMORY_LIMIT_BYTES = 4 * 1024 * 1024 * 1024

_UNIT_BYTES = {
    "B": 1,
    "kB": 1000,
    "KB": 1024,
    "KiB": 1024,
    "MB": 1_000_000,
    "MiB": 1024**2,
    "GB": 1_000_000_000,
    "GiB": 1024**3,
    "TB": 1_000_000_000_000,
    "TiB": 1024**4,
}
_STATS_LINE = re.compile(
    r"^\s*(?P<container_id>\S+)\s+(?P<name>\S+)\s+(?P<cpu>[0-9.]+)%\s+"
    r"(?P<usage_value>[0-9.]+)(?P<usage_unit>[A-Za-z]+)\s*/\s*"
    r"(?P<limit_value>[0-9.]+)(?P<limit_unit>[A-Za-z]+)\s+"
    r"(?P<mem_percent>[0-9.]+)%\s+"
)

CGROUP_PEAK_PREFIX = "__CGROUP_MEMORY_PEAK_BYTES__"
CGROUP_MAX_PREFIX = "__CGROUP_MEMORY_MAX_BYTES__"
_CGROUP_PEAK_LINE = re.compile(rf"^{CGROUP_PEAK_PREFIX}\s+(\d+)\s*$")
_CGROUP_MAX_LINE = re.compile(rf"^{CGROUP_MAX_PREFIX}\s+(\S+)\s*$")


def cgroup_shell_script(command: list[str]) -> str:
    """Wrap a container command so its cgroup v2 peak/max memory is printed to stdout."""
    quoted = " ".join(shlex.quote(argument) for argument in command)
    return "\n".join(
        [
            "set -o pipefail",
            quoted,
            "rc=$?",
            "if [ -r /sys/fs/cgroup/memory.peak ]; then",
            f"  printf '{CGROUP_PEAK_PREFIX} %s\\n' \"$(cat /sys/fs/cgroup/memory.peak)\"",
            "fi",
            "if [ -r /sys/fs/cgroup/memory.max ]; then",
            f"  printf '{CGROUP_MAX_PREFIX} %s\\n' \"$(cat /sys/fs/cgroup/memory.max)\"",
            "fi",
            "exit $rc",
        ]
    )


def parse_cgroup_lines(stdout: str) -> tuple[int | None, int | None, str | None]:
    """Return (memory.peak bytes, memory.max bytes, memory.max text) from wrapper output."""
    peak: int | None = None
    maximum: int | None = None
    maximum_text: str | None = None
    for line in stdout.splitlines():
        stripped = line.strip()
        peak_match = _CGROUP_PEAK_LINE.match(stripped)
        if peak_match:
            peak = int(peak_match.group(1))
        max_match = _CGROUP_MAX_LINE.match(stripped)
        if max_match:
            maximum_text = max_match.group(1)
            if maximum_text.isdigit():
                maximum = int(maximum_text)
    return peak, maximum, maximum_text


def bytes_to_mib(value: int | None) -> float | None:
    if value is None:
        return None
    return round(value / (1024 * 1024), 1)


def parse_memory_quantity(value: str, unit: str) -> int:
    multiplier = _UNIT_BYTES.get(unit)
    if multiplier is None:
        raise ValueError(f"unknown memory unit {unit!r}")
    return int(float(value) * multiplier)


def compose_base_command(repo_root: Path) -> list[str]:
    return [
        "docker",
        "compose",
        "--env-file",
        str(repo_root / "versions.env"),
        "--env-file",
        str(repo_root / ".env"),
        "-f",
        str(repo_root / "quickstart" / "compose.yaml"),
    ]


def docker_info_memtotal_bytes() -> int | None:
    try:
        proc = subprocess.run(
            ["docker", "info", "--format", "{{.MemTotal}}"],
            capture_output=True,
            text=True,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    try:
        return int(proc.stdout.strip())
    except ValueError:
        return None


def list_quickstart_containers() -> dict[str, dict[str, str]]:
    """Map Compose service name -> {name, state} for the quickstart project."""
    proc = subprocess.run(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            f"label=com.docker.compose.project={DOCKER_COMPOSE_PROJECT}",
            "--format",
            '{{.Label "com.docker.compose.service"}}|{{.Names}}|{{.State}}',
        ],
        capture_output=True,
        text=True,
        timeout=20,
    )
    if proc.returncode != 0:
        return {}
    result: dict[str, dict[str, str]] = {}
    for line in proc.stdout.splitlines():
        parts = line.strip().split("|")
        if len(parts) != 3:
            continue
        service, name, state = parts
        current = result.get(service)
        # Prefer a running container if a exited one-off exists for the same service.
        if current is None or (current.get("state") != "running" and state == "running"):
            result[service] = {"name": name, "state": state}
    return result


def inspect_container(name: str) -> dict[str, Any] | None:
    fmt = (
        "{{.HostConfig.Memory}}|{{.HostConfig.MemorySwap}}|"
        "{{.State.OOMKilled}}|{{.State.Status}}|{{.RestartCount}}"
    )
    try:
        proc = subprocess.run(
            ["docker", "inspect", "--format", fmt, name],
            capture_output=True,
            text=True,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    parts = proc.stdout.strip().split("|")
    if len(parts) != 5:
        return None
    try:
        return {
            "name": name,
            "memory_limit_bytes": int(parts[0]),
            "memory_swap_limit_bytes": int(parts[1]),
            "oom_killed": parts[2].strip().lower() == "true",
            "status": parts[3].strip(),
            "restart_count": int(parts[4]),
        }
    except ValueError:
        return None


def record_container_inspections() -> dict[str, dict[str, Any]]:
    containers = list_quickstart_containers()
    inspections: dict[str, dict[str, Any]] = {}
    for service in EXPECTED_SERVICES:
        info = containers.get(service)
        if info is None:
            inspections[service] = {"present": False}
            continue
        inspected = inspect_container(info["name"])
        inspections[service] = (
            dict(inspected, container_name=info["name"], state=info["state"])
            if inspected is not None
            else {"present": False, "container_name": info["name"], "state": info["state"]}
        )
    return inspections


def parse_docker_stats(text: str) -> dict[str, dict[str, Any]]:
    """Parse ``docker stats --no-stream`` table output."""
    parsed: dict[str, dict[str, Any]] = {}
    for line in text.splitlines():
        match = _STATS_LINE.match(line)
        if not match:
            continue
        try:
            usage_bytes = parse_memory_quantity(
                match.group("usage_value"), match.group("usage_unit")
            )
            limit_bytes = parse_memory_quantity(
                match.group("limit_value"), match.group("limit_unit")
            )
        except ValueError:
            continue
        parsed[match.group("name")] = {
            "container_id": match.group("container_id"),
            "cpu_percent": float(match.group("cpu")),
            "mem_usage_bytes": usage_bytes,
            "mem_limit_bytes": limit_bytes,
            "mem_usage_mb": bytes_to_mib(usage_bytes),
            "mem_limit_mb": bytes_to_mib(limit_bytes),
            "mem_percent": float(match.group("mem_percent")),
            "raw_line": line,
        }
    return parsed


def start_docker_stats() -> subprocess.Popen[str]:
    return subprocess.Popen(
        ["docker", "stats", "--no-stream"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def finish_docker_stats(proc: subprocess.Popen[str], timeout: float = 15.0) -> dict[str, Any]:
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate()
    return {
        "returncode": proc.returncode,
        "raw": stdout,
        "stderr": stderr,
        "containers": parse_docker_stats(stdout),
    }


def capture_docker_stats_once() -> dict[str, Any]:
    proc = start_docker_stats()
    return finish_docker_stats(proc)


def docker_oom_events(since: str, until: str) -> dict[str, Any]:
    command = [
        "docker",
        "events",
        "--since",
        since,
        "--until",
        until,
        "--filter",
        "type=container",
        "--filter",
        "event=oom",
    ]
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.SubprocessError) as exc:
        return {"command": command, "returncode": None, "stdout": "", "stderr": str(exc)}
    return {
        "command": command,
        "returncode": proc.returncode,
        "stdout": proc.stdout,
        "stderr": proc.stderr,
        "events": [line for line in proc.stdout.splitlines() if line.strip()],
    }


class DockerStatsSampler(threading.Thread):
    """Continuously capture ``docker stats --no-stream`` samples while a job runs."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.samples: list[dict[str, Any]] = []
        self._stop_event = threading.Event()
        self._started_at = time.monotonic()

    def run(self) -> None:
        while not self._stop_event.is_set():
            offset_ms = round((time.monotonic() - self._started_at) * 1000.0, 1)
            sample = capture_docker_stats_once()
            sample["time_offset_ms"] = offset_ms
            self.samples.append(sample)
            self._stop_event.wait(0.05)

    def stop(self) -> list[dict[str, Any]]:
        self._stop_event.set()
        self.join(timeout=20.0)
        return self.samples

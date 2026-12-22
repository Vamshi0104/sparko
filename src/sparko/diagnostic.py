"""Shared presentation of offline observations and local scope snapshots."""

import json
from dataclasses import asdict, dataclass

WORK = (
    "shuffle_read_bytes",
    "shuffle_write_bytes",
    "disk_spill_bytes",
    "memory_spill_bytes",
    "jvm_gc_ms",
)
PROVENANCE = {
    "application_ms": "ApplicationEnd minus ApplicationStart timestamps",
    "stages": "StageCompleted by stage and attempt, Failure Reason distinguishes failures",
    "attempts": "TaskEnd by stage attempt, index and attempt. Retries exclude speculative tasks",
    "work": "Task Metrics from first successful index in a completed successful stage attempt. Read combines local and remote bytes. GC sums task samples and may overlap.",
}


@dataclass(frozen=True, slots=True)
class Diagnostic:
    source: str
    metrics: dict[str, int | None]
    warnings: dict[str, int]
    finding: dict[str, str | int] | None = None
    scope: str | None = None

    def to_json(self) -> str:
        data = asdict(self)
        data.update(
            schema_version=1,
            status="partial" if self.warnings else "complete",
            provenance=PROVENANCE
            if self.source in ("event_log", "listener")
            else {
                "scope": "Local scope counters only. Spark observations unavailable."
            },
        )
        return json.dumps(data, sort_keys=True, allow_nan=False)

    def to_text(self) -> str:
        lines = [
            f"Sparko · {self.source} · {'partial' if self.warnings else 'complete'}"
        ]
        if self.scope:
            lines.append(self.scope)
        for name, value in self.metrics.items():
            lines.append(f"{name} = {value if value is not None else 'unknown'}")
        if self.finding:
            f = self.finding
            lines.append(
                f"Stage {f['stage_id']} attempt {f['stage_attempt']} · {f['metric']} = {f['value']} {f['unit']}. {f['action']} {f['limitation']}"
            )
        for key, count in sorted(self.warnings.items()):
            lines.append(f"Warning · {key} = {count}")
        if self.source in ("event_log", "listener"):
            lines.extend(PROVENANCE.values())
        return "\n".join(lines)


def unknown_metrics() -> dict[str, int | None]:
    return dict.fromkeys(
        (
            "application_ms",
            "completed_stages",
            "failed_stages",
            "task_attempts",
            "failed_tasks",
            "successful_tasks",
            "task_retries",
            "stage_retries",
            *WORK,
        )
    )

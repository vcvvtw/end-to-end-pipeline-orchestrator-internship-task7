"""Pure stage model, gate predicates, planning, and report summarization."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

STAGES: tuple[str, ...] = ("enrich", "record", "link")
TERMINAL_SKIP_STATUSES: frozenset[str] = frozenset({"done", "skipped"})
ADDRESS_COLUMNS: tuple[str, ...] = ("postcode", "city", "street", "house_no")
STATUS_OK = 0
STATUS_ERROR = 4
STATUS_NO_WEBSITE = 5


@dataclass
class StageResult:
    stage: str
    status: str  # 'done' | 'skipped' | 'failed'
    message: str = ""
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PlannedStage:
    stage: str
    action: str  # 'run' | 'skip'
    reason: str = ""


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def address_complete(row: Mapping[str, Any]) -> bool:
    return all(_clean_text(row.get(col)) for col in ADDRESS_COLUMNS)


def has_video(row: Mapping[str, Any]) -> bool:
    return bool(_clean_text(row.get("video_url")))


def has_link_token(row: Mapping[str, Any]) -> bool:
    return bool(_clean_text(row.get("link_token")))


def is_due(stage: str, row: Mapping[str, Any]) -> bool:
    """Pure gate predicate derived solely from the live company/video DB row."""
    if stage not in STAGES:
        raise ValueError(f"Unknown stage: {stage!r}")

    status_code = row.get("status")
    if stage == "enrich":
        if status_code == STATUS_NO_WEBSITE:
            return False
        return not address_complete(row)
    if stage == "record":
        if status_code == STATUS_NO_WEBSITE:
            return False
        return not has_video(row)
    if stage == "link":
        return has_video(row) and not has_link_token(row)
    return False


def is_retryable_enrich_status(status_code: Any) -> bool:
    """Task 3 status 4 (ERROR) is transient; 1/2/3/5 are deterministic."""
    return status_code == STATUS_ERROR


def normalize_stage_list(raw: Sequence[str] | str | None) -> tuple[str, ...]:
    if raw is None:
        return STAGES
    if isinstance(raw, str):
        items = [part.strip().lower() for part in raw.split(",") if part.strip()]
    else:
        items = [str(part).strip().lower() for part in raw if str(part).strip()]
    if not items:
        return STAGES
    unknown = [item for item in items if item not in STAGES]
    if unknown:
        raise ValueError(f"Unknown stage(s): {', '.join(unknown)}. Allowed: {', '.join(STAGES)}")
    selected = set(items)
    return tuple(stage for stage in STAGES if stage in selected)


def apply_from_stage(stages: Sequence[str], from_stage: str | None) -> tuple[str, ...]:
    if not from_stage:
        return tuple(stages)
    target = from_stage.strip().lower()
    if target not in STAGES:
        raise ValueError(f"Unknown --from-stage: {from_stage!r}. Allowed: {', '.join(STAGES)}")
    start_idx = STAGES.index(target)
    allowed = set(STAGES[start_idx:])
    return tuple(stage for stage in stages if stage in allowed)


def plan_stages(
    row: Mapping[str, Any],
    state_rows: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    selected_stages: Sequence[str] = STAGES,
    from_stage: str | None = None,
    force: bool = False,
    force_stages: Sequence[str] = (),
) -> list[PlannedStage]:
    """Return ordered per-stage plan (run/skip) without side effects."""
    states = state_rows or {}
    forced_set = {s.strip().lower() for s in force_stages if str(s).strip()}
    unknown_forced = [s for s in forced_set if s not in STAGES]
    if unknown_forced:
        raise ValueError(f"Unknown --force-stage value(s): {', '.join(sorted(unknown_forced))}")

    ordered = apply_from_stage(normalize_stage_list(selected_stages), from_stage)
    plan: list[PlannedStage] = []
    will_run_record = False

    if row.get("status") == STATUS_NO_WEBSITE and not force:
        for stage in ordered:
            plan.append(PlannedStage(stage=stage, action="skip", reason="no_website"))
        return plan

    for stage in ordered:
        is_forced = force or (stage in forced_set)
        prev_state = states.get(stage) or {}
        prev_status = prev_state.get("status")
        prev_reason = (prev_state.get("detail") or {}).get("reason")
        was_blocked = prev_status == "skipped" and prev_reason == "blocked"

        if not is_forced and prev_status in TERMINAL_SKIP_STATUSES and not was_blocked:
            plan.append(PlannedStage(stage=stage, action="skip", reason=f"state={prev_status}"))
            continue

        if stage == "enrich":
            if is_forced or is_due("enrich", row):
                plan.append(PlannedStage(stage="enrich", action="run", reason="forced" if is_forced else "address_incomplete"))
            else:
                plan.append(PlannedStage(stage="enrich", action="skip", reason="address_complete"))
            continue

        if stage == "record":
            if is_forced or is_due("record", row):
                will_run_record = True
                plan.append(PlannedStage(stage="record", action="run", reason="forced" if is_forced else "no_video"))
            else:
                plan.append(PlannedStage(stage="record", action="skip", reason="video_exists"))
            continue

        if stage == "link":
            if is_forced:
                plan.append(PlannedStage(stage="link", action="run", reason="forced"))
            elif will_run_record and not has_link_token(row):
                plan.append(PlannedStage(stage="link", action="run", reason="after_record"))
            elif is_due("link", row):
                plan.append(PlannedStage(stage="link", action="run", reason="missing_link_token"))
            elif not has_video(row):
                plan.append(PlannedStage(stage="link", action="skip", reason="no_video"))
            else:
                plan.append(PlannedStage(stage="link", action="skip", reason="link_exists"))

    return plan


def summarize_report(company_records: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    summary = {
        stage: {"done": 0, "skipped": 0, "failed": 0, "blocked": 0}
        for stage in STAGES
    }
    for rec in company_records:
        stages = rec.get("stages") or {}
        for stage in STAGES:
            status = stages.get(stage)
            if status in summary[stage]:
                summary[stage][status] += 1
    return summary


def format_report_stage(stage_status: str, detail: Mapping[str, Any] | None = None) -> str:
    if stage_status == "skipped" and (detail or {}).get("reason") == "blocked":
        return "blocked"
    return stage_status

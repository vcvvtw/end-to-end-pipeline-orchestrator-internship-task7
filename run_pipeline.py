"""End-to-end orchestrator driving companies through enrich -> record -> link."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Callable, Mapping

import psycopg2
from psycopg2.extras import RealDictCursor

from impressum import COMPANIES_TABLE_SQL, load_dotenv
from pipeline import (
    ADDRESS_COLUMNS,
    STAGES,
    PlannedStage,
    StageResult,
    address_complete,
    format_report_stage,
    has_link_token,
    has_video,
    is_retryable_enrich_status,
    normalize_stage_list,
    plan_stages,
    summarize_report,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("run_pipeline")

BASE_DIR = Path(__file__).resolve().parent

VIDEOS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS videos (
    id SERIAL PRIMARY KEY,
    company_name TEXT NOT NULL UNIQUE,
    file_path TEXT NOT NULL,
    video_url TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

COMPANIES_MIGRATION_SQL = """
ALTER TABLE companies
    ADD COLUMN IF NOT EXISTS link_token TEXT UNIQUE,
    ADD COLUMN IF NOT EXISTS video_opened INTEGER NOT NULL DEFAULT 0;
"""

PIPELINE_STATE_SQL = """
CREATE TABLE IF NOT EXISTS pipeline_state (
    id SERIAL PRIMARY KEY,
    company_id INTEGER NOT NULL REFERENCES companies(id) ON DELETE CASCADE,
    stage TEXT NOT NULL CHECK (stage IN ('enrich', 'record', 'link')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'done', 'skipped', 'failed')),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    error TEXT,
    detail JSONB,
    UNIQUE (company_id, stage)
);
"""

PIPELINE_RUNS_SQL = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id SERIAL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    status TEXT,
    total INTEGER,
    summary JSONB
);
"""


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return int(raw.strip())


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def get_db_config() -> dict[str, Any]:
    return {
        "host": os.environ.get("DB_HOST", "127.0.0.1"),
        "port": _env_int("DB_PORT", 5432),
        "dbname": os.environ.get("DB_NAME", "videos"),
        "user": os.environ.get("DB_USER", "video_user"),
        "password": os.environ.get("DB_PASSWORD", "video_pass"),
        "connect_timeout": _env_int("DB_CONNECT_TIMEOUT", 10),
    }


def _clean_text(val: Any) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def _extract_postal_fields(raw_json: Any) -> dict[str, str]:
    if isinstance(raw_json, str):
        try:
            raw_json = json.loads(raw_json)
        except ValueError:
            return {}
    if not isinstance(raw_json, dict):
        return {}
    addr = raw_json.get("postal_address")
    if not isinstance(addr, dict):
        return {}
    out: dict[str, str] = {}
    for col in (*ADDRESS_COLUMNS, "country"):
        val = _clean_text(addr.get(col))
        if val:
            out[col] = val
    return out


class PipelineDB:
    def __init__(self, conn) -> None:
        self.conn = conn

    def ensure_schema(self) -> None:
        with self.conn.cursor() as cur:
            cur.execute(VIDEOS_TABLE_SQL)
            cur.execute(COMPANIES_TABLE_SQL)
            cur.execute(COMPANIES_MIGRATION_SQL)
            cur.execute(PIPELINE_STATE_SQL)
            cur.execute(PIPELINE_RUNS_SQL)
        self.conn.commit()

    def select_candidates(
        self,
        *,
        company: str | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        if limit is not None and limit <= 0:
            return []

        clauses: list[str] = []
        params: list[Any] = []
        if company:
            clauses.append("c.company_name = %s")
            params.append(company)

        sql = (
            "SELECT c.id, c.company_name, c.status, "
            "c.postcode, c.city, c.street, c.house_no, "
            "c.link_token, c.raw_json, v.video_url "
            "FROM companies c "
            "LEFT JOIN videos v ON v.company_name = c.company_name"
        )
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY c.id ASC"
        if limit is not None:
            sql += " LIMIT %s"
            params.append(limit)
        sql += ";"

        with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, tuple(params))
            return [dict(row) for row in cur.fetchall()]

    def fetch_company(self, company_id: int) -> dict[str, Any]:
        sql = (
            "SELECT c.id, c.company_name, c.status, "
            "c.postcode, c.city, c.street, c.house_no, "
            "c.link_token, c.raw_json, v.video_url "
            "FROM companies c "
            "LEFT JOIN videos v ON v.company_name = c.company_name "
            "WHERE c.id = %s;"
        )
        with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, (company_id,))
            row = cur.fetchone()
        if row is None:
            raise RuntimeError(f"Company id={company_id} not found")
        return dict(row)

    def load_states(self, company_ids: list[int]) -> dict[int, dict[str, dict[str, Any]]]:
        if not company_ids:
            return {}
        try:
            with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT company_id, stage, status, error, detail
                    FROM pipeline_state
                    WHERE company_id = ANY(%s);
                    """,
                    (company_ids,),
                )
                rows = cur.fetchall()
        except psycopg2.Error:
            self.conn.rollback()
            return {}

        grouped: dict[int, dict[str, dict[str, Any]]] = {}
        for row in rows:
            cid = int(row["company_id"])
            grouped.setdefault(cid, {})[str(row["stage"])] = dict(row)
        return grouped

    def backfill_address_from_raw_json(self, company_id: int) -> dict[str, Any]:
        row = self.fetch_company(company_id)
        if address_complete(row):
            return row
        extracted = _extract_postal_fields(row.get("raw_json"))
        if not extracted:
            return row

        assignments: list[str] = []
        params: list[Any] = []
        for col in (*ADDRESS_COLUMNS, "country"):
            if col in extracted:
                assignments.append(f"{col} = COALESCE(NULLIF(BTRIM({col}), ''), %s)")
                params.append(extracted[col])
        if not assignments:
            return row

        assignments.append("updated_at = NOW()")
        params.append(company_id)
        sql = f"UPDATE companies SET {', '.join(assignments)} WHERE id = %s;"
        try:
            with self.conn.cursor() as cur:
                cur.execute(sql, tuple(params))
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return self.fetch_company(company_id)

    def mark_stage(
        self,
        company_id: int,
        stage: str,
        status: str,
        *,
        error: str | None = None,
        detail: dict[str, Any] | None = None,
        started: bool = False,
        finished: bool = False,
    ) -> None:
        detail_json = json.dumps(detail or {}, ensure_ascii=False)
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO pipeline_state (
                        company_id, stage, status, started_at, finished_at, error, detail
                    )
                    VALUES (
                        %s, %s, %s,
                        CASE WHEN %s THEN NOW() ELSE NULL END,
                        CASE WHEN %s THEN NOW() ELSE NULL END,
                        %s, %s::jsonb
                    )
                    ON CONFLICT (company_id, stage) DO UPDATE SET
                        status = EXCLUDED.status,
                        started_at = CASE WHEN %s THEN NOW() ELSE pipeline_state.started_at END,
                        finished_at = CASE WHEN %s THEN NOW() ELSE NULL END,
                        error = EXCLUDED.error,
                        detail = EXCLUDED.detail;
                    """,
                    (company_id, stage, status, started, finished, error, detail_json, started, finished),
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    def open_run(self, total: int) -> int:
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO pipeline_runs (started_at, status, total)
                    VALUES (NOW(), 'running', %s)
                    RETURNING id;
                    """,
                    (total,),
                )
                run_id = int(cur.fetchone()[0])
            self.conn.commit()
            return run_id
        except Exception:
            self.conn.rollback()
            raise

    def close_run(self, run_id: int, status: str, summary: dict[str, Any]) -> None:
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE pipeline_runs
                    SET finished_at = NOW(),
                        status = %s,
                        summary = %s::jsonb
                    WHERE id = %s;
                    """,
                    (status, json.dumps(summary, ensure_ascii=False), run_id),
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    def pop_video_row(self, company_name: str) -> dict[str, Any] | None:
        try:
            with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    DELETE FROM videos
                    WHERE company_name = %s
                    RETURNING company_name, file_path, video_url, created_at, updated_at;
                    """,
                    (company_name,),
                )
                row = cur.fetchone()
            self.conn.commit()
            return dict(row) if row is not None else None
        except Exception:
            self.conn.rollback()
            raise

    def restore_video_row(self, video_row: Mapping[str, Any]) -> None:
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO videos (company_name, file_path, video_url, created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (company_name) DO NOTHING;
                    """,
                    (
                        video_row["company_name"],
                        video_row["file_path"],
                        video_row["video_url"],
                        video_row["created_at"],
                        video_row["updated_at"],
                    ),
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    def close(self) -> None:
        if self.conn is not None and not self.conn.closed:
            self.conn.close()


def _tail_output(proc: subprocess.CompletedProcess[str] | subprocess.CalledProcessError) -> str:
    combined = ((proc.stderr or "") + "\n" + (proc.stdout or "")).strip()
    if not combined:
        return ""
    lines = combined.splitlines()
    return lines[-1][:300]


class EnrichAdapter:
    def __init__(self, db_factory: Callable[[], Any], script_dir: Path = BASE_DIR) -> None:
        self._db_factory = db_factory
        self._script = str(script_dir / "enrich_companies.py")

    def run(self, company: Mapping[str, Any]) -> StageResult:
        name = str(company["company_name"])
        cid = int(company["id"])
        cmd = [sys.executable, self._script, "--company", name]
        proc_error: str | None = None
        try:
            subprocess.run(cmd, check=True, cwd=str(Path(self._script).parent), capture_output=True, text=True)
        except subprocess.CalledProcessError as exc:
            proc_error = f"enrich_companies.py exited {exc.returncode}: {_tail_output(exc)}"
        except Exception as exc:
            return StageResult("enrich", "failed", f"{type(exc).__name__}: {exc}", {"retryable": True})

        db = self._db_factory()
        row = db.backfill_address_from_raw_json(cid)
        if address_complete(row):
            return StageResult("enrich", "done", "address complete")
        status_code = row.get("status")
        if is_retryable_enrich_status(status_code):
            msg = proc_error or "transport/API error (status=4)"
            return StageResult("enrich", "failed", msg, {"retryable": True, "company_status": status_code})
        msg = proc_error or f"address incomplete (status={status_code})"
        return StageResult("enrich", "failed", msg, {"retryable": False, "company_status": status_code})


class RecordAdapter:
    def __init__(
        self,
        db_factory: Callable[[], Any],
        env_file: str,
        *,
        force_record: bool = False,
        script_dir: Path = BASE_DIR,
    ) -> None:
        self._db_factory = db_factory
        self._env_file = env_file
        self._force_record = force_record
        self._script = str(script_dir / "capture_address_video.py")

    def run(self, company: Mapping[str, Any]) -> StageResult:
        name = str(company["company_name"])
        cid = int(company["id"])
        db = self._db_factory()
        previous_video: dict[str, Any] | None = None
        if self._force_record and hasattr(db, "pop_video_row"):
            previous_video = db.pop_video_row(name)

        cmd = [sys.executable, self._script, "--company", name, "--env-file", self._env_file]
        proc_error: str | None = None
        try:
            subprocess.run(cmd, check=True, cwd=str(Path(self._script).parent), capture_output=True, text=True)
        except subprocess.CalledProcessError as exc:
            proc_error = f"capture_address_video.py exited {exc.returncode}: {_tail_output(exc)}"
        except Exception as exc:
            if previous_video is not None and hasattr(db, "restore_video_row"):
                db.restore_video_row(previous_video)
            return StageResult("record", "failed", f"{type(exc).__name__}: {exc}", {"retryable": False})

        row = db.fetch_company(cid)
        if has_video(row):
            return StageResult("record", "done", "video uploaded", {"video_url": row.get("video_url")})
        if previous_video is not None and hasattr(db, "restore_video_row"):
            db.restore_video_row(previous_video)
        return StageResult("record", "failed", proc_error or "video row missing after capture", {"retryable": False})


class LinkAdapter:
    def __init__(
        self,
        db_factory: Callable[[], Any],
        env_file: str,
        base_url: str,
        *,
        force_link: bool = False,
        script_dir: Path = BASE_DIR,
    ) -> None:
        self._db_factory = db_factory
        self._env_file = env_file
        self._base_url = base_url.rstrip("/")
        self._force_link = force_link
        self._script = str(script_dir / "make_video_links.py")

    def run(self, company: Mapping[str, Any]) -> StageResult:
        name = str(company["company_name"])
        cid = int(company["id"])
        cmd = [
            sys.executable,
            self._script,
            "--company",
            name,
            "--base-url",
            self._base_url,
            "--env-file",
            self._env_file,
        ]
        if self._force_link:
            cmd.append("--force")

        proc_error: str | None = None
        try:
            subprocess.run(cmd, check=True, cwd=str(Path(self._script).parent), capture_output=True, text=True)
        except subprocess.CalledProcessError as exc:
            proc_error = f"make_video_links.py exited {exc.returncode}: {_tail_output(exc)}"
        except Exception as exc:
            return StageResult("link", "failed", f"{type(exc).__name__}: {exc}", {"retryable": False})

        db = self._db_factory()
        row = db.fetch_company(cid)
        token = _clean_text(row.get("link_token"))
        if token:
            watch_url = f"{self._base_url}/watch?id={token}"
            return StageResult("link", "done", "link generated", {"watch_url": watch_url})
        return StageResult("link", "failed", proc_error or "link_token missing after generation", {"retryable": False})


def _run_with_retries(
    adapter,
    company: Mapping[str, Any],
    *,
    retries: int,
    retry_backoff_s: float,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> StageResult:
    attempts = max(1, 1 + max(0, retries))
    last_result: StageResult | None = None
    for attempt in range(1, attempts + 1):
        try:
            result = adapter.run(company)
        except Exception as exc:
            result = StageResult("unknown", "failed", f"{type(exc).__name__}: {exc}", {"retryable": False})
        last_result = result
        if result.status != "failed":
            return result
        retryable = bool((result.detail or {}).get("retryable", False))
        if not retryable or attempt >= attempts:
            return result
        delay = retry_backoff_s * (2 ** (attempt - 1))
        if delay > 0:
            sleep_fn(delay)
    assert last_result is not None
    return last_result


def _watch_url(base_url: str, token: Any) -> str | None:
    cleaned = _clean_text(token)
    if not cleaned:
        return None
    return f"{base_url.rstrip('/')}/watch?id={cleaned}"


def _build_company_record(
    company: Mapping[str, Any],
    stage_outcomes: dict[str, str],
    *,
    base_url: str,
    error: str | None = None,
) -> dict[str, Any]:
    rec: dict[str, Any] = {
        "company_name": company["company_name"],
        "stages": {s: stage_outcomes[s] for s in STAGES if s in stage_outcomes},
    }
    video_url = _clean_text(company.get("video_url"))
    if video_url:
        rec["video_url"] = video_url
    watch = _watch_url(base_url, company.get("link_token"))
    if watch:
        rec["watch_url"] = watch
    if error:
        rec["error"] = error
    return rec


def run_pipeline(
    db,
    adapters: Mapping[str, Any],
    *,
    company: str | None = None,
    limit: int | None = None,
    selected_stages: tuple[str, ...] = STAGES,
    from_stage: str | None = None,
    force: bool = False,
    force_stages: tuple[str, ...] = (),
    retries: int = 1,
    retry_backoff_s: float = 2.0,
    stop_on_first: bool = False,
    workers: int = 1,
    dry_run: bool = False,
    base_url: str = "http://localhost:8000",
    output_path: str | Path = "pipeline_report.json",
    worker_db_factory: Callable[[], Any] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    if not dry_run:
        db.ensure_schema()

    candidates = db.select_candidates(company=company, limit=limit)
    state_map = db.load_states([int(c["id"]) for c in candidates])

    plans: dict[int, list[PlannedStage]] = {
        int(c["id"]): plan_stages(
            c,
            state_map.get(int(c["id"])),
            selected_stages=selected_stages,
            from_stage=from_stage,
            force=force,
            force_stages=force_stages,
        )
        for c in candidates
    }

    if dry_run:
        records: list[dict[str, Any]] = []
        for c in candidates:
            cid = int(c["id"])
            stage_outcomes: dict[str, str] = {}
            for step in plans[cid]:
                status_label = "planned" if step.action == "run" else "skipped"
                stage_outcomes[step.stage] = status_label
                log.info("[dry-run] [%s] %s -> %s (%s)", c["company_name"], step.stage, status_label, step.reason)
            records.append(_build_company_record(c, stage_outcomes, base_url=base_url))

        report = {
            "run_id": None,
            "status": "dry_run",
            "total": len(candidates),
            "summary": summarize_report(records),
            "companies": records,
        }
        out_path = Path(output_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        return report

    run_id = db.open_run(len(candidates))
    run_status = "completed"
    outcomes_by_id: dict[int, dict[str, str]] = {int(c["id"]): {} for c in candidates}
    errors_by_id: dict[int, str] = {}
    blocked_by_id: dict[int, str] = {}
    latest_rows: dict[int, dict[str, Any]] = {int(c["id"]): dict(c) for c in candidates}

    enrich_queue = [
        c for c in candidates
        if any(p.stage == "enrich" and p.action == "run" for p in plans[int(c["id"])])
    ]

    def _mark_blocked_downstream(c: Mapping[str, Any], remaining: list[PlannedStage], failed_stage: str) -> None:
        cid = int(c["id"])
        for rem in remaining:
            detail = {"reason": "blocked", "blocked_by": failed_stage}
            db.mark_stage(cid, rem.stage, "skipped", error=None, detail=detail, started=False, finished=True)
            outcomes_by_id[cid][rem.stage] = format_report_stage("skipped", detail)
            log.info("[%s] %s -> blocked (upstream=%s)", c["company_name"], rem.stage, failed_stage)

    def _execute_stage(target_db, c: Mapping[str, Any], stage: str) -> StageResult:
        cid = int(c["id"])
        target_db.mark_stage(cid, stage, "running", error=None, detail={}, started=True, finished=False)
        res = _run_with_retries(
            adapters[stage],
            c,
            retries=retries,
            retry_backoff_s=retry_backoff_s,
            sleep_fn=sleep_fn,
        )
        res_detail = dict(res.detail or {})
        target_db.mark_stage(
            cid,
            stage,
            res.status,
            error=res.message if res.status == "failed" else None,
            detail=res_detail,
            started=False,
            finished=True,
        )
        return res

    # Parallel enrich-only phase when --workers > 1
    enrich_parallel_done: set[int] = set()
    if workers > 1 and enrich_queue:
        def _worker_enrich(c: Mapping[str, Any]) -> tuple[int, StageResult, dict[str, Any]]:
            cid = int(c["id"])
            wdb = worker_db_factory() if worker_db_factory is not None else PipelineDB(psycopg2.connect(**get_db_config()))
            try:
                res = _execute_stage(wdb, c, "enrich")
                refreshed = wdb.fetch_company(cid)
                return cid, res, refreshed
            finally:
                if worker_db_factory is None:
                    wdb.close()

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(_worker_enrich, c): c for c in enrich_queue}
            for fut in as_completed(futures):
                c = futures[fut]
                cid = int(c["id"])
                enrich_parallel_done.add(cid)
                _, res, refreshed = fut.result()
                latest_rows[cid] = refreshed
                outcomes_by_id[cid]["enrich"] = format_report_stage(res.status, res.detail)
                log.info("[%s] enrich -> %s%s", c["company_name"], res.status, f" ({res.message})" if res.message else "")
                if res.status == "failed":
                    errors_by_id[cid] = res.message
                    blocked_by_id[cid] = "enrich"
                    remaining = [p for p in plans[cid] if p.stage != "enrich"]
                    _mark_blocked_downstream(c, remaining, "enrich")
                    if stop_on_first:
                        run_status = "aborted"
                        for pending in futures:
                            pending.cancel()
                        break

    # Per-company ordered execution (record and link are always strictly serial)
    if run_status != "aborted":
        for c in candidates:
            cid = int(c["id"])
            if cid in blocked_by_id:
                continue

            company_plan = plans[cid]
            for idx, step in enumerate(company_plan):
                if step.stage == "enrich" and cid in enrich_parallel_done:
                    continue

                if step.action == "skip":
                    if not step.reason.startswith("state="):
                        detail = {"reason": step.reason}
                        db.mark_stage(cid, step.stage, "skipped", error=None, detail=detail, started=False, finished=True)
                    else:
                        detail = {"reason": step.reason}
                    outcomes_by_id[cid][step.stage] = format_report_stage("skipped", detail)
                    log.info("[%s] %s -> skipped (%s)", c["company_name"], step.stage, step.reason)
                    continue

                res = _execute_stage(db, latest_rows[cid], step.stage)
                latest_rows[cid] = db.fetch_company(cid)
                outcomes_by_id[cid][step.stage] = format_report_stage(res.status, res.detail)
                log.info("[%s] %s -> %s%s", c["company_name"], step.stage, res.status, f" ({res.message})" if res.message else "")

                if res.status == "failed":
                    errors_by_id[cid] = res.message
                    blocked_by_id[cid] = step.stage
                    _mark_blocked_downstream(c, company_plan[idx + 1 :], step.stage)
                    if stop_on_first:
                        run_status = "aborted"
                    break

            if run_status == "aborted":
                break

    records = [
        _build_company_record(
            latest_rows[int(c["id"])],
            outcomes_by_id[int(c["id"])],
            base_url=base_url,
            error=errors_by_id.get(int(c["id"])),
        )
        for c in candidates
    ]
    summary = summarize_report(records)
    db.close_run(run_id, run_status, summary)

    report = {
        "run_id": run_id,
        "status": run_status,
        "total": len(candidates),
        "summary": summary,
        "companies": records,
    }
    out_path = Path(output_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--env-file", default=".env")
    pre_args, _ = pre.parse_known_args(argv)

    env_path = Path(pre_args.env_file)
    if not env_path.is_file() and pre_args.env_file == ".env":
        fallback = BASE_DIR / ".env"
        if fallback.is_file():
            env_path = fallback
    if env_path.is_file():
        load_dotenv(str(env_path))

    parser = argparse.ArgumentParser(
        description="Run the end-to-end enrich -> record -> link company video pipeline."
    )
    parser.add_argument("--env-file", default=str(env_path), help="Path to .env file.")
    parser.add_argument("--company", default=None, help="Process only this company_name.")
    parser.add_argument("--limit", type=int, default=None, help="Process at most N companies.")
    parser.add_argument(
        "--stages",
        default=os.environ.get("PIPELINE_STAGES", "enrich,record,link"),
        help="Comma-separated subset of stages (default: enrich,record,link).",
    )
    parser.add_argument(
        "--from-stage",
        default=os.environ.get("PIPELINE_FROM_STAGE") or None,
        help="Start from this stage (enrich, record, or link).",
    )
    parser.add_argument("--force", action="store_true", help="Force re-run all selected stages.")
    parser.add_argument(
        "--force-stage",
        action="append",
        default=[],
        help="Force re-run a specific stage (may be repeated or comma-separated).",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=_env_int("PIPELINE_RETRIES", 1),
        help="Retry count for transient failures (default: 1).",
    )
    parser.add_argument(
        "--stop-on-first",
        action="store_true",
        default=_env_bool("PIPELINE_STOP_ON_FIRST", False),
        help="Abort batch on first stage failure.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=_env_int("PIPELINE_WORKERS", 1),
        help="Parallel worker count for enrich stage only (record/link remain serial).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print execution plan without writing DB, calling DeepSeek, or launching browser.",
    )
    parser.add_argument(
        "--output",
        default=os.environ.get("PIPELINE_OUTPUT", "pipeline_report.json"),
        help="Output report JSON path.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    selected_stages = normalize_stage_list(args.stages)
    force_stages: list[str] = []
    for item in args.force_stage:
        force_stages.extend([p.strip().lower() for p in item.split(",") if p.strip()])

    base_url = os.environ.get("VIDEO_BASE_URL", "http://localhost:8000")
    workers = max(1, int(args.workers))
    force_record = args.force or ("record" in force_stages)
    force_link = args.force or ("link" in force_stages)

    db = PipelineDB(psycopg2.connect(**get_db_config()))
    adapters = {
        "enrich": EnrichAdapter(lambda: db),
        "record": RecordAdapter(lambda: db, args.env_file, force_record=force_record),
        "link": LinkAdapter(lambda: db, args.env_file, base_url, force_link=force_link),
    }

    # For parallel enrich, each worker creates its own psycopg2 connection inside EnrichAdapter
    if workers > 1:
        class _ThreadSafeEnrichAdapter:
            def run(self, company: Mapping[str, Any]) -> StageResult:
                conn = psycopg2.connect(**get_db_config())
                wdb = PipelineDB(conn)
                try:
                    return EnrichAdapter(lambda: wdb).run(company)
                finally:
                    wdb.close()

        adapters["enrich"] = _ThreadSafeEnrichAdapter()

    try:
        report = run_pipeline(
            db,
            adapters,
            company=args.company,
            limit=args.limit,
            selected_stages=selected_stages,
            from_stage=args.from_stage,
            force=args.force,
            force_stages=tuple(force_stages),
            retries=args.retries,
            stop_on_first=args.stop_on_first,
            workers=workers,
            dry_run=args.dry_run,
            base_url=base_url,
            output_path=args.output,
        )
    finally:
        db.close()

    print(json.dumps(report["summary"], indent=2))
    return 1 if report["status"] == "aborted" else 0


if __name__ == "__main__":
    raise SystemExit(main())

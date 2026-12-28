import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

import pipeline as pl
import run_pipeline as rp


class _FakeDB:
    def __init__(self, rows: list[dict], initial_states: dict | None = None):
        self.rows = {int(r["id"]): dict(r) for r in rows}
        self.states: dict[int, dict[str, dict]] = {}
        for cid, st in (initial_states or {}).items():
            self.states[int(cid)] = {k: dict(v) for k, v in st.items()}
        self.runs: dict[int, dict] = {}
        self._next_run_id = 1
        self.writes = 0
        self.ensured = False

    def ensure_schema(self):
        self.ensured = True
        self.writes += 1

    def select_candidates(self, *, company=None, limit=None):
        items = [dict(self.rows[k]) for k in sorted(self.rows)]
        if company:
            items = [r for r in items if r["company_name"] == company]
        if limit is not None:
            items = items[: max(0, limit)]
        return items

    def fetch_company(self, company_id: int):
        return dict(self.rows[int(company_id)])

    def load_states(self, company_ids: list[int]):
        return {
            cid: {st: dict(val) for st, val in self.states.get(cid, {}).items()}
            for cid in company_ids
            if cid in self.states
        }

    def mark_stage(self, company_id, stage, status, *, error=None, detail=None, started=False, finished=False):
        self.writes += 1
        self.states.setdefault(int(company_id), {})[stage] = {
            "company_id": int(company_id),
            "stage": stage,
            "status": status,
            "error": error,
            "detail": dict(detail or {}),
        }

    def open_run(self, total: int) -> int:
        self.writes += 1
        rid = self._next_run_id
        self._next_run_id += 1
        self.runs[rid] = {"id": rid, "status": "running", "total": total, "summary": None}
        return rid

    def close_run(self, run_id: int, status: str, summary: dict):
        self.writes += 1
        self.runs[run_id]["status"] = status
        self.runs[run_id]["summary"] = summary

    def close(self):
        return None


class _FakeAdapter:
    def __init__(self, handler):
        self._handler = handler
        self.calls: list[str] = []

    def run(self, company):
        self.calls.append(company["company_name"])
        return self._handler(company)


class TestPipelineStateMachineAndOrchestrator(unittest.TestCase):
    def test_gate_predicates_are_pure_and_accurate(self):
        incomplete = {"id": 1, "status": None, "postcode": "48155", "city": "", "street": "Main", "house_no": "1", "video_url": None, "link_token": None}
        self.assertTrue(pl.is_due("enrich", incomplete))
        self.assertTrue(pl.is_due("record", incomplete))
        self.assertFalse(pl.is_due("link", incomplete))

        complete_null_status = {**incomplete, "status": None, "city": "Münster"}
        self.assertFalse(pl.is_due("enrich", complete_null_status))
        self.assertTrue(pl.is_due("record", complete_null_status))

        complete_no_video = {**incomplete, "status": 0, "city": "Münster"}
        self.assertFalse(pl.is_due("enrich", complete_no_video))
        self.assertTrue(pl.is_due("record", complete_no_video))
        self.assertFalse(pl.is_due("link", complete_no_video))

        has_video_no_link = {**complete_no_video, "video_url": "http://localhost:8000/media/a.webm"}
        self.assertFalse(pl.is_due("record", has_video_no_link))
        self.assertTrue(pl.is_due("link", has_video_no_link))

        all_done = {**has_video_no_link, "link_token": "abc123"}
        self.assertFalse(pl.is_due("enrich", all_done))
        self.assertFalse(pl.is_due("record", all_done))
        self.assertFalse(pl.is_due("link", all_done))

        no_website = {**incomplete, "status": pl.STATUS_NO_WEBSITE}
        self.assertFalse(pl.is_due("enrich", no_website))
        self.assertFalse(pl.is_due("record", no_website))
        self.assertFalse(pl.is_due("link", no_website))

    def test_plan_stages_skips_terminal_states_and_honors_from_stage_and_force(self):
        row = {"id": 1, "status": 0, "postcode": "48155", "city": "Münster", "street": "Main", "house_no": "1", "video_url": None, "link_token": None}
        plan = pl.plan_stages(row)
        self.assertEqual([(p.stage, p.action) for p in plan], [("enrich", "skip"), ("record", "run"), ("link", "run")])

        states = {"enrich": {"status": "skipped"}, "record": {"status": "done"}, "link": {"status": "done"}}
        resumed = pl.plan_stages(row, states)
        self.assertTrue(all(p.action == "skip" for p in resumed))

        from_rec = pl.plan_stages(row, from_stage="record")
        self.assertEqual([p.stage for p in from_rec], ["record", "link"])

        forced_one = pl.plan_stages(row, states, force_stages=("link",))
        self.assertEqual([(p.stage, p.action) for p in forced_one], [("enrich", "skip"), ("record", "skip"), ("link", "run")])

    def test_dry_run_is_side_effect_free(self):
        db = _FakeDB([
            {"id": 1, "company_name": "Raw Co", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
            {"id": 2, "company_name": "Done Co", "status": 0, "postcode": "10115", "city": "Berlin", "street": "Torstr.", "house_no": "1", "video_url": "http://localhost:8000/media/2.webm", "link_token": "tok2"},
        ])
        enrich = _FakeAdapter(lambda c: pl.StageResult("enrich", "done"))
        record = _FakeAdapter(lambda c: pl.StageResult("record", "done"))
        link = _FakeAdapter(lambda c: pl.StageResult("link", "done"))

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "dry.json"
            report = rp.run_pipeline(db, {"enrich": enrich, "record": record, "link": link}, dry_run=True, output_path=out)
            self.assertTrue(out.is_file())

        self.assertEqual(report["status"], "dry_run")
        self.assertIsNone(report["run_id"])
        self.assertEqual(db.writes, 0)
        self.assertEqual(enrich.calls, [])
        self.assertEqual(record.calls, [])
        self.assertEqual(link.calls, [])

    def test_failure_isolation_blocked_downstream_and_resume(self):
        db = _FakeDB([
            {"id": 1, "company_name": "Broken GmbH", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
            {"id": 2, "company_name": "Good GmbH", "status": 0, "postcode": "48155", "city": "Münster", "street": "Am Mittelhafen", "house_no": "56", "video_url": None, "link_token": None},
        ])

        def do_enrich(c):
            return pl.StageResult("enrich", "failed", "no impressum", {"retryable": False, "company_status": 1})

        def do_record(c):
            db.rows[c["id"]]["video_url"] = f"http://localhost:8000/media/{c['id']}.webm"
            return pl.StageResult("record", "done")

        def do_link(c):
            db.rows[c["id"]]["link_token"] = f"tok-{c['id']}"
            return pl.StageResult("link", "done")

        enrich = _FakeAdapter(do_enrich)
        record = _FakeAdapter(do_record)
        link = _FakeAdapter(do_link)

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "report.json"
            r1 = rp.run_pipeline(db, {"enrich": enrich, "record": record, "link": link}, output_path=out, retry_backoff_s=0.0)
            saved = json.loads(out.read_text(encoding="utf-8"))

        self.assertEqual(r1["status"], "completed")
        self.assertEqual(r1["summary"]["enrich"], {"done": 0, "skipped": 1, "failed": 1, "blocked": 0})
        self.assertEqual(r1["summary"]["record"], {"done": 1, "skipped": 0, "failed": 0, "blocked": 1})
        self.assertEqual(r1["summary"]["link"], {"done": 1, "skipped": 0, "failed": 0, "blocked": 1})
        self.assertEqual(saved["summary"], db.runs[r1["run_id"]]["summary"])
        self.assertEqual(record.calls, ["Good GmbH"])
        self.assertEqual(link.calls, ["Good GmbH"])
        self.assertEqual(db.states[1]["record"]["detail"]["reason"], "blocked")

        # Re-run skips Good GmbH entirely (done/skipped are terminal)
        enrich2 = _FakeAdapter(do_enrich)
        record2 = _FakeAdapter(do_record)
        link2 = _FakeAdapter(do_link)
        with tempfile.TemporaryDirectory() as tmp:
            r2 = rp.run_pipeline(db, {"enrich": enrich2, "record": record2, "link": link2}, output_path=Path(tmp) / "r2.json", retry_backoff_s=0.0)
        self.assertEqual(enrich2.calls, ["Broken GmbH"])
        self.assertEqual(record2.calls, [])
        self.assertEqual(link2.calls, [])
        self.assertEqual(r2["companies"][1]["stages"], {"enrich": "skipped", "record": "skipped", "link": "skipped"})
        # Existing 'done' rows in pipeline_state must not be overwritten with 'skipped' on resume
        self.assertEqual(db.states[2]["record"]["status"], "done")
        self.assertEqual(db.states[2]["link"]["status"], "done")

    def test_retries_only_transient_failures(self):
        db = _FakeDB([
            {"id": 1, "company_name": "Flaky GmbH", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
            {"id": 2, "company_name": "Permanent GmbH", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
        ])
        attempts = {"Flaky GmbH": 0, "Permanent GmbH": 0}

        def flaky_or_perm(c):
            attempts[c["company_name"]] += 1
            if c["company_name"] == "Flaky GmbH":
                if attempts["Flaky GmbH"] < 2:
                    return pl.StageResult("enrich", "failed", "HTTP 500", {"retryable": True, "company_status": 4})
                db.rows[1].update({"status": 0, "postcode": "10115", "city": "Berlin", "street": "Main", "house_no": "1"})
                return pl.StageResult("enrich", "done")
            return pl.StageResult("enrich", "failed", "no link", {"retryable": False, "company_status": 1})

        enrich = _FakeAdapter(flaky_or_perm)
        record = _FakeAdapter(lambda c: pl.StageResult("record", "done"))
        link = _FakeAdapter(lambda c: pl.StageResult("link", "done"))

        with tempfile.TemporaryDirectory() as tmp:
            rp.run_pipeline(
                db,
                {"enrich": enrich, "record": record, "link": link},
                retries=2,
                retry_backoff_s=0.0,
                output_path=Path(tmp) / "rep.json",
            )
        self.assertEqual(attempts["Flaky GmbH"], 2)
        self.assertEqual(attempts["Permanent GmbH"], 1)

    def test_stop_on_first_aborts_batch(self):
        db = _FakeDB([
            {"id": 1, "company_name": "First Bad", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
            {"id": 2, "company_name": "Second Good", "status": 0, "postcode": "10115", "city": "Berlin", "street": "Main", "house_no": "1", "video_url": None, "link_token": None},
        ])
        enrich = _FakeAdapter(lambda c: pl.StageResult("enrich", "failed", "boom", {"retryable": False}))
        record = _FakeAdapter(lambda c: pl.StageResult("record", "done"))
        link = _FakeAdapter(lambda c: pl.StageResult("link", "done"))

        with tempfile.TemporaryDirectory() as tmp:
            rep = rp.run_pipeline(
                db,
                {"enrich": enrich, "record": record, "link": link},
                stop_on_first=True,
                output_path=Path(tmp) / "abort.json",
            )
        self.assertEqual(rep["status"], "aborted")
        self.assertEqual(record.calls, [])
        self.assertEqual(link.calls, [])

    def test_blocked_downstream_stages_unblock_when_upstream_recovers_on_next_run(self):
        db = _FakeDB([
            {"id": 1, "company_name": "Recovering GmbH", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
        ])
        run_num = {"n": 0}

        def do_enrich(c):
            run_num["n"] += 1
            if run_num["n"] == 1:
                return pl.StageResult("enrich", "failed", "temporary 503", {"retryable": True, "company_status": 4})
            db.rows[1].update({"status": 0, "postcode": "10115", "city": "Berlin", "street": "Torstr.", "house_no": "1"})
            return pl.StageResult("enrich", "done")

        def do_record(c):
            db.rows[1]["video_url"] = "http://localhost:8000/media/1.webm"
            return pl.StageResult("record", "done")

        def do_link(c):
            db.rows[1]["link_token"] = "tok-1"
            return pl.StageResult("link", "done")

        with tempfile.TemporaryDirectory() as tmp:
            r1 = rp.run_pipeline(
                db,
                {"enrich": _FakeAdapter(do_enrich), "record": _FakeAdapter(do_record), "link": _FakeAdapter(do_link)},
                retries=0,
                output_path=Path(tmp) / "r1.json",
            )
            self.assertEqual(r1["companies"][0]["stages"], {"enrich": "failed", "record": "blocked", "link": "blocked"})
            self.assertEqual(db.states[1]["record"]["detail"]["reason"], "blocked")

            # Next run: enrich succeeds -> previously blocked record and link MUST run
            rec_adapter = _FakeAdapter(do_record)
            link_adapter = _FakeAdapter(do_link)
            r2 = rp.run_pipeline(
                db,
                {"enrich": _FakeAdapter(do_enrich), "record": rec_adapter, "link": link_adapter},
                retries=0,
                output_path=Path(tmp) / "r2.json",
            )
        self.assertEqual(r2["companies"][0]["stages"], {"enrich": "done", "record": "done", "link": "done"})
        self.assertEqual(rec_adapter.calls, ["Recovering GmbH"])
        self.assertEqual(link_adapter.calls, ["Recovering GmbH"])

    def test_parallel_enrich_workers_keeps_record_and_link_serial(self):
        import threading

        db = _FakeDB([
            {"id": 1, "company_name": "Co A", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
            {"id": 2, "company_name": "Co B", "status": None, "postcode": None, "city": None, "street": None, "house_no": None, "video_url": None, "link_token": None},
        ])
        main_tid = threading.get_ident()
        record_threads: list[int] = []
        link_threads: list[int] = []

        def do_enrich(c):
            db.rows[c["id"]].update({"status": 0, "postcode": "10115", "city": "Berlin", "street": "Main", "house_no": "1"})
            return pl.StageResult("enrich", "done")

        def do_record(c):
            record_threads.append(threading.get_ident())
            db.rows[c["id"]]["video_url"] = f"http://localhost:8000/media/{c['id']}.webm"
            return pl.StageResult("record", "done")

        def do_link(c):
            link_threads.append(threading.get_ident())
            db.rows[c["id"]]["link_token"] = f"tok-{c['id']}"
            return pl.StageResult("link", "done")

        with tempfile.TemporaryDirectory() as tmp:
            rep = rp.run_pipeline(
                db,
                {"enrich": _FakeAdapter(do_enrich), "record": _FakeAdapter(do_record), "link": _FakeAdapter(do_link)},
                workers=2,
                worker_db_factory=lambda: db,
                output_path=Path(tmp) / "par.json",
            )
        self.assertEqual(rep["summary"]["enrich"]["done"], 2)
        self.assertEqual(rep["summary"]["record"]["done"], 2)
        self.assertEqual(rep["summary"]["link"]["done"], 2)
        self.assertEqual(record_threads, [main_tid, main_tid])
        self.assertEqual(link_threads, [main_tid, main_tid])


if __name__ == "__main__":
    unittest.main()

# End-to-End Company Video Pipeline Orchestrator

Single orchestrator (`run_pipeline.py`) that composes the existing Task 3, Task 5, and Task 6 tools into an idempotent, resumable, fault-tolerant state machine:

`enrich` (`enrich_companies.py`) → `record` (`capture_address_video.py`) → `link` (`make_video_links.py`)

Each stage is invoked via subprocess using `sys.executable` and `--company "<name>"`, and its outcome is verified by re-reading PostgreSQL rather than trusting subprocess exit codes.

## Setup

1. Copy `.env.example` to `.env` and fill in `DEEPSEEK_API_KEY` and a random `VIDEO_LINK_SECRET`:

```bash
cp .env.example .env
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

2. Install Python dependencies and Playwright Chromium:

```bash
pip install -r requirements.txt
python -m playwright install chromium
```

3. Extract the QWFV Chrome extension into `./extensions/qwfv-integration-chrome-extension-1.0.0/` (containing `manifest.json`).

4. Start PostgreSQL and the Apache + `mod_wsgi` + Flask backend:

```bash
docker compose up --build -d
curl -F "file=@companies.csv" http://127.0.0.1:8000/upload_companies
```

## Usage

Preview the exact per-company execution plan (read-only, no DB writes, no browser, no DeepSeek calls):

```bash
python run_pipeline.py --dry-run
```

Run the full pipeline:

```bash
python run_pipeline.py
```

Common flags (mirrored via `PIPELINE_*` env vars):

```bash
python run_pipeline.py --company "demo.mage-os.org"
python run_pipeline.py --limit 3
python run_pipeline.py --stages record,link
python run_pipeline.py --from-stage record
python run_pipeline.py --workers 3 --retries 2
python run_pipeline.py --force
python run_pipeline.py --force-stage link
python run_pipeline.py --stop-on-first
```

Notes:
- `--workers` parallelizes **only** the network/LLM-bound `enrich` stage (with one `psycopg2` connection per worker). `record` (headed Chromium + extension + screencast) and `link` always run serially.
- Retries (`--retries N`, default `1`) apply only to transient `enrich` failures (`companies.status = 4`). Deterministic outcomes (`1/2/3/5`) are not retried.
- `done` and `skipped` stages in `pipeline_state` are terminal and skipped on re-run unless `--force` or `--force-stage` is supplied.
- When an upstream stage fails for a company, downstream stages are marked `skipped` with `detail.reason = "blocked"` and reported under `blocked` (never counted as `failed`), while the rest of the batch continues.

## Report Format

Each run writes `pipeline_report.json` (and stores the same `summary` object in `pipeline_runs.summary`). A recorded sample output is included in [`sample_pipeline_report.json`](sample_pipeline_report.json).

- `done` — stage ran and DB verification confirmed the expected output.
- `skipped` — stage was not due or already terminal (`done`/`skipped`).
- `failed` — stage ran and failed DB verification (or raised/exited non-zero).
- `blocked` — stage was skipped because an upstream stage for that company failed.

## Tests

```bash
python -m unittest discover -s tests -v
# or
python -m pytest tests/ -v
```

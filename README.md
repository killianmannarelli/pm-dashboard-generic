# PM Dashboard (generic)

Single-page Vercel-hosted dashboard for any Scale AI project. Paste a 24-char hex `project_id` into the navbar; the layout renders pipeline state, contributor SSOT, reviewer quality, QC defects, throughput trends, cohort retention, and routing-based pass-rate KPIs against that project.

This is a **generic fork** of the Thoth-specific dashboard — `project_id` is supplied at runtime via query param, validated as a Mongo ObjectId before SQL interpolation, and pipeline layer shape is auto-detected from `PIPELINEV3HUMANNODES`.

## Setup

```bash
# Install deps (Flask only, plus stdlib)
pip install -r requirements.txt

# Set Redash API key (used to query Snowflake via Redash proxy)
export REDASH_KEY="rdsh-..."

# Local dev
python3 app.py
# → http://localhost:8767

# Deploy to Vercel
vercel --prod
```

The first time you load the page, paste a project_id into the navbar input and click **Load**. The id is cached in `localStorage` for next time.

## Endpoints

| Path | Cache | Returns |
|---|---|---|
| `/?project=<id>` | — | UI |
| `/project-info?project=<id>` | 1h | name + auto-detected layers |
| `/snapshot?project=<id>` | 60s | pipeline state + CB scorecard |
| `/trends?project=<id>` | 5m | 30d throughput / activations / pauses |
| `/stuck?project=<id>` | 90s | tasks pending ≥24h per layer |
| `/layer-flow?project=<id>` | 5m | daily layer-entry counts |
| `/layer-aht?project=<id>` | 10m | per-layer P50/P90 handle-time |
| `/qc?project=<id>` | 10m | QC defects (90d), per-CB PDR |
| `/funnel?project=<id>` | 10m | course pass → activated → trusted |
| `/cohort?project=<id>` | 10m | weekly activation cohort retention |
| `/wow?project=<id>` | 60s | week-over-week summary |
| `/ssot?project=<id>` | 2m | contributor single-source-of-truth |
| `/reporting?project=<id>` | 5m | routing-based pass/kick metrics |
| `/cb/<user_id>?project=<id>` | 60s | per-CB drill-down |

## Architecture

- **Frontend**: Tailwind via CDN, vanilla JS, single `pm.html` template (no build step). All API calls go through `api(path, opts)` which auto-appends `?project=<id>` from `localStorage`.
- **Backend**: Flask, deployed as a single Vercel serverless function. 13 endpoints, each cached per-`(name, project_id)` tuple.
- **Data**: Snowflake via Redash HTTP proxy (`run_query()` polls until job completes within Vercel's 60s ceiling).
- **Validation**: every project_id passes through `lib.validate_project_id()` regex (`^[a-f0-9]{24}$`) before f-string interpolation. SQL injection blocked at the boundary.

## Project-specific assumptions

- Layer model: `L-1, L0, L1, L10, L11, L12` (Scale's GenAI Ops standard pipeline). Auto-detected from `PIPELINEV3HUMANNODES.review_level` per project; tabs that hardcode layer constants will gracefully ignore non-existent layers.
- Bot exclusion: `583cf35b8b8b73054d4344e6` (Scale's automation account) is filtered out of CB metrics.
- "Reviewer quality" semantics: routing-based — a reviewer's forward move is counted as `passed` if the task reaches L12 with no intervening backward transition; `kicked` if any subsequent move was backward.

## License

Internal Scale AI tool. Not redistributable.

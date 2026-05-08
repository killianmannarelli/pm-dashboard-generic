"""Snowflake / Redash helper for the generic PM dashboard.

This dashboard is project-agnostic: project_id is supplied at runtime via
HTTP query param, validated as a 24-char hex Mongo ObjectId before being
interpolated into SQL. Layer shape (which review_levels exist) is auto-
detected per project from PIPELINEV3HUMANNODES.

Same auth pattern as the gold-checker app (Bearer key + browser-shaped UA so
Cloudflare's BIC doesn't 1010-block the proxy).
"""
from __future__ import annotations
import json, os, re, sys, time, urllib.request
from typing import Optional

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"
REDASH_BASE = "https://redash.scale.com"
BOT = "583cf35b8b8b73054d4344e6"  # Scale bot account, excluded from CB metrics

# 24-char lowercase hex Mongo ObjectId. Anything else is rejected before SQL interpolation.
_OBJECT_ID_RE = re.compile(r"^[a-f0-9]{24}$")


def validate_project_id(project_id: Optional[str]) -> str:
    """Raise if project_id isn't a 24-char hex string. Returns the normalized id."""
    if not project_id:
        raise ValueError("project_id is required")
    pid = project_id.strip().lower()
    if not _OBJECT_ID_RE.match(pid):
        raise ValueError(f"invalid project_id: {project_id!r} (must be 24-char hex ObjectId)")
    return pid


def _redash_req(method: str, path: str, key: str, body: Optional[dict] = None) -> dict:
    data = json.dumps(body).encode() if body else None
    r = urllib.request.Request(
        REDASH_BASE + path, data=data, method=method,
        headers={"Authorization": f"Key {key}",
                 "Content-Type": "application/json",
                 "User-Agent": UA})
    with urllib.request.urlopen(r, timeout=120) as resp:
        return json.loads(resp.read())


def fetch_saved_query_results(query_id: int, key: str) -> dict:
    """Read the latest cached results of a saved Redash query (instant, no job
    polling).
    """
    return _redash_req("GET", f"/api/queries/{query_id}/results.json", key)


def run_query(sql: str, key: str, ds_id: int = 30, timeout: int = 55) -> dict:
    """Run a Redash query, polling until done. ds_id 30 = _Snowflake (GenAI Ops).
    Stays under Vercel's 60s function ceiling — caller should fan-out to keep
    individual query latency well below 55s.
    """
    r = _redash_req("POST", "/api/query_results", key,
                    {"query": sql, "data_source_id": ds_id, "max_age": 0})
    if "query_result" in r:
        return r["query_result"]["data"]
    jid = r["job"]["id"]
    t0 = time.time()
    while time.time() - t0 < timeout:
        time.sleep(2)
        j = _redash_req("GET", f"/api/jobs/{jid}", key)["job"]
        if j["status"] == 3:
            return _redash_req("GET", f"/api/query_results/{j['query_result_id']}", key)["query_result"]["data"]
        if j["status"] == 4:
            raise RuntimeError(f"Redash job failed: {j.get('error')}")
    raise TimeoutError("Redash query timed out")


def fetch_project_info(project_id: str, key: str) -> dict:
    """Discover project metadata + pipeline layer shape. One round-trip.

    Returns:
        {
            "project_id": <id>,
            "name":       <project name from public.projects>,
            "customer":   <customer_company if config has it>,
            "layers":     [-1, 0, 1, 10, 12]  # sorted ascending review_level ints
        }
    """
    pid = validate_project_id(project_id)
    sql = f"""
    WITH layers AS (
        SELECT DISTINCT TRY_TO_NUMBER(hn.review_level::STRING) AS layer
        FROM PUBLIC.PIPELINEV3HUMANNODES hn
        WHERE hn.task IN (SELECT _id FROM public_raw.tasks WHERE project = '{pid}')
          AND hn.review_level IS NOT NULL
    ),
    proj AS (
        -- customer/group lookup omitted in v1 — schema varies across tenants;
        -- callers can add it back via VIEW.REVIEW_TASK_MOVEMENT_V3.CUSTOMER_COMPANY
        -- if they need it (joining on project_id).
        SELECT
            p._id::STRING               AS project_id,
            p.name                      AS name,
            ''::STRING                  AS customer
        FROM public.projects p
        WHERE p._id = '{pid}'
        LIMIT 1
    )
    SELECT 'layers' AS bucket, OBJECT_CONSTRUCT(*) AS payload FROM layers
    UNION ALL SELECT 'project', OBJECT_CONSTRUCT(*) FROM proj
    """
    data = run_query(sql, key)
    layers: list[int] = []
    project_meta: dict = {"project_id": pid, "name": "", "customer": ""}
    for r in data.get("rows", []):
        bucket = r.get("BUCKET")
        payload = r.get("PAYLOAD") or {}
        if isinstance(payload, str):
            payload = json.loads(payload)
        if bucket == "layers":
            lyr = payload.get("LAYER")
            if lyr is not None:
                layers.append(int(lyr))
        elif bucket == "project":
            project_meta = {
                "project_id": payload.get("PROJECT_ID") or pid,
                "name":       payload.get("NAME") or "",
                "customer":   payload.get("CUSTOMER") or "",
            }
    layers.sort()
    return {**project_meta, "layers": layers}

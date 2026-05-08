"""PM dashboard data layer — Snowflake queries + aggregation.

Six queries fan out in parallel:
  1. Pipeline state per layer
  2. Per-CB scorecard (tasks 7d/30d, last activity, tier from tags)
  3. Course completions (Thoth-related courses, per CB)
  4. Project assignment changes (last 7d, joined assignments + unassignments)
  5. Pause events (last 7d, grouped by minute since they happen in bulk)
  6. Activations (CBs whose first Thoth attempt was in the last 7d)

Then a tag-name lookup follow-up to resolve tier names.
The combined event feed is built client-side from #3, #4, #5, #6.
"""
from __future__ import annotations
import json, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

import lib

LAYERS = ["-1", "0", "1", "10", "11", "12"]


# --------- Queries ---------
def _sql_pipeline(pid: str) -> str:
    return f"""
SELECT
  hn.review_level::STRING        AS layer,
  hn.status                      AS hn_status,
  COUNT(*)                       AS n,
  MIN(hn.created_at)::STRING     AS oldest_created,
  MAX(hn.updated_at)::STRING     AS most_recent_updated
FROM PUBLIC.PIPELINEV3HUMANNODES hn
JOIN public_raw.tasks t ON t._id = hn.task
WHERE t.project = '{pid}'
  AND hn.status IN ('pending', 'paused', 'canceled', 'completed')
  AND hn.created_at >= DATEADD(day, -90, CURRENT_TIMESTAMP())
GROUP BY 1, 2
ORDER BY 1, 2
"""


# Per-CB scorecard — last 30d window so the table doesn't balloon.
# Joined to public.users for metadata; tags is a JSON array of ObjectId strings.
def _sql_cb_scorecard(pid: str) -> str:
    return f"""
WITH cb_stats AS (
  SELECT
    ta.attempted_by                   AS user_id,
    SUM(CASE WHEN ta.attempted_at >= DATEADD(day, -7, CURRENT_TIMESTAMP())
              THEN 1 ELSE 0 END)      AS tasks_7d,
    COUNT(*)                          AS tasks_30d,
    MAX(ta.attempted_at)              AS last_activity,
    MIN(ta.attempted_at)              AS first_in_window
  FROM public_raw.taskattempts ta
  WHERE ta.project = '{pid}'
    AND ta.attempted_by != '{lib.BOT}'
    AND ta.attempted_at >= DATEADD(day, -30, CURRENT_TIMESTAMP())
  GROUP BY 1
),
first_ever AS (
  SELECT
    ta.attempted_by                   AS user_id,
    MIN(ta.attempted_at)              AS activated_at
  FROM public_raw.taskattempts ta
  WHERE ta.project = '{pid}'
    AND ta.attempted_by != '{lib.BOT}'
  GROUP BY 1
)
SELECT
  s.user_id::STRING                   AS user_id,
  u.email                             AS email,
  u.country_code                      AS country,
  u.tags::STRING                      AS tags_json,
  u.chosen_project_layer::STRING      AS chosen_project,
  s.tasks_7d                          AS tasks_7d,
  s.tasks_30d                         AS tasks_30d,
  s.last_activity::STRING             AS last_activity,
  fe.activated_at::STRING             AS activated_at
FROM cb_stats s
LEFT JOIN public.users u  ON u._id = s.user_id
LEFT JOIN first_ever fe   ON fe.user_id = s.user_id
ORDER BY s.last_activity DESC
"""


# Course completions — Thoth/swarm-related courses only, per CB.
# Result: 1 row per (worker, course) — aggregated client-side into per-CB lists.
SQL_COURSES = """
SELECT
  cp.worker::STRING                  AS user_id,
  cv.name                            AS course_name,
  cp.status                          AS status,
  cp.completed::STRING               AS completed_at,
  cp.rating                          AS rating
FROM public.courseprogressv2 cp
LEFT JOIN public.coursev2 cv ON cv._id = cp.course
WHERE LOWER(COALESCE(cv.name, '')) LIKE '%thoth%'
   OR LOWER(COALESCE(cv.name, '')) LIKE '%swarm%'
   OR LOWER(COALESCE(cv.name, '')) LIKE '%multi-agent%'
   OR LOWER(COALESCE(cv.name, '')) LIKE '%mas-b%'
ORDER BY cp.completed DESC NULLS LAST
LIMIT 5000
"""


# Project-specific assignment / unassignment events.
# The raw log table records GLOBAL assignment-state changes — every project change
# emits a row whether or not it touches the target project. We need to compare
# consecutive rows per user to find moments where the project was ADDED to or
# REMOVED from `assigned_project_layers`. Anything else is a side change (e.g.
# a new 2nd project was added but the target project stayed) and is NOT a flip.
#
# Strategy: look back 180d to give LAG enough history, compute thoth_now/thoth_prev
# booleans, then surface only rows where the boolean flipped. Filter to the 14-day
# reporting window AFTER the LAG computation.
def _sql_project_changes(pid: str) -> str:
    return f"""
WITH ordered AS (
  SELECT
    ul._id::STRING                  AS log_id,
    ul.user_id::STRING              AS user_id,
    ul.start_time                   AS start_time,
    ul.end_time                     AS end_time,
    ul.assignment_type              AS assignment_type,
    ul.capacity_request_id          AS capacity_request_id,
    ul.assigned_by_user_id::STRING  AS assigned_by_id,
    ul.moved_away_by_user_id::STRING AS moved_away_by_id,
    ul.chosen_project_layer::STRING AS chosen_layer,
    CASE WHEN ul.assigned_project_layers::STRING ILIKE '%%"projectId":"{pid}"%%' THEN 1 ELSE 0 END AS thoth_now,
    LAG(CASE WHEN ul.assigned_project_layers::STRING ILIKE '%%"projectId":"{pid}"%%' THEN 1 ELSE 0 END)
      OVER (PARTITION BY ul.user_id ORDER BY ul.start_time)  AS thoth_prev,
    LAG(ul.start_time)
      OVER (PARTITION BY ul.user_id ORDER BY ul.start_time)  AS prev_start
  FROM public.userprojectassignmentslogentries ul
  WHERE ul.start_time >= DATEADD(day, -180, CURRENT_TIMESTAMP())
),
flips AS (
  SELECT *,
    CASE
      WHEN thoth_now = 1 AND (thoth_prev = 0 OR thoth_prev IS NULL) THEN 'ASSIGN'
      WHEN thoth_now = 0 AND thoth_prev = 1                          THEN 'UNASSIGN'
      ELSE NULL
    END AS event_kind
  FROM ordered
)
SELECT
  f.log_id,
  f.user_id,
  f.start_time::STRING        AS event_time,
  f.prev_start::STRING        AS prev_event_time,
  f.event_kind                AS event_kind,
  f.assignment_type           AS assignment_type,
  f.capacity_request_id       AS capacity_request_id,
  f.assigned_by_id            AS assigned_by_id,
  f.moved_away_by_id          AS moved_away_by_id,
  f.chosen_layer              AS chosen_layer,
  u.email                     AS email
FROM flips f
LEFT JOIN public.users u ON u._id = f.user_id
WHERE f.event_kind IS NOT NULL
  AND f.start_time >= DATEADD(day, -30, CURRENT_TIMESTAMP())
ORDER BY f.start_time DESC
LIMIT 500
"""


# Pause events — bulk-grouped by minute (pauses happen as batch operations).
def _sql_pause_events(pid: str) -> str:
    return f"""
SELECT
  DATE_TRUNC('minute', hn.updated_at)::STRING AS minute,
  COUNT(*)                                    AS n_paused,
  ARRAY_AGG(DISTINCT hn.review_level::STRING) AS layers
FROM PUBLIC.PIPELINEV3HUMANNODES hn
JOIN public_raw.tasks t ON t._id = hn.task
WHERE t.project = '{pid}'
  AND hn.status = 'paused'
  AND hn.updated_at >= DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY 1
HAVING COUNT(*) >= 2
ORDER BY 1 DESC
LIMIT 50
"""


# Contributor SSOT — modeled on Redash query 294052 ("P2P Contributor SSOT")
# Adapted for Thoth: drop QMS section (empty for this project), use project_id
# directly instead of permission_group filter, swap the tag classifier to use
# Thoth's known tag IDs.
def _sql_ssot(pid: str) -> str:
    return f"""
WITH active_l14d AS (
  SELECT DISTINCT attempted_by AS user_id
  FROM public_raw.taskattempts
  WHERE project = '{pid}'
    AND attempted_at > DATEADD(DAY, -14, CURRENT_TIMESTAMP())
    AND attempted_by != '{lib.BOT}'
),
base AS (
  SELECT
    u._id::STRING                           AS contributor_id,
    u.email                                 AS email,
    CONCAT(COALESCE(u.first_name,''), ' ', COALESCE(u.last_name,'')) AS name,
    u.country_code                          AS country,
    u.scale_discourse_id                    AS discourse_id,
    p.name                                  AS direct_assigned_project,
    pp.name                                 AS chosen_project,
    CASE
      WHEN u.tags ILIKE '%69e0748d6a83dba51d695d5f%' THEN 'super_attempter'
      WHEN u.tags ILIKE '%69bf20f3976fbc0b364abef7%' THEN 'thoth_required'
      WHEN u.tags ILIKE '%69e0747a053d666e6b8adec8%' THEN 'throttle_good'
      WHEN u.tags ILIKE '%69e0746795a5605e9a08d9e5%' THEN 'throttle_regular'
      WHEN u.tags ILIKE '%69e07424510adeec96e512d6%' THEN 'throttle_new'
      WHEN u.tags ILIKE '%69e074c941b69f9da65edce9%' THEN 'thoth_onboarded'
      WHEN u.tags ILIKE '%69eac0f8978a85746cdab06f%' THEN 'thoth_onboarding_failed'
      WHEN u.tags ILIKE '%69eac11939a2a08299a6c890%' THEN 'thoth_rebirth_failed'
      WHEN u.tags ILIKE '%69e06f5b93daca2b62d29bf0%' THEN 'thoth_bad_quality'
      WHEN u.tags ILIKE '%69e06f1f1d0e73fe1d8845ff%' THEN 'thoth_trusted'
      WHEN u.tags ILIKE '%69f0292f06051da92ad89591%' THEN 'thoth_last_toucher'
      WHEN u.tags ILIKE '%69ebfcd4810e10ba72fc69c2%' THEN 'thoth_reactivation_0424'
      ELSE 'thoth_active'  -- in active_l14d set but no specific Thoth status tag matched
    END                                     AS tag,
    CASE WHEN u.tags ILIKE '%69e06f40c96daf85a7197aa0%' THEN 'reviewer' ELSE NULL END AS is_reviewer,
    CASE
      WHEN u.tags ILIKE '%69e81b117dbd608208c0d010%' THEN 'A'
      WHEN u.tags ILIKE '%69e81b238378f26a5316e1c3%' THEN 'B'
      WHEN u.tags ILIKE '%69e81b308378f26a5316e1fa%' THEN 'C'
      WHEN u.tags ILIKE '%69e81b40e3eb195e7f4dd202%' THEN 'D'
      ELSE NULL
    END                                     AS squad
  FROM public.users u
  LEFT JOIN public.projects  p  ON u.assigned_project_layers[0]:projectId::STRING = p._id
  LEFT JOIN public.projects  pp ON u.chosen_project_layer:projectId::STRING = pp._id
  WHERE u._id IN (SELECT user_id FROM active_l14d)
),
tp_base AS (
  SELECT
    attempted_by AS user_id,
    CONVERT_TIMEZONE('UTC','America/Los_Angeles', attempted_at::TIMESTAMP_NTZ)::DATE AS day
  FROM public_raw.taskattempts
  WHERE project = '{pid}'
    AND attempted_by != '{lib.BOT}'
    AND CONVERT_TIMEZONE('UTC','America/Los_Angeles', attempted_at::TIMESTAMP_NTZ)
        > DATEADD('day', -7, CONVERT_TIMEZONE('America/Los_Angeles', CURRENT_TIMESTAMP()))
),
latest_attempt AS (
  SELECT
    ta.attempted_by AS user_id,
    ta._id::STRING  AS attempt_id,
    ta.task::STRING AS task_mongo,
    ta.attempted_at::STRING AS attempted_at,
    ROW_NUMBER() OVER (PARTITION BY ta.attempted_by ORDER BY ta.attempted_at DESC) AS rn
  FROM public_raw.taskattempts ta
  WHERE ta.project = '{pid}'
    AND ta.attempted_by != '{lib.BOT}'
    AND ta.attempted_by IN (SELECT user_id FROM active_l14d)
),
tz AS (SELECT TO_DATE(CONVERT_TIMEZONE('America/Los_Angeles', CURRENT_TIMESTAMP())) AS la_today),
tp AS (
  SELECT
    b.user_id                                                  AS user_id,
    COUNT(*)                                                   AS tp_l7d,
    COUNT_IF(b.day = DATEADD('day', -6, t.la_today))           AS tp_d6,
    COUNT_IF(b.day = DATEADD('day', -5, t.la_today))           AS tp_d5,
    COUNT_IF(b.day = DATEADD('day', -4, t.la_today))           AS tp_d4,
    COUNT_IF(b.day = DATEADD('day', -3, t.la_today))           AS tp_d3,
    COUNT_IF(b.day = DATEADD('day', -2, t.la_today))           AS tp_d2,
    COUNT_IF(b.day = DATEADD('day', -1, t.la_today))           AS tp_d1,
    COUNT_IF(b.day = t.la_today)                               AS tp_d0,
    ROUND(COUNT(*) / 7.0, 2)                                   AS avg_tp,
    ROUND(
      (
        IFF(COUNT_IF(b.day = DATEADD('day', -6, t.la_today)) > 0, 1, 0) +
        IFF(COUNT_IF(b.day = DATEADD('day', -5, t.la_today)) > 0, 1, 0) +
        IFF(COUNT_IF(b.day = DATEADD('day', -4, t.la_today)) > 0, 1, 0) +
        IFF(COUNT_IF(b.day = DATEADD('day', -3, t.la_today)) > 0, 1, 0) +
        IFF(COUNT_IF(b.day = DATEADD('day', -2, t.la_today)) > 0, 1, 0) +
        IFF(COUNT_IF(b.day = DATEADD('day', -1, t.la_today)) > 0, 1, 0) +
        IFF(COUNT_IF(b.day = t.la_today) > 0, 1, 0)
      ) / 7.0, 2
    )                                                          AS active_rate
  FROM tp_base b CROSS JOIN tz t
  GROUP BY 1
)
SELECT
  a.contributor_id, a.email, a.name, a.country, a.discourse_id,
  a.direct_assigned_project, a.chosen_project,
  a.tag, a.is_reviewer, a.squad,
  NULL AS qc_n, NULL AS qc_pdr, NULL AS last_3_pdr,
  f.tp_l7d, f.tp_d0, f.tp_d1, f.tp_d2, f.tp_d3, f.tp_d4, f.tp_d5, f.tp_d6,
  f.avg_tp, f.active_rate,
  la.attempt_id           AS latest_attempt_id,
  la.task_mongo           AS latest_task_mongo,
  la.attempted_at         AS latest_attempted_at
FROM base a
LEFT JOIN tp                              f  ON f.user_id  = a.contributor_id
LEFT JOIN latest_attempt la ON la.user_id = a.contributor_id AND la.rn = 1
ORDER BY f.tp_l7d DESC NULLS LAST, a.email
"""


# Activations — CBs whose first-ever attempt on the project was in the last 14d.
def _sql_activations(pid: str) -> str:
    return f"""
WITH first_attempts AS (
  SELECT
    attempted_by AS user_id,
    MIN(attempted_at) AS first_at
  FROM public_raw.taskattempts
  WHERE project = '{pid}'
    AND attempted_by != '{lib.BOT}'
  GROUP BY 1
)
SELECT
  fa.user_id::STRING                 AS user_id,
  fa.first_at::STRING                AS activated_at,
  u.email                            AS email,
  u.country_code                     AS country
FROM first_attempts fa
LEFT JOIN public.users u ON u._id = fa.user_id
WHERE fa.first_at >= DATEADD(day, -30, CURRENT_TIMESTAMP())
ORDER BY fa.first_at DESC
"""


# Reviewers — perm + activity per layer (L0/L10/L12)
# Uses TASKPERMISSIONENTRIES.permissioned_review_levels as source-of-truth for perm,
# and joins via hn.attempt = ta._id (NOT hn.task = ta.task) so review_level filters
# match the specific attempt-to-node, not every layer of the task.
# Thoth project_id = 69bee012be45f06904292c9a, permission_group = 69bee012be45f06904292c93.
def _sql_reviewers(pid: str) -> str:
    return f"""
WITH perms AS (
  SELECT
    pe.worker::STRING                                                       AS user_id,
    pe.permissioned_review_levels::STRING                                   AS levels_raw,
    ARRAY_CONTAINS(0::VARIANT,  pe.permissioned_review_levels)              AS permed_l0,
    ARRAY_CONTAINS(10::VARIANT, pe.permissioned_review_levels)              AS permed_l10,
    ARRAY_CONTAINS(12::VARIANT, pe.permissioned_review_levels)              AS permed_l12,
    ARRAY_CONTAINS(-1::VARIANT, pe.permissioned_review_levels)              AS permed_attempt,
    COALESCE(pe.disabled,  FALSE)                                           AS disabled,
    COALESCE(pe.suspended, FALSE)                                           AS suspended,
    pe.can_review                                                            AS can_review,
    pe.can_attempt                                                           AS can_attempt,
    pe.last_active::STRING                                                  AS perm_last_active,
    pe.passed_task_gate                                                      AS passed_gate
  FROM PUBLIC.TASKPERMISSIONENTRIES pe
  WHERE pe.permission_group = '69bee012be45f06904292c93'  -- Thoth permission group
),
acts AS (
  SELECT
    ta.attempted_by::STRING                                                  AS user_id,
    hn.review_level                                                          AS lvl,
    COUNT(DISTINCT ta._id)                                                   AS n_total,
    COUNT(DISTINCT CASE WHEN ta.attempted_at >= DATEADD(day,-30,CURRENT_DATE) THEN ta._id END) AS n_30d,
    COUNT(DISTINCT CASE WHEN ta.attempted_at >= DATEADD(day, -7,CURRENT_DATE) THEN ta._id END) AS n_7d,
    MAX(ta.attempted_at)::STRING                                             AS last_at
  FROM public_raw.taskattempts ta
  JOIN PUBLIC.PIPELINEV3HUMANNODES hn ON hn.attempt = ta._id
  WHERE ta.project = '{pid}'
    AND hn.review_level IN (-1, 0, 10, 12)
  GROUP BY 1, 2
),
acts_pivot AS (
  SELECT
    user_id,
    SUM(CASE WHEN lvl = -1 THEN n_total ELSE 0 END) AS attempt_total,
    SUM(CASE WHEN lvl = -1 THEN n_30d   ELSE 0 END) AS attempt_30d,
    SUM(CASE WHEN lvl = -1 THEN n_7d    ELSE 0 END) AS attempt_7d,
    MAX(CASE WHEN lvl = -1 THEN last_at ELSE NULL END) AS attempt_last,
    SUM(CASE WHEN lvl = 0  THEN n_total ELSE 0 END) AS l0_total,
    SUM(CASE WHEN lvl = 0  THEN n_30d   ELSE 0 END) AS l0_30d,
    SUM(CASE WHEN lvl = 0  THEN n_7d    ELSE 0 END) AS l0_7d,
    MAX(CASE WHEN lvl = 0  THEN last_at ELSE NULL END) AS l0_last,
    SUM(CASE WHEN lvl = 10 THEN n_total ELSE 0 END) AS l10_total,
    SUM(CASE WHEN lvl = 10 THEN n_30d   ELSE 0 END) AS l10_30d,
    SUM(CASE WHEN lvl = 10 THEN n_7d    ELSE 0 END) AS l10_7d,
    MAX(CASE WHEN lvl = 10 THEN last_at ELSE NULL END) AS l10_last,
    SUM(CASE WHEN lvl = 12 THEN n_total ELSE 0 END) AS l12_total,
    SUM(CASE WHEN lvl = 12 THEN n_30d   ELSE 0 END) AS l12_30d,
    SUM(CASE WHEN lvl = 12 THEN n_7d    ELSE 0 END) AS l12_7d,
    MAX(CASE WHEN lvl = 12 THEN last_at ELSE NULL END) AS l12_last
  FROM acts
  GROUP BY 1
),
combined AS (
  SELECT user_id FROM perms
  UNION
  SELECT user_id FROM acts_pivot WHERE user_id IS NOT NULL
)
SELECT
  c.user_id::STRING                  AS user_id,
  u.email                            AS email,
  u.country_code                     AS country,
  u.worker_status                    AS worker_status,
  -- perm
  COALESCE(p.permed_l0,  FALSE)      AS permed_l0,
  COALESCE(p.permed_l10, FALSE)      AS permed_l10,
  COALESCE(p.permed_l12, FALSE)      AS permed_l12,
  COALESCE(p.permed_attempt, FALSE)  AS permed_attempt,
  COALESCE(p.disabled,  FALSE)       AS disabled,
  COALESCE(p.suspended, FALSE)       AS suspended,
  COALESCE(p.can_review, FALSE)      AS can_review,
  p.perm_last_active                 AS perm_last_active,
  p.passed_gate                      AS passed_gate,
  p.levels_raw                       AS levels_raw,
  -- activity per layer
  COALESCE(a.attempt_total, 0)       AS attempt_total,
  COALESCE(a.attempt_30d,   0)       AS attempt_30d,
  COALESCE(a.attempt_7d,    0)       AS attempt_7d,
  a.attempt_last                     AS attempt_last,
  COALESCE(a.l0_total,  0)           AS l0_total,
  COALESCE(a.l0_30d,    0)           AS l0_30d,
  COALESCE(a.l0_7d,     0)           AS l0_7d,
  a.l0_last                          AS l0_last,
  COALESCE(a.l10_total, 0)           AS l10_total,
  COALESCE(a.l10_30d,   0)           AS l10_30d,
  COALESCE(a.l10_7d,    0)           AS l10_7d,
  a.l10_last                         AS l10_last,
  COALESCE(a.l12_total, 0)           AS l12_total,
  COALESCE(a.l12_30d,   0)           AS l12_30d,
  COALESCE(a.l12_7d,    0)           AS l12_7d,
  a.l12_last                         AS l12_last
FROM combined c
LEFT JOIN perms       p ON p.user_id = c.user_id
LEFT JOIN acts_pivot  a ON a.user_id = c.user_id
LEFT JOIN public.users u ON u._id   = c.user_id
"""


# --------- Helpers ---------
def _parse_iso_to_epoch(s: str | None) -> float | None:
    if not s: return None
    # Snowflake returns "2026-05-06 09:36:38.323 Z" or similar — normalize
    s = s.strip().rstrip("Z").rstrip()
    # Truncate fractional seconds beyond microseconds (Python's fromisoformat doesn't take ms+Z gracefully)
    if "." in s:
        head, _, tail = s.rpartition(".")
        # tail might have trailing tz spaces or chars
        tail = "".join(c for c in tail if c.isdigit())[:6]
        s = f"{head}.{tail}" if tail else head
    s = s.replace(" ", "T")
    try:
        from datetime import datetime, timezone
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def _hours_since(s: str | None) -> float | None:
    e = _parse_iso_to_epoch(s)
    return None if e is None else max(0.0, (time.time() - e) / 3600)


def _cb_short(email: str | None) -> str:
    """Stable cb_<sha6> tag for privacy-safe display in shared artifacts.
    Email is still surfaced in the table — this is the shorthand.
    """
    import hashlib
    if not email: return "cb_unknown"
    h = hashlib.sha256(email.lower().encode()).hexdigest()[:6]
    return f"cb_{h}"


def _pick_tier_tag(tag_names: list[str]) -> str:
    """From a CB's resolved tag names, pick the most tier-like display string."""
    if not tag_names: return ""
    # Prioritize exact tier matches
    for n in tag_names:
        nl = n.lower()
        if nl.startswith("tier") and any(c.isdigit() for c in nl):
            return n
    for n in tag_names:
        nl = n.lower()
        if "tier" in nl and "rate" not in nl:
            return n
    for n in tag_names:
        if "tier" in n.lower():
            return n
    return ""


# --------- Public API ---------
GQA_QUERY_ID = 306124  # "MAS-B GQA cached (PM dashboard)" — Redash auto-refreshes hourly


# ── Trends (30-day daily time-series, lazy endpoint) ────────────────────
def _sql_trends_throughput(pid: str) -> str:
    return f"""
SELECT
  CONVERT_TIMEZONE('UTC','America/Los_Angeles', attempted_at::TIMESTAMP_NTZ)::DATE::STRING AS day,
  COUNT(*)                                                                                AS n,
  COUNT(DISTINCT attempted_by)                                                            AS n_cbs
FROM public_raw.taskattempts
WHERE project = '{pid}'
  AND attempted_by != '{lib.BOT}'
  AND attempted_at >= DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY 1
ORDER BY 1
"""

def _sql_trends_activations(pid: str) -> str:
    return f"""
WITH first_attempts AS (
  SELECT attempted_by, MIN(attempted_at) AS first_at
  FROM public_raw.taskattempts
  WHERE project = '{pid}' AND attempted_by != '{lib.BOT}'
  GROUP BY 1
)
SELECT first_at::DATE::STRING AS day, COUNT(*) AS n
FROM first_attempts
WHERE first_at >= DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY 1
"""

def _sql_trends_pauses(pid: str) -> str:
    return f"""
SELECT
  hn.updated_at::DATE::STRING AS day,
  COUNT(*)                    AS n
FROM PUBLIC.PIPELINEV3HUMANNODES hn
JOIN public_raw.tasks t ON t._id = hn.task
WHERE t.project = '{pid}'
  AND hn.status = 'paused'
  AND hn.updated_at >= DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY 1
"""


def fetch_trends(project_id: str, key: str) -> dict[str, Any]:
    """Daily 30-day time-series. Three parallel Snowflake queries, ~4-6s total cold.

    Args:
        project_id: 24-char hex Mongo ObjectId, validated before SQL interpolation.
        key:        Redash API key.
    """
    pid = lib.validate_project_id(project_id)
    started = time.time()
    with ThreadPoolExecutor(max_workers=3) as pool:
        f_tp = pool.submit(lib.run_query, _sql_trends_throughput(pid), key)
        f_ac = pool.submit(lib.run_query, _sql_trends_activations(pid), key)
        f_pa = pool.submit(lib.run_query, _sql_trends_pauses(pid), key)
        tp = f_tp.result(); ac = f_ac.result(); pa = f_pa.result()

    def to_series(rows, key_n="N", key_extra=None):
        return [
            {
                "day": r.get("DAY"),
                "n":   int(r.get(key_n) or 0),
                **({key_extra: int(r.get(key_extra.upper()) or 0)} if key_extra else {}),
            }
            for r in rows
        ]
    return {
        "as_of":      time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "throughput": to_series(tp["rows"], key_extra="n_cbs"),
        "activations": to_series(ac["rows"]),
        "pauses":     to_series(pa["rows"]),
    }


# ── Standup brief (Ops PM council #1) ─────────────────────────────────────
# Plain Markdown + Slack-flavored (no MD bold) text built from already-cached
# /snapshot + /trends. No new Snowflake hit. CB privacy invariant: cb_<sha6>
# tags only, never raw email.
def build_standup_brief(snap: dict, trends: dict) -> tuple[str, str]:
    pipeline = snap.get("pipeline", {}) or {}
    cbs = snap.get("cbs", []) or []
    events = snap.get("events", []) or []
    layer_order = ["-1", "0", "1", "10", "11", "12"]

    def _is_recent_iso(ts: str, days: int) -> bool:
        if not ts:
            return False
        try:
            ep = _parse_iso_to_epoch(ts)
            return ep is not None and (time.time() - ep) <= days * 86400
        except Exception:
            return False

    total_pending = sum(int(pipeline.get(L, {}).get("pending") or 0) for L in layer_order)
    oldest_h = max((float(pipeline.get(L, {}).get("oldest_pending_hours") or 0) for L in layer_order), default=0)
    active_cbs_7d = sum(1 for c in cbs if (c.get("tasks_7d") or 0) > 0)
    activations_7d = sum(1 for e in events if e.get("kind") == "activation" and _is_recent_iso(e.get("ts"), 7))
    assigns_7d = sum(1 for e in events if e.get("kind") == "project_assigned" and _is_recent_iso(e.get("ts"), 7))
    unassigns_7d = sum(1 for e in events if e.get("kind") == "project_unassigned" and _is_recent_iso(e.get("ts"), 7))
    net_moves = assigns_7d - unassigns_7d

    # Yesterday vs prior comparison from trends.throughput (last entry = today, [-2] = yesterday)
    tp_series = trends.get("throughput", []) or []
    yday = tp_series[-2] if len(tp_series) >= 2 else None
    prior = tp_series[-3] if len(tp_series) >= 3 else None
    yday_n = int(yday.get("n") or 0) if yday else 0
    prior_n = int(prior.get("n") or 0) if prior else 0
    delta_n = yday_n - prior_n
    delta_str = f"{'+' if delta_n >= 0 else ''}{delta_n} vs prior"

    # Top 3 most-aged pending humannodes (per-layer oldest)
    aged = []
    for L in layer_order:
        h = float(pipeline.get(L, {}).get("oldest_pending_hours") or 0)
        if h > 12:
            aged.append((L, h))
    aged.sort(key=lambda x: -x[1])

    def _fmt_h(h: float) -> str:
        if h < 1:   return f"{int(h * 60)}m"
        if h < 48:  return f"{int(round(h))}h"
        return f"{h/24:.1f}d"

    top_aged_lines = [f"L{L} oldest pending: {_fmt_h(h)}" for L, h in aged[:3]] or ["pipeline clean"]

    md = "\n".join([
        "## MAS-B Daily — " + time.strftime("%Y-%m-%d", time.gmtime()),
        f"- **Throughput yesterday:** {yday_n} tasks ({delta_str})",
        f"- **Pipeline depth:** {total_pending} pending across all layers · oldest {_fmt_h(oldest_h)}",
        f"- **Active CBs (7d):** {active_cbs_7d} of {len(cbs)} total",
        f"- **CB churn (7d):** +{assigns_7d} assigned · -{unassigns_7d} unassigned ({'+' if net_moves >= 0 else ''}{net_moves} net) · {activations_7d} activations",
        "- **Top items:** " + " · ".join(top_aged_lines),
    ])

    slack = " · ".join([
        f":bar_chart: MAS-B {time.strftime('%Y-%m-%d', time.gmtime())}",
        f"throughput {yday_n} ({delta_str})",
        f"depth {total_pending} (oldest {_fmt_h(oldest_h)})",
        f"active 7d: {active_cbs_7d}/{len(cbs)}",
        f"churn 7d: +{assigns_7d}/-{unassigns_7d} (net {'+' if net_moves >= 0 else ''}{net_moves})",
        f"top: {top_aged_lines[0]}",
    ])
    return md, slack


# ── Stuck humannode triage queue (Ops PM #2) ─────────────────────────────
# Individual stuck humannodes (pending >24h) joined to last attempter.
# Each row supports the FDE-escalation workflow: task_id + layer + age +
# CB tag (sha6, never raw email — privacy invariant).
def _sql_stuck(pid: str) -> str:
    return f"""
WITH latest_attempt AS (
    SELECT
        ta.task                                                AS task,
        ta.attempted_by                                        AS user_id,
        ta.review_status                                       AS review_status,
        ta.attempted_at                                        AS attempted_at,
        ROW_NUMBER() OVER (PARTITION BY ta.task ORDER BY ta.attempted_at DESC) AS rn
    FROM public_raw.taskattempts ta
    WHERE ta.project = '{pid}'
      AND ta.attempted_by != '{lib.BOT}'
)
SELECT
    hn.task::STRING                                           AS task_id,
    hn.review_level                                           AS layer,
    hn.status                                                 AS hn_status,
    hn.created_at::STRING                                     AS hn_created,
    DATEDIFF('hour', hn.created_at, CURRENT_TIMESTAMP)        AS age_hours,
    la.user_id::STRING                                        AS attempter_user_id,
    u.email                                                   AS attempter_email,
    u.country_code                                            AS attempter_country,
    la.review_status                                          AS last_review_status,
    la.attempted_at::STRING                                   AS last_attempted_at
FROM PUBLIC.PIPELINEV3HUMANNODES hn
LEFT JOIN latest_attempt la ON la.task = hn.task AND la.rn = 1
LEFT JOIN public.users u    ON u._id = la.user_id
WHERE LOWER(hn.status) IN ('pending')
  AND DATEDIFF('hour', hn.created_at, CURRENT_TIMESTAMP) >= 24
  AND hn.task IN (
      SELECT _id FROM public_raw.tasks WHERE project = '{pid}'
  )
ORDER BY age_hours DESC
LIMIT 200
"""


def fetch_stuck(project_id: str, key: str) -> dict[str, Any]:
    """Stuck humannodes (pending >=24h) for FDE-escalation triage. Requires project_id."""
    pid = lib.validate_project_id(project_id)
    started = time.time()
    data = lib.run_query(_sql_stuck(pid), key)
    rows = []
    for r in data["rows"]:
        email = r.get("ATTEMPTER_EMAIL") or ""
        rows.append({
            "task_id":           r.get("TASK_ID"),
            "layer":             str(r.get("LAYER")) if r.get("LAYER") is not None else "",
            "hn_status":         r.get("HN_STATUS"),
            "age_hours":         int(r.get("AGE_HOURS") or 0),
            "attempter_email":   email,
            "attempter_cb_tag":  _cb_short(email),
            "attempter_country": r.get("ATTEMPTER_COUNTRY") or "",
            "last_review_status": r.get("LAST_REVIEW_STATUS") or "",
            "last_attempted_at": r.get("LAST_ATTEMPTED_AT") or "",
            "hn_created":        r.get("HN_CREATED") or "",
        })
    return {
        "as_of":      time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "rows":       rows,
        "count":      len(rows),
    }


# ── Layer flow (Viz council adapt: simpler v1 of the Sankey) ─────────────
# Daily count of humannode rows reaching each layer in the last 14 days,
# split by terminal status. Renders as a small-multiple ribbon chart per
# layer rather than a full sankey — same insight (where do tasks go),
# 1/10th the SQL complexity. Tasks don't get double-counted because each
# (task, review_level) appears once.
def _sql_layer_flow(pid: str) -> str:
    return f"""
WITH base AS (
    SELECT
        hn.review_level                                       AS layer,
        DATE_TRUNC('day', hn.created_at::DATE)::STRING         AS day,
        LOWER(hn.status)                                       AS status,
        COUNT(*)                                               AS n
    FROM PUBLIC.PIPELINEV3HUMANNODES hn
    JOIN public_raw.tasks t ON t._id = hn.task
    WHERE t.project = '{pid}'
      AND hn.created_at >= DATEADD(day, -14, CURRENT_DATE)
    GROUP BY hn.review_level, DATE_TRUNC('day', hn.created_at::DATE), LOWER(hn.status)
)
SELECT layer::STRING AS layer, day, status, n
FROM base
ORDER BY day DESC, layer ASC
"""


def fetch_layer_flow(project_id: str, key: str) -> dict[str, Any]:
    """Daily layer entry counts grouped by status (last 14 days). Requires project_id."""
    pid = lib.validate_project_id(project_id)
    started = time.time()
    data = lib.run_query(_sql_layer_flow(pid), key)
    rows = []
    for r in data["rows"]:
        rows.append({
            "layer":  str(r.get("LAYER")) if r.get("LAYER") is not None else "",
            "day":    r.get("DAY") or "",
            "status": r.get("STATUS") or "",
            "n":      int(r.get("N") or 0),
        })
    return {
        "as_of":      time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "rows":       rows,
    }


# ── AHT per review layer (Pipeline tab) ─────────────────────────────────
# Active editor time per attempt at each layer. Uses Scale's V2 timing system
# (overridden_v2 → v2 → legacy time_spent fallback) so we report the same
# numbers QMs see in the platform UI, not pipeline wall clock. Joined through
# PIPELINEV3HUMANNODES to attribute each attempt to its review layer.
def _sql_layer_aht(pid: str) -> str:
    return f"""
WITH attempts AS (
    SELECT
        hn.review_level                                                      AS layer,
        COALESCE(
            ta.overridden_v2_time_spent_secs,
            ta.v2_time_spent_secs,
            ta.time_spent_secs
        ) / 3600.0                                                           AS hours,
        ta.attempted_at                                                      AS attempted_at
    FROM public_raw.taskattempts ta
    JOIN public.pipelinev3humannodes hn ON hn.attempt = ta._id
    WHERE ta.project = '{pid}'
      AND ta.attempted_by != '{lib.BOT}'
      AND ta.attempted_at >= DATEADD(day, -30, CURRENT_TIMESTAMP())
      AND COALESCE(
            ta.overridden_v2_time_spent_secs,
            ta.v2_time_spent_secs,
            ta.time_spent_secs
          ) > 0
),
w14 AS (
    SELECT
        layer,
        COUNT(*)                                                AS n,
        AVG(hours)::FLOAT                                       AS mean_h,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY hours)::FLOAT  AS p50_h,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY hours)::FLOAT  AS p90_h
    FROM attempts
    WHERE attempted_at >= DATEADD(day, -14, CURRENT_TIMESTAMP())
    GROUP BY layer
),
w30 AS (
    SELECT
        layer,
        COUNT(*)                                                AS n,
        AVG(hours)::FLOAT                                       AS mean_h,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY hours)::FLOAT  AS p50_h,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY hours)::FLOAT  AS p90_h
    FROM attempts
    GROUP BY layer
)
SELECT
    COALESCE(w30.layer, w14.layer)::STRING  AS layer,
    w14.n        AS n_14d,
    w14.mean_h   AS mean_h_14d,
    w14.p50_h    AS p50_h_14d,
    w14.p90_h    AS p90_h_14d,
    w30.n        AS n_30d,
    w30.mean_h   AS mean_h_30d,
    w30.p50_h    AS p50_h_30d,
    w30.p90_h    AS p90_h_30d
FROM w30
FULL OUTER JOIN w14 ON w14.layer = w30.layer
ORDER BY layer ASC
"""


def fetch_layer_aht(project_id: str, key: str) -> dict[str, Any]:
    """Per-layer AHT (active editor time) over 14d and 30d windows.

    AHT = COALESCE(overridden_v2, v2, legacy) time_spent_secs on each attempt,
    in hours. Each attempt's layer = its humannode's review_level. Median is
    the headline; P90 tracks the long tail (re-attempts after feedback).
    Requires project_id.
    """
    pid = lib.validate_project_id(project_id)
    started = time.time()
    data = lib.run_query(_sql_layer_aht(pid), key)
    rows = []
    for r in data["rows"]:
        layer_v = r.get("LAYER")
        if layer_v is None or str(layer_v) == "":
            continue
        def _f(v):
            return float(v) if v is not None else None
        def _i(v):
            return int(v) if v is not None else 0
        rows.append({
            "layer":      str(layer_v),
            "n_14d":      _i(r.get("N_14D")),
            "mean_h_14d": _f(r.get("MEAN_H_14D")),
            "p50_h_14d":  _f(r.get("P50_H_14D")),
            "p90_h_14d":  _f(r.get("P90_H_14D")),
            "n_30d":      _i(r.get("N_30D")),
            "mean_h_30d": _f(r.get("MEAN_H_30D")),
            "p50_h_30d":  _f(r.get("P50_H_30D")),
            "p90_h_30d":  _f(r.get("P90_H_30D")),
        })
    return {
        "as_of":      time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "rows":       rows,
    }


# ── Funnel: course → activated → active → tagged (Growth #2) ─────────────
# 4-stage activation-to-graduation funnel.
def _sql_funnel(pid: str) -> str:
    return f"""
WITH course_pass AS (
    SELECT DISTINCT cp.worker AS user_id
    FROM public.courseprogressv2 cp
    JOIN public.coursev2 cv ON cv._id = cp.course
    WHERE LOWER(COALESCE(cp.status, '')) = 'pass'
      AND cp.completed = TRUE
      AND (
          LOWER(COALESCE(cv.name, '')) LIKE '%thoth%' OR
          LOWER(COALESCE(cv.name, '')) LIKE '%swarm%' OR
          LOWER(COALESCE(cv.name, '')) LIKE '%multi-agent%' OR
          LOWER(COALESCE(cv.name, '')) LIKE '%mas-b%'
      )
),
activated AS (
    SELECT DISTINCT ta.attempted_by AS user_id
    FROM public_raw.taskattempts ta
    WHERE ta.project = '{pid}'
      AND ta.attempted_by != '{lib.BOT}'
      AND ta.attempted_at >= DATEADD(day, -60, CURRENT_DATE)
),
active7 AS (
    SELECT ta.attempted_by AS user_id, COUNT(*) AS n
    FROM public_raw.taskattempts ta
    WHERE ta.project = '{pid}'
      AND ta.attempted_by != '{lib.BOT}'
      AND ta.attempted_at >= DATEADD(day, -7, CURRENT_DATE)
    GROUP BY ta.attempted_by
),
tagged AS (
    SELECT u._id AS user_id
    FROM public.users u
    WHERE ARRAY_CONTAINS('69e06f1f1d0e73fe1d8845ff'::VARIANT, u.tags)  -- thoth_trusted
       OR ARRAY_CONTAINS('69e06f40c96daf85a7197aa0'::VARIANT, u.tags)  -- is_reviewer
       OR ARRAY_CONTAINS('69e07424510adeec96e512d8'::VARIANT, u.tags)  -- super_attempter
)
SELECT
    (SELECT COUNT(*) FROM course_pass)                        AS n_course,
    (SELECT COUNT(*) FROM activated)                          AS n_activated,
    (SELECT COUNT(*) FROM active7 WHERE n >= 3)               AS n_active7,
    (SELECT COUNT(*) FROM tagged
        WHERE user_id IN (SELECT user_id FROM activated))     AS n_tagged
"""


def _sql_reporting(pid: str) -> str:
    return f"""
-- Source-of-truth: VIEW.REVIEW_TASK_MOVEMENT_V3 (canonical move table with
-- TRANSITION_DIRECTION + PREVIOUS_REVIEW_LEVEL). Reviewer email comes via
-- humannode.attempt → taskattempts.attempted_by → public.users.email.
WITH moves_7d AS (
    SELECT
        TASK_ID                                AS task,
        V3_TASK_MOVEMENT_TIMESTAMP             AS ts,
        PREVIOUS_REVIEW_LEVEL::STRING          AS src,
        V3_TASK_MOVEMENT_REVIEW_LEVEL::STRING  AS dst,
        TRANSITION_DIRECTION                   AS dir
    FROM VIEW.REVIEW_TASK_MOVEMENT_V3
    WHERE PROJECT_ID = '{pid}'
      AND DAY >= DATEADD(day, -7, CURRENT_DATE())
      AND TRANSITION_DIRECTION IN ('forward_transition', 'backward_transition')
      -- L11 (peer-distribution) is excluded from routing analysis per project decision.
      AND PREVIOUS_REVIEW_LEVEL::STRING <> '11'
      AND V3_TASK_MOVEMENT_REVIEW_LEVEL::STRING <> '11'
),
-- Full-chain classification: a forward move at layer L is a "pass" only if the
-- task reaches L12 *with no intervening backward transition*. A single backward
-- move anywhere downstream (L1→0, L1→-1, L10→1, L10→-1, L12→11, etc.) means the
-- task was touched / re-attempted, so the upstream reviewer's call did not hold.
moves_classified AS (
    SELECT
        m.task, m.ts AS src_ts, m.src, m.dst,
        (SELECT MIN(m2.ts) FROM moves_7d m2
            WHERE m2.task = m.task AND m2.dst = '12' AND m2.ts >= m.ts) AS l12_after,
        (SELECT MIN(m2.ts) FROM moves_7d m2
            WHERE m2.task = m.task AND m2.dir = 'backward_transition' AND m2.ts > m.ts) AS backward_after,
        -- "→ -1" specifically means a contributor re-attempt was triggered
        (SELECT MIN(m2.ts) FROM moves_7d m2
            WHERE m2.task = m.task AND m2.dst = '-1' AND m2.ts > m.ts) AS reattempt_after
    FROM moves_7d m
    WHERE m.dir = 'forward_transition'
      AND m.src IN ('0','10','1')
),
moves_verdicts AS (
    SELECT task, src_ts, src, dst,
        CASE
            WHEN l12_after IS NOT NULL AND (backward_after IS NULL OR backward_after > l12_after) THEN 'passed'
            WHEN backward_after IS NOT NULL THEN 'kicked'
            ELSE 'pending'
        END AS verdict,
        -- "perfect" = reached L12 with no contributor re-attempt anywhere in the chain.
        -- Stricter than 'passed': allows L1↔L0 internal bounces (no new attempt), excludes only the L*→-1 re-attempt path.
        CASE
            WHEN l12_after IS NOT NULL AND (reattempt_after IS NULL OR reattempt_after > l12_after) THEN TRUE
            ELSE FALSE
        END AS is_perfect
    FROM moves_classified
),
yield_summary AS (
    SELECT
        COUNT(DISTINCT CASE WHEN src='0'  AND verdict='passed'  THEN task END) AS l0_passed,
        COUNT(DISTINCT CASE WHEN src='0'  AND verdict='kicked'  THEN task END) AS l0_kicked,
        COUNT(DISTINCT CASE WHEN src='0'  AND verdict='pending' THEN task END) AS l0_pending,
        COUNT(DISTINCT CASE WHEN src='0'  AND is_perfect       THEN task END)  AS l0_perfect,
        COUNT(DISTINCT CASE WHEN src='10' AND verdict='passed'  THEN task END) AS l10_passed,
        COUNT(DISTINCT CASE WHEN src='10' AND verdict='kicked'  THEN task END) AS l10_kicked,
        COUNT(DISTINCT CASE WHEN src='10' AND verdict='pending' THEN task END) AS l10_pending,
        COUNT(DISTINCT CASE WHEN src='1'  AND verdict='passed'  THEN task END) AS l1_passed,
        COUNT(DISTINCT CASE WHEN src='1'  AND verdict='kicked'  THEN task END) AS l1_kicked,
        COUNT(DISTINCT CASE WHEN src='1'  AND verdict='pending' THEN task END) AS l1_pending,
        COUNT(DISTINCT CASE WHEN src='1'  AND is_perfect       THEN task END)  AS l1_perfect,
        COUNT(DISTINCT CASE WHEN src='0'  THEN task END) AS l0_total,
        COUNT(DISTINCT CASE WHEN src='1'  THEN task END) AS l1_total,
        (SELECT COUNT(DISTINCT task) FROM PUBLIC.PIPELINEV3HUMANNODES
            WHERE review_level='12' AND status='pending'
              AND task IN (SELECT _id FROM public_raw.tasks WHERE project = '{pid}')) AS l12_pending_total
    FROM moves_verdicts
),
-- Reviewer attribution: most-recent completed humannode per (task, layer) in the
-- week. Joined with users for email/name.
hn_resolved AS (
    SELECT
        hn.task,
        hn.review_level::STRING AS layer,
        hn.attempt,
        ROW_NUMBER() OVER (PARTITION BY hn.task, hn.review_level::STRING ORDER BY hn.updated_at DESC) AS rn
    FROM PUBLIC.PIPELINEV3HUMANNODES hn
    WHERE hn.status = 'completed'
      AND hn.review_level::STRING IN ('0','10','1')
      AND hn.updated_at >= DATEADD(day, -7, CURRENT_TIMESTAMP())
      AND hn.task IN (SELECT _id FROM public_raw.tasks WHERE project = '{pid}')
),
reviewer_per_task_layer AS (
    SELECT hr.task, hr.layer,
           ta.attempted_by AS reviewer_id,
           u.email         AS reviewer_email
    FROM hn_resolved hr
    JOIN public_raw.taskattempts ta ON ta._id = hr.attempt
    LEFT JOIN public.users u ON u._id = ta.attempted_by
    WHERE hr.rn = 1
      AND ta.attempted_by != '{lib.BOT}'
),
reviewer_quality AS (
    SELECT
        rpt.layer,
        rpt.reviewer_id,
        rpt.reviewer_email,
        COUNT(DISTINCT mv.task) AS resolved,
        COUNT(DISTINCT CASE WHEN mv.verdict='passed'  THEN mv.task END) AS passed,
        COUNT(DISTINCT CASE WHEN mv.verdict='kicked'  THEN mv.task END) AS kicked,
        COUNT(DISTINCT CASE WHEN mv.verdict='pending' THEN mv.task END) AS pending
    FROM moves_verdicts mv
    JOIN reviewer_per_task_layer rpt ON rpt.task = mv.task AND rpt.layer = mv.src
    GROUP BY rpt.layer, rpt.reviewer_id, rpt.reviewer_email
    HAVING COUNT(DISTINCT mv.task) >= 3
),
l12_queue AS (
    SELECT
        hn.status                                       AS l12_status,
        COUNT(DISTINCT hn.task)                         AS n,
        MIN(hn.created_at)::STRING                      AS oldest,
        MAX(hn.created_at)::STRING                      AS newest
    FROM PUBLIC.PIPELINEV3HUMANNODES hn
    WHERE hn.review_level = '12'
      AND hn.status = 'pending'
      AND hn.task IN (SELECT _id FROM public_raw.tasks WHERE project = '{pid}')
    GROUP BY hn.status
)
SELECT 'yield' AS bucket, OBJECT_CONSTRUCT(*) AS payload FROM yield_summary
UNION ALL SELECT 'reviewer', OBJECT_CONSTRUCT(*) FROM reviewer_quality
UNION ALL SELECT 'queue',    OBJECT_CONSTRUCT(*) FROM l12_queue
"""


def fetch_reporting(project_id: str, key: str) -> dict[str, Any]:
    """Reporting tab data — routing-based metrics, last 7 days only. Requires project_id.
    Per-reviewer pass/kick/pending counted from VIEW.REVIEW_TASK_MOVEMENT_V3:
        passed  = the next move stayed forward (or the task already reached L12);
                  the reviewer's call held up.
        kicked  = the next move was backward; whoever caught it later
                  overturned the reviewer (e.g., L1 sent task back to L0 means
                  the L0 reviewer's diagnosis didn't hold).
        pending = no follow-up move yet — task still in flight downstream.
    Reviewer attribution via PIPELINEV3HUMANNODES.attempt → taskattempts.attempted_by
    (ATTEMPT_TO_REVIEW on the moves view tracks the underlying contributor attempt,
    not the per-layer reviewer)."""
    pid = lib.validate_project_id(project_id)
    started = time.time()
    data = lib.run_query(_sql_reporting(pid), key)
    yield_row: dict[str, Any] = {}
    reviewers: list[dict[str, Any]] = []
    queue: list[dict[str, Any]] = []
    for r in data["rows"]:
        bucket = r.get("BUCKET")
        payload = r.get("PAYLOAD") or {}
        if isinstance(payload, str):
            payload = json.loads(payload)
        if bucket == "yield":
            yield_row = {k.lower(): int(payload.get(k) or 0) for k in payload}
        elif bucket == "reviewer":
            reviewers.append({
                "layer":          payload.get("LAYER"),
                "reviewer_id":    payload.get("REVIEWER_ID"),
                "reviewer_email": payload.get("REVIEWER_EMAIL"),
                "resolved":       int(payload.get("RESOLVED") or 0),
                "passed":         int(payload.get("PASSED")   or 0),
                "kicked":         int(payload.get("KICKED")   or 0),
                "pending":        int(payload.get("PENDING")  or 0),
            })
        elif bucket == "queue":
            queue.append({
                "status": payload.get("L12_STATUS"),
                "n":      int(payload.get("N") or 0),
                "oldest": payload.get("OLDEST"),
                "newest": payload.get("NEWEST"),
            })

    # Project-level pass/kick rates per layer (excluding pending from denominators).
    def rate(p: int, k: int) -> float | None:
        return round(100 * p / (p + k), 1) if (p + k) else None

    yield_row["l0_pass_rate"]  = rate(yield_row.get("l0_passed", 0),  yield_row.get("l0_kicked", 0))
    yield_row["l10_pass_rate"] = rate(yield_row.get("l10_passed", 0), yield_row.get("l10_kicked", 0))
    yield_row["l1_pass_rate"]  = rate(yield_row.get("l1_passed", 0),  yield_row.get("l1_kicked", 0))

    # Perfect pass = task reached L12 with no contributor re-attempt anywhere in
    # the chain (L1 ↔ L0 internal bounces don't disqualify; only L*→-1 does).
    # Denominator: every task that started a forward move out of L0 this week.
    l0_total = yield_row.get("l0_total", 0)
    yield_row["perfect_pass_rate"] = round(100 * yield_row.get("l0_perfect", 0) / l0_total, 1) if l0_total else None

    # Per-reviewer pass rate; at-risk gate fires on low pass rate + minimum volume.
    AT_RISK_PASS_RATE = 60.0   # below this is flagged
    AT_RISK_MIN_VOL   = 5      # of resolved tasks
    at_risk: list[dict[str, str]] = []
    for r in reviewers:
        decided = r["passed"] + r["kicked"]
        r["pass_rate"] = round(100 * r["passed"] / decided, 1) if decided else None
        if (r["layer"] == "0"
                and r["resolved"] >= AT_RISK_MIN_VOL
                and r["pass_rate"] is not None
                and r["pass_rate"] < AT_RISK_PASS_RATE):
            at_risk.append({"id": r["reviewer_id"], "email": r["reviewer_email"]})

    reviewers.sort(key=lambda r: (r["layer"], (r.get("pass_rate") or 0), -r["resolved"]))
    queue.sort(key=lambda r: -r["n"])

    return {
        "as_of":      time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "window":     "last 7 days",
        "yield":      yield_row,
        "reviewers":  reviewers,
        "queue":      queue,
        "at_risk_l0": at_risk,
        "thresholds": {"pass_floor_pct": AT_RISK_PASS_RATE, "min_volume": AT_RISK_MIN_VOL},
    }


def fetch_funnel(project_id: str, key: str) -> dict[str, Any]:
    """4-stage funnel: Course Pass → Activated → Active 7d (>=3 tasks) → Has Reviewer/Trusted Tag.
    All four counts are derived from a 60-day window of CBs intersecting the project.
    Requires project_id.
    """
    pid = lib.validate_project_id(project_id)
    started = time.time()
    data = lib.run_query(_sql_funnel(pid), key)
    if not data["rows"]:
        return {"as_of": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()), "stages": []}
    r = data["rows"][0]
    stages = [
        {"name": "Course passed",          "n": int(r.get("N_COURSE")    or 0), "subtitle": "Thoth/MAS-B course pass, last 60d"},
        {"name": "Activated",              "n": int(r.get("N_ACTIVATED") or 0), "subtitle": "≥1 Thoth attempt last 60d"},
        {"name": "Active 7d (≥3)",         "n": int(r.get("N_ACTIVE7")   or 0), "subtitle": "≥3 attempts in trailing 7d"},
        {"name": "Trusted/Reviewer",       "n": int(r.get("N_TAGGED")    or 0), "subtitle": "thoth_trusted / is_reviewer / super_attempter"},
    ]
    # Conversion % between stages (cumulative through-rate)
    base = stages[0]["n"] if stages[0]["n"] else 0
    for i, s in enumerate(stages):
        prev_n = stages[i-1]["n"] if i > 0 else 0
        s["conv_from_prev"] = (s["n"] / prev_n) if prev_n > 0 and i > 0 else None
        s["conv_from_base"] = (s["n"] / base) if base > 0 else None
    return {
        "as_of":      time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "stages":     stages,
    }


# ── Week-over-week snapshot (Ops PM #3) ──────────────────────────────────
def build_wow_snapshot(snap: dict, trends: dict) -> dict[str, Any]:
    """This-week vs last-week comparison for throughput and activations.
    Pure derivation from /trends — no new SQL. Produces a numeric body for
    the dashboard view + a Markdown export for the customer/Slack update."""

    def _sum_last(series: list[dict], days: int, offset: int = 0) -> int:
        # Series is ordered oldest -> newest; pick last (days+offset) and sum the last `days`
        if not series:
            return 0
        if offset:
            window = series[-(days + offset):-offset] if len(series) >= (days + offset) else []
        else:
            window = series[-days:]
        return sum(int(s.get("n") or 0) for s in window)

    def _safe_pct(num, den):
        if den is None or den == 0:
            return None
        return (num - den) / den

    tp = trends.get("throughput", []) or []
    ac = trends.get("activations", []) or []
    metrics = {
        "throughput": {
            "this_week": _sum_last(tp, 7),
            "last_week": _sum_last(tp, 7, 7),
        },
        "activations": {
            "this_week": _sum_last(ac, 7),
            "last_week": _sum_last(ac, 7, 7),
        },
    }
    # Pipeline depth this snapshot
    pipeline = snap.get("pipeline", {}) or {}
    layer_order = ["-1", "0", "1", "10", "11", "12"]
    metrics["pipeline_depth"] = {
        "now": sum(int(pipeline.get(L, {}).get("pending") or 0) for L in layer_order),
    }
    # Net moves this week — derived from snapshot.events
    events = snap.get("events", []) or []
    now_epoch = time.time()
    def _is_recent(ts, days_ago):
        if not ts: return False
        ep = _parse_iso_to_epoch(ts)
        return ep is not None and (now_epoch - ep) <= days_ago * 86400
    assigns_this = sum(1 for e in events if e.get("kind") == "project_assigned" and _is_recent(e.get("ts"), 7))
    unassigns_this = sum(1 for e in events if e.get("kind") == "project_unassigned" and _is_recent(e.get("ts"), 7))
    # We don't have older events in /snapshot to compute last_week net moves; emit None.
    metrics["net_moves"] = {
        "this_week": assigns_this - unassigns_this,
        "this_week_in":  assigns_this,
        "this_week_out": unassigns_this,
    }
    # Compute deltas
    for k, m in metrics.items():
        if "last_week" in m and m["last_week"] is not None:
            m["delta"] = m["this_week"] - m["last_week"]
            m["pct"]   = _safe_pct(m["this_week"], m["last_week"])

    # Markdown export (customer-friendly: no internal tags)
    tw_tp, lw_tp = metrics["throughput"]["this_week"], metrics["throughput"]["last_week"]
    tw_ac, lw_ac = metrics["activations"]["this_week"], metrics["activations"]["last_week"]
    sign_tp = "+" if (tw_tp - lw_tp) >= 0 else ""
    sign_ac = "+" if (tw_ac - lw_ac) >= 0 else ""
    md = "\n".join([
        f"## MAS-B Week-over-Week — {time.strftime('%Y-%m-%d', time.gmtime())}",
        "",
        f"**Throughput:** {tw_tp} this week ({sign_tp}{tw_tp - lw_tp} vs {lw_tp} last week)",
        f"**Activations:** {tw_ac} this week ({sign_ac}{tw_ac - lw_ac} vs {lw_ac} last week)",
        f"**Pipeline depth:** {metrics['pipeline_depth']['now']} currently pending",
        f"**Net moves:** {metrics['net_moves']['this_week']:+d} (in: {metrics['net_moves']['this_week_in']}, out: {metrics['net_moves']['this_week_out']})",
    ])

    return {
        "as_of":   time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "metrics": metrics,
        "markdown": md,
    }


# ── Cohort retention (Viz #1 + Growth #1 council) ────────────────────────
# Activation cohort × weeks-since: of CBs whose first-ever Thoth attempt
# was in week W, how many had >=1 attempt in week W+k (k=0..N).
def _sql_cohort(pid: str) -> str:
    return f"""
WITH first_attempt AS (
    SELECT
        attempted_by                                          AS user_id,
        MIN(DATE_TRUNC('week', attempted_at::DATE))::DATE     AS cohort_week
    FROM public_raw.taskattempts
    WHERE project = '{pid}'
      AND attempted_by != '{lib.BOT}'
      AND attempted_at >= DATEADD(day, -84, CURRENT_DATE)
    GROUP BY attempted_by
),
weekly AS (
    SELECT
        ta.attempted_by                                       AS user_id,
        DATE_TRUNC('week', ta.attempted_at::DATE)::DATE       AS week
    FROM public_raw.taskattempts ta
    JOIN first_attempt fa ON fa.user_id = ta.attempted_by
    WHERE ta.project = '{pid}'
      AND ta.attempted_by != '{lib.BOT}'
      AND ta.attempted_at >= fa.cohort_week
    GROUP BY ta.attempted_by, DATE_TRUNC('week', ta.attempted_at::DATE)
)
SELECT
    fa.cohort_week::STRING                                    AS cohort_week,
    DATEDIFF('week', fa.cohort_week, w.week)                  AS week_offset,
    COUNT(DISTINCT w.user_id)                                 AS active_in_week,
    (SELECT COUNT(*) FROM first_attempt WHERE cohort_week = fa.cohort_week)
                                                              AS cohort_size
FROM first_attempt fa
JOIN weekly w ON w.user_id = fa.user_id
GROUP BY fa.cohort_week, DATEDIFF('week', fa.cohort_week, w.week)
ORDER BY fa.cohort_week DESC, week_offset ASC
"""


def fetch_cohort(project_id: str, key: str) -> dict[str, Any]:
    """Returns a list of {cohort_week, week_offset, active_in_week, cohort_size} rows
    plus a list of unique cohorts in display order. Frontend renders the heatmap.
    Requires project_id."""
    pid = lib.validate_project_id(project_id)
    started = time.time()
    data = lib.run_query(_sql_cohort(pid), key)
    rows = []
    for r in data["rows"]:
        rows.append({
            "cohort_week":     r.get("COHORT_WEEK"),
            "week_offset":     int(r.get("WEEK_OFFSET") or 0),
            "active_in_week":  int(r.get("ACTIVE_IN_WEEK") or 0),
            "cohort_size":     int(r.get("COHORT_SIZE") or 0),
        })
    cohorts: list[dict] = []
    seen: set[str] = set()
    for r in rows:
        cw = r["cohort_week"]
        if cw and cw not in seen:
            seen.add(cw)
            cohorts.append({"week": cw, "size": r["cohort_size"]})
    return {
        "as_of":      time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "rows":       rows,
        "cohorts":    cohorts,
    }


# ── QC defects (canonical extraction from query 254728, scoped to Thoth) ─
# Reference: https://redash.scale.com/queries/254728/source ("QC Monitor v0820")
# Scoring: array_reverse(result_v2)[0] grabs latest result (v2 is an audit-history array).
# Defect = score IN (1,2). Excludes unfinished audits (result_v2 IS NULL) and undecided
# results (qc_score IS NULL after decode).
def _sql_qc(pid: str) -> str:
    return f"""
-- Canonical 254728 logic, scoped to Thoth, with:
--   1. Cycle = week starting Monday PT (per qc_sampling_inputs cycle definition).
--   2. Resample/validation override: when QC validates the audit
--      (qc_validation IN 'Approve','Agree','AutoApprove','Auto-agree'),
--      the PT-team score wins; otherwise the raw audit score stands.
--   3. Duplicate flag: when the same audit_attempt_id + dim is audited twice
--      (resample), keep only the rank-1 row in PDR by default.
WITH settings AS (
  SELECT
    DATE_TRUNC('week',
      CONVERT_TIMEZONE('UTC','America/Los_Angeles', CURRENT_TIMESTAMP::TIMESTAMP_NTZ)
        - INTERVAL '1 day'
    ) + INTERVAL '1 day'                                                         AS current_cycle_monday,
    DATEADD(day, -90, CURRENT_DATE)                                              AS lookback_90d
),
qc_raw AS (
  SELECT
    q._id::STRING                                                                AS op_id,
    q.audit_dimension                                                            AS dimension,
    CASE WHEN LOWER(NVL(q.audit_dimension,'')) = 'specialization' THEN 'spec' ELSE 'sample' END
                                                                                  AS audit_type,
    DECODE(array_reverse(aa.result_v2)[0]:"result"::STRING,
           'perfect',5,'good',4,'ok',3,'bad',2,'terrible',1, NULL)                AS result_numeric,
    NVL(qa.score_by_project_team, DECODE(array_reverse(aa.result_v2)[0]:"result"::STRING,
           'perfect',5,'good',4,'ok',3,'bad',2,'terrible',1, NULL))               AS pt_score,
    qa.qc_validation                                                              AS qc_validation,
    -- Resample override: if QC validated the audit, use PT score; else raw audit result.
    IFF(qa.qc_validation IN ('Approve','Agree','AutoApprove','Auto-agree'),
        NVL(qa.score_by_project_team, DECODE(array_reverse(aa.result_v2)[0]:"result"::STRING,
           'perfect',5,'good',4,'ok',3,'bad',2,'terrible',1, NULL)),
        DECODE(array_reverse(aa.result_v2)[0]:"result"::STRING,
           'perfect',5,'good',4,'ok',3,'bad',2,'terrible',1, NULL))               AS qc_score,
    CONVERT_TIMEZONE('UTC','America/Los_Angeles', aa.updated_at::TIMESTAMP_NTZ)   AS audit_completed_at_pdt,
    COALESCE(aa.audited_entity_context:entityTaskId::STRING, aa.task::STRING)     AS audit_task_id,
    COALESCE(aa.audited_entity_context:entityAttemptId::STRING, aa.audit_lookup:id::STRING)
                                                                                  AS audit_attempt_id
  FROM public.qaoperations q
  JOIN public_raw.attemptaudits aa  ON q.related_object_id = aa.audit_batch
  LEFT JOIN view.qa_validations qa  ON qa.attempt_audit_id = aa._id
  WHERE q.project = '{pid}'
    AND aa.result_v2 IS NOT NULL
),
ranked AS (
  SELECT
    qr.*,
    -- Rank duplicates per (attempt, dimension): rank-1 is the canonical row,
    -- subsequent ranks are resamples and excluded from default PDR.
    DENSE_RANK() OVER (
      PARTITION BY qr.audit_attempt_id, qr.dimension
      ORDER BY qr.audit_completed_at_pdt DESC
    )                                                                             AS dup_rank
  FROM qc_raw qr
  WHERE qr.qc_score IS NOT NULL
    AND qr.audit_completed_at_pdt >= (SELECT lookback_90d FROM settings)
)
SELECT
  r.op_id,
  r.dimension,
  r.audit_type,
  r.qc_score,
  r.result_numeric,
  r.qc_validation,
  IFF(r.qc_score IN (1, 2), 1, 0)                                                AS qc_defect,
  r.audit_completed_at_pdt::STRING                                                AS audit_completed_at_pdt,
  r.audit_task_id,
  r.audit_attempt_id,
  r.dup_rank,
  IFF(r.dup_rank > 1, TRUE, FALSE)                                                AS is_resample,
  -- Tag the audit with which cycle it falls in (Monday-PT week).
  (DATE_TRUNC('week', r.audit_completed_at_pdt - INTERVAL '1 day') + INTERVAL '1 day')::DATE::STRING
                                                                                  AS cycle_monday,
  CASE WHEN r.audit_completed_at_pdt >= (SELECT current_cycle_monday FROM settings) THEN TRUE ELSE FALSE END
                                                                                  AS in_current_cycle,
  ta.attempted_by::STRING                                                         AS user_id,
  u.email                                                                         AS email,
  u.country_code                                                                  AS country
FROM ranked r
LEFT JOIN public_raw.taskattempts ta ON ta._id = r.audit_attempt_id
LEFT JOIN public.users u             ON u._id   = ta.attempted_by
ORDER BY r.audit_completed_at_pdt DESC
"""


def fetch_qc(project_id: str, key: str) -> dict[str, Any]:
    """Pull project-scoped QC audits (last 90d), split into spec + sample buckets
    and aggregate per CB and per dimension *for each bucket*. Returns three
    parallel sets of stats so the dashboard can show All / Spec / Sample.
    Requires project_id.

    Bucket definition:
      - spec    = audit_dimension = 'Specialization' (canonical 254728 spec bucket)
      - sample  = anything else (null / 'None' / 'Language' / etc.)

    Returns:
      audits, summary, per_cb, per_dimension     ← combined (All)
      summary_spec, per_cb_spec, per_dim_spec    ← spec only
      summary_sample, per_cb_sample, per_dim_sample ← sample only
    """
    pid = lib.validate_project_id(project_id)
    started = time.time()
    d = lib.run_query(_sql_qc(pid), key, timeout=58)
    raw = d["rows"]

    from collections import defaultdict, Counter
    import datetime as _dt

    # Compute current cycle (Monday PT) on the Python side from row tags.
    # Also derive prior cycle = current - 7 days.
    cycle_mondays = sorted({(r.get("CYCLE_MONDAY") or "")[:10] for r in raw if r.get("CYCLE_MONDAY")}, reverse=True)
    current_cycle = cycle_mondays[0] if cycle_mondays else ""
    prior_cycle   = cycle_mondays[1] if len(cycle_mondays) > 1 else ""

    def _aggregate(rows):
        # Resamples (dup_rank > 1) are excluded from PDR by default.
        canonical = [r for r in rows if not r.get("IS_RESAMPLE")]
        resamples = [r for r in rows if r.get("IS_RESAMPLE")]

        per_cb_audits: dict[str, list] = defaultdict(list)
        per_cb_meta: dict[str, dict] = {}
        per_dim_n: Counter = Counter()
        per_dim_defects: Counter = Counter()
        per_cb_dim_defects: dict[str, Counter] = defaultdict(Counter)

        n_total = 0
        n_defects = 0
        n_current_cycle = 0
        defects_current_cycle = 0
        n_prior_cycle = 0
        defects_prior_cycle = 0

        for r in canonical:
            defect = int(r.get("QC_DEFECT") or 0)
            dim = (r.get("DIMENSION") or "—").strip() or "—"
            ts  = (r.get("AUDIT_COMPLETED_AT_PDT") or "")[:19]
            cycle_m = (r.get("CYCLE_MONDAY") or "")[:10]
            uid = r.get("USER_ID") or ""
            email = r.get("EMAIL") or ""
            country = r.get("COUNTRY") or ""

            n_total += 1
            n_defects += defect
            per_dim_n[dim] += 1
            per_dim_defects[dim] += defect

            if cycle_m == current_cycle:
                n_current_cycle += 1
                defects_current_cycle += defect
            if cycle_m == prior_cycle:
                n_prior_cycle += 1
                defects_prior_cycle += defect

            if not uid:
                continue
            per_cb_audits[uid].append((ts, defect, dim, cycle_m))
            if uid not in per_cb_meta:
                per_cb_meta[uid] = {"email": email, "country": country}
            per_cb_dim_defects[uid][dim] += defect

        per_cb: list[dict] = []
        for uid, audits in per_cb_audits.items():
            n = len(audits)
            defects = sum(d for (_t, d, _dm, _c) in audits)
            pdr = defects / n if n else None
            last_3 = sorted(audits, key=lambda x: x[0], reverse=True)[:3]
            last_3_n = len(last_3)
            last_3_def = sum(d for (_t, d, _dm, _c) in last_3)
            last_3_pdr = (last_3_def / last_3_n) if last_3_n else None
            cur = [a for a in audits if a[3] == current_cycle]
            n_cb_cur = len(cur); def_cb_cur = sum(d for (_t, d, _dm, _c) in cur)
            pdr_cur = (def_cb_cur / n_cb_cur) if n_cb_cur else None
            pri = [a for a in audits if a[3] == prior_cycle]
            n_cb_pri = len(pri); def_cb_pri = sum(d for (_t, d, _dm, _c) in pri)
            pdr_pri = (def_cb_pri / n_cb_pri) if n_cb_pri else None

            meta = per_cb_meta.get(uid, {})
            email = meta.get("email") or ""
            per_cb.append({
                "user_id":              uid,
                "cb_tag":               _cb_short(email),
                "email":                email,
                "country":              meta.get("country") or "",
                "n":                    n,
                "defects":              defects,
                "pdr":                  round(pdr, 3) if pdr is not None else None,
                "last_3_pdr":           round(last_3_pdr, 3) if last_3_pdr is not None else None,
                "n_current_cycle":      n_cb_cur,
                "defects_current_cycle": def_cb_cur,
                "pdr_current_cycle":    round(pdr_cur, 3) if pdr_cur is not None else None,
                "n_prior_cycle":        n_cb_pri,
                "defects_prior_cycle":  def_cb_pri,
                "pdr_prior_cycle":      round(pdr_pri, 3) if pdr_pri is not None else None,
                "by_dimension":         dict(per_cb_dim_defects[uid]),
                "last_audit":           max(a[0] for a in audits) if audits else "",
            })
        # Sort: current-cycle PDR first (most actionable), then volume.
        per_cb.sort(key=lambda c: (-(c.get("pdr_current_cycle") or 0), -(c.get("n_current_cycle") or 0), -(c.get("pdr") or 0)))

        per_dimension = {}
        for dim, n in per_dim_n.items():
            defects = per_dim_defects[dim]
            per_dimension[dim] = {
                "n": n,
                "defects": defects,
                "pdr": round(defects / n, 3) if n else None,
            }

        project_pdr = (n_defects / n_total) if n_total else None
        pdr_cur_proj = (defects_current_cycle / n_current_cycle) if n_current_cycle else None
        pdr_pri_proj = (defects_prior_cycle / n_prior_cycle) if n_prior_cycle else None
        summary = {
            "n_audits":              n_total,
            "n_defects":             n_defects,
            "project_pdr":           round(project_pdr, 3) if project_pdr is not None else None,
            "n_current_cycle":       n_current_cycle,
            "defects_current_cycle": defects_current_cycle,
            "pdr_current_cycle":     round(pdr_cur_proj, 3) if pdr_cur_proj is not None else None,
            "n_prior_cycle":         n_prior_cycle,
            "defects_prior_cycle":   defects_prior_cycle,
            "pdr_prior_cycle":       round(pdr_pri_proj, 3) if pdr_pri_proj is not None else None,
            "n_cbs":                 len(per_cb),
            "n_resamples_excluded":  len(resamples),
            "window_days":           90,
            "current_cycle":         current_cycle,
            "prior_cycle":           prior_cycle,
        }
        return summary, per_cb, per_dimension

    spec_rows   = [r for r in raw if (r.get("AUDIT_TYPE") or "") == "spec"]
    sample_rows = [r for r in raw if (r.get("AUDIT_TYPE") or "") == "sample"]

    summary_all,    per_cb_all,    per_dim_all    = _aggregate(raw)
    summary_spec,   per_cb_spec,   per_dim_spec   = _aggregate(spec_rows)
    summary_sample, per_cb_sample, per_dim_sample = _aggregate(sample_rows)

    # Cycle history (last 6 cycles) for the trend line.
    cycle_hist = []
    for cm in cycle_mondays[:6]:
        rows = [r for r in raw if (r.get("CYCLE_MONDAY") or "")[:10] == cm and not r.get("IS_RESAMPLE")]
        n = len(rows)
        defects = sum(int(r.get("QC_DEFECT") or 0) for r in rows)
        cycle_hist.append({
            "cycle_monday": cm,
            "n":            n,
            "defects":      defects,
            "pdr":          round(defects / n, 3) if n else None,
        })

    return {
        "as_of":             time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms":        int((time.time() - started) * 1000),
        "current_cycle":     current_cycle,
        "prior_cycle":       prior_cycle,
        "cycle_history":     cycle_hist,
        # Combined (default view)
        "summary":           summary_all,
        "per_cb":            per_cb_all,
        "per_dimension":     per_dim_all,
        # Spec-only
        "summary_spec":      summary_spec,
        "per_cb_spec":       per_cb_spec,
        "per_dimension_spec": per_dim_spec,
        # Sample-only
        "summary_sample":    summary_sample,
        "per_cb_sample":     per_cb_sample,
        "per_dimension_sample": per_dim_sample,
        "audits":            raw[:2000],
    }


# ── Per-CB drill-down (lazy endpoint) ────────────────────────────────────
def fetch_cb_details(user_id: str, project_id: str, key: str) -> dict[str, Any]:
    """Drill-down for one CB: recent 15 attempts, course history (with completed dates),
    project assignment history (last 180d), and resolved tier from tags.
    Requires project_id.
    """
    pid = lib.validate_project_id(project_id)
    started = time.time()

    def _q_attempts():
        return lib.run_query(f"""
SELECT
  ta._id::STRING                  AS attempt_id,
  ta.task::STRING                 AS task_mongo,
  ta.attempted_at::STRING         AS attempted_at,
  ta.review_status                AS review_status,
  hn.review_level                 AS layer
FROM public_raw.taskattempts ta
LEFT JOIN PUBLIC.PIPELINEV3HUMANNODES hn ON hn.task = ta.task AND LOWER(hn.status) = 'pending'
WHERE ta.project = '{pid}'
  AND ta.attempted_by = '{user_id}'
ORDER BY ta.attempted_at DESC
LIMIT 15
""", key)

    def _q_courses():
        return lib.run_query(f"""
SELECT
  cv.name                            AS course_name,
  cp.status                          AS status,
  cp.completed::STRING               AS completed_at,
  cp.rating                          AS rating
FROM public.courseprogressv2 cp
LEFT JOIN public.coursev2 cv ON cv._id = cp.course
WHERE cp.worker = '{user_id}'
  AND (LOWER(COALESCE(cv.name,'')) LIKE '%thoth%'
       OR LOWER(COALESCE(cv.name,'')) LIKE '%swarm%'
       OR LOWER(COALESCE(cv.name,'')) LIKE '%mas-b%')
ORDER BY cp.completed DESC NULLS LAST
""", key)

    def _q_history():
        return lib.run_query(f"""
WITH ordered AS (
  SELECT
    ul._id::STRING AS log_id,
    ul.start_time AS start_time,
    ul.end_time AS end_time,
    ul.assignment_type AS assignment_type,
    ul.capacity_request_id AS capacity_request_id,
    ul.assigned_by_user_id::STRING AS assigned_by_id,
    ul.moved_away_by_user_id::STRING AS moved_away_by_id,
    CASE WHEN ul.assigned_project_layers::STRING ILIKE '%%"projectId":"{pid}"%%' THEN 1 ELSE 0 END AS thoth_now,
    LAG(CASE WHEN ul.assigned_project_layers::STRING ILIKE '%%"projectId":"{pid}"%%' THEN 1 ELSE 0 END)
      OVER (PARTITION BY ul.user_id ORDER BY ul.start_time) AS thoth_prev
  FROM public.userprojectassignmentslogentries ul
  WHERE ul.user_id = '{user_id}'
    AND ul.start_time >= DATEADD(day, -180, CURRENT_TIMESTAMP())
)
SELECT
  start_time::STRING AS event_time,
  CASE WHEN thoth_now=1 AND (thoth_prev=0 OR thoth_prev IS NULL) THEN 'ASSIGN'
       WHEN thoth_now=0 AND thoth_prev=1                          THEN 'UNASSIGN'
       ELSE NULL END AS event_kind,
  assignment_type, capacity_request_id, assigned_by_id, moved_away_by_id
FROM ordered
WHERE (thoth_now=1 AND (thoth_prev=0 OR thoth_prev IS NULL))
   OR (thoth_now=0 AND thoth_prev=1)
ORDER BY start_time DESC
LIMIT 30
""", key)

    def _q_user():
        return lib.run_query(f"""
SELECT email, country_code, tags::STRING AS tags_json,
       chosen_project_layer::STRING AS chosen_project,
       first_name, last_name, scale_discourse_id
FROM public.users WHERE _id = '{user_id}' LIMIT 1
""", key)

    with ThreadPoolExecutor(max_workers=4) as pool:
        f_a = pool.submit(_q_attempts)
        f_c = pool.submit(_q_courses)
        f_h = pool.submit(_q_history)
        f_u = pool.submit(_q_user)
        att = f_a.result(); cou = f_c.result(); hist = f_h.result(); usr = f_u.result()

    user_row = (usr["rows"] or [{}])[0]
    tag_ids = []
    try:
        tag_ids = json.loads(user_row.get("TAGS_JSON") or "[]")
    except Exception:
        pass

    # Resolve tag names
    tag_names: list[str] = []
    if tag_ids:
        in_list = ",".join(f"'{t}'" for t in tag_ids if isinstance(t, str) and len(t) == 24)
        if in_list:
            try:
                d = lib.run_query(f"SELECT _id::STRING AS id, name FROM public.tags WHERE _id IN ({in_list})",
                                  key, timeout=20)
                tag_names = [r.get("NAME") for r in d["rows"] if r.get("NAME")]
            except Exception:
                pass

    return {
        "user_id":     user_id,
        "elapsed_ms":  int((time.time() - started) * 1000),
        "email":       user_row.get("EMAIL", ""),
        "name":        ((user_row.get("FIRST_NAME") or "") + " " + (user_row.get("LAST_NAME") or "")).strip(),
        "country":     user_row.get("COUNTRY_CODE", ""),
        "discourse_id": user_row.get("SCALE_DISCOURSE_ID", ""),
        "tags":        sorted(tag_names),
        "tier":        _pick_tier_tag(tag_names),
        "recent_attempts": [
            {
                "attempt_id":   r.get("ATTEMPT_ID"),
                "task_mongo":   r.get("TASK_MONGO"),
                "attempted_at": (r.get("ATTEMPTED_AT") or "")[:19],
                "review_status": r.get("REVIEW_STATUS"),
                "layer":        r.get("LAYER"),
            }
            for r in att["rows"]
        ],
        "courses": [
            {"name": r.get("COURSE_NAME") or "", "status": r.get("STATUS") or "",
             "completed_at": (r.get("COMPLETED_AT") or "")[:10], "rating": r.get("RATING")}
            for r in cou["rows"]
        ],
        "history": [
            {
                "ts":             (r.get("EVENT_TIME") or "")[:19],
                "kind":           r.get("EVENT_KIND"),
                "assignment_type": r.get("ASSIGNMENT_TYPE"),
                "capacity_req":   r.get("CAPACITY_REQUEST_ID"),
            }
            for r in hist["rows"]
        ],
    }


def fetch_ssot(project_id: str, key: str) -> dict[str, Any]:
    """Fetch the Contributor SSOT view (active project CBs + tag + daily throughput).
    GQA stats come from a separately-cached saved Redash query (auto-refresh hourly).
    Requires project_id.
    """
    pid = lib.validate_project_id(project_id)
    started = time.time()
    d = lib.run_query(_sql_ssot(pid), key, timeout=58)  # close to Vercel's 60s ceiling

    # Pull GQA stats from the cached saved query (instant read, hourly fresh)
    gqa_by_user: dict[str, dict] = {}
    try:
        gqa_resp = lib.fetch_saved_query_results(GQA_QUERY_ID, key)
        for row in (gqa_resp.get("query_result", {}).get("data", {}).get("rows") or []):
            uid = row.get("USER_ID") or row.get("user_id")
            if not uid: continue
            gqa_by_user[uid] = {
                "qc_n":       int(row.get("QC_N") or 0),
                "qc_pdr":     float(row.get("QC_PDR")) if row.get("QC_PDR") is not None else None,
                "last_3_pdr": float(row.get("LAST_3_PDR")) if row.get("LAST_3_PDR") is not None else None,
            }
    except Exception:
        pass  # If GQA cache isn't ready (first refresh hasn't completed), surface nulls.

    rows = []
    for r in d["rows"]:
        uid = r.get("CONTRIBUTOR_ID") or ""
        gqa = gqa_by_user.get(uid, {})
        rows.append({
            "contributor_id":          uid,
            "email":                   r.get("EMAIL") or "",
            "name":                    (r.get("NAME") or "").strip(),
            "country":                 r.get("COUNTRY") or "",
            "discourse_id":            r.get("DISCOURSE_ID") or "",
            "direct_assigned_project": r.get("DIRECT_ASSIGNED_PROJECT") or "",
            "chosen_project":          r.get("CHOSEN_PROJECT") or "",
            "tag":                     r.get("TAG") or "",
            "is_reviewer":             r.get("IS_REVIEWER") or "",
            "squad":                   r.get("SQUAD") or "",
            "qc_n":                    gqa.get("qc_n", 0),
            "qc_pdr":                  gqa.get("qc_pdr"),
            "last_3_pdr":              gqa.get("last_3_pdr"),
            "tp_l7d":                  int(r.get("TP_L7D") or 0),
            "tp_d0":                   int(r.get("TP_D0") or 0),
            "tp_d1":                   int(r.get("TP_D1") or 0),
            "tp_d2":                   int(r.get("TP_D2") or 0),
            "tp_d3":                   int(r.get("TP_D3") or 0),
            "tp_d4":                   int(r.get("TP_D4") or 0),
            "tp_d5":                   int(r.get("TP_D5") or 0),
            "tp_d6":                   int(r.get("TP_D6") or 0),
            "avg_tp":                  float(r.get("AVG_TP") or 0),
            "active_rate":             float(r.get("ACTIVE_RATE") or 0),
            "latest_attempt_id":       r.get("LATEST_ATTEMPT_ID") or "",
            "latest_task_mongo":       r.get("LATEST_TASK_MONGO") or "",
            "latest_attempted_at":     (r.get("LATEST_ATTEMPTED_AT") or "")[:19],
        })
    return {
        "as_of":     time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": int((time.time() - started) * 1000),
        "contributors": rows,
        "n_rows":     len(rows),
    }


def fetch_snapshot(project_id: str, key: str) -> dict[str, Any]:
    """Fan-out: 6 parallel Snowflake queries (pipeline + CBs + courses + project
    changes + pause events + activations). Plus a tag-name resolution follow-up.
    Requires project_id.
    """
    pid = lib.validate_project_id(project_id)
    started = time.time()

    queries = {
        "pipeline":   _sql_pipeline(pid),
        "cb":         _sql_cb_scorecard(pid),
        "courses":    SQL_COURSES,
        "projects":   _sql_project_changes(pid),
        "pauses":     _sql_pause_events(pid),
        "activations": _sql_activations(pid),
        "reviewers":  _sql_reviewers(pid),
    }

    results: dict[str, Any] = {}
    errors: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=7) as pool:
        futs = {pool.submit(lib.run_query, sql, key): name for name, sql in queries.items()}
        for fut in as_completed(futs):
            name = futs[fut]
            try:
                results[name] = fut.result()
            except Exception as e:
                errors[name] = str(e)[:160]
                results[name] = {"rows": []}

    pipe_data = results["pipeline"]
    cb_data   = results["cb"]
    courses_data    = results["courses"]
    projects_data   = results["projects"]
    pauses_data     = results["pauses"]
    activations_data = results["activations"]
    reviewers_data   = results["reviewers"]

    # ----- Pipeline aggregation -----
    pipeline: dict[str, dict[str, Any]] = {
        L: {"pending": 0, "paused": 0, "completed": 0, "canceled": 0,
            "oldest_pending_hours": None, "oldest_paused_hours": None}
        for L in LAYERS
    }
    for r in pipe_data["rows"]:
        L = r.get("LAYER") or ""
        st = r.get("HN_STATUS") or ""
        n = int(r.get("N") or 0)
        if L not in pipeline:
            pipeline[L] = {"pending": 0, "paused": 0, "completed": 0, "canceled": 0,
                           "oldest_pending_hours": None, "oldest_paused_hours": None}
        pipeline[L][st] = n
        if st == "pending":
            pipeline[L]["oldest_pending_hours"] = _hours_since(r.get("OLDEST_CREATED"))
        if st == "paused":
            pipeline[L]["oldest_paused_hours"] = _hours_since(r.get("OLDEST_CREATED"))

    # ----- CB scorecard: collect rows + harvest tag IDs for resolution -----
    cb_rows = cb_data["rows"]
    all_tag_ids: set[str] = set()
    for r in cb_rows:
        try:
            tags = json.loads(r.get("TAGS_JSON") or "[]")
        except (json.JSONDecodeError, TypeError):
            tags = []
        # Tags are ObjectId strings in an array
        if isinstance(tags, list):
            for t in tags:
                if isinstance(t, str) and len(t) == 24:
                    all_tag_ids.add(t)

    # Resolve tag names in batch (only if there are tags to resolve)
    tag_id_to_name: dict[str, str] = {}
    if all_tag_ids:
        in_list = ",".join(f"'{t}'" for t in all_tag_ids)
        sql = f"SELECT _id::STRING AS id, name FROM public.tags WHERE _id IN ({in_list})"
        try:
            d = lib.run_query(sql, key, timeout=20)
            for r in d["rows"]:
                tag_id_to_name[r["ID"]] = r.get("NAME") or ""
        except Exception:
            pass  # tag-name resolution is best-effort; tier column will be blank

    # Group courses by user_id — keep all rows including in-progress / failed
    courses_by_user: dict[str, list[dict]] = {}
    for r in courses_data["rows"]:
        uid = r.get("USER_ID")
        if not uid: continue
        courses_by_user.setdefault(uid, []).append({
            "name":         r.get("COURSE_NAME") or "(unnamed)",
            "status":       r.get("STATUS") or "",
            "completed_at": (r.get("COMPLETED_AT") or "")[:10],
            "rating":       r.get("RATING"),
        })

    # Compute rendered scorecard rows
    cbs = []
    for r in cb_rows:
        try:
            tag_ids = json.loads(r.get("TAGS_JSON") or "[]") or []
        except (json.JSONDecodeError, TypeError):
            tag_ids = []
        tag_names = [tag_id_to_name.get(t, "") for t in tag_ids if isinstance(t, str)]
        tag_names = [t for t in tag_names if t]

        # Heuristic: is this CB primarily on this project?
        chosen = (r.get("CHOSEN_PROJECT") or "").lower()
        is_primary_project = pid in chosen

        uid = r.get("USER_ID")
        cb_courses = courses_by_user.get(uid, [])
        passed = [c for c in cb_courses if (c["status"] or "").lower() == "pass"]
        cbs.append({
            "user_id":          uid,
            "cb_tag":           _cb_short(r.get("EMAIL")),
            "email":            r.get("EMAIL") or "",
            "country":          r.get("COUNTRY") or "",
            "tier":             _pick_tier_tag(tag_names),
            "is_primary_project": is_primary_project,
            "tasks_7d":         int(r.get("TASKS_7D") or 0),
            "tasks_30d":        int(r.get("TASKS_30D") or 0),
            "last_activity":    (r.get("LAST_ACTIVITY") or "")[:19],
            "activated_at":     (r.get("ACTIVATED_AT") or "")[:10],
            "tags_count":       len(tag_names),
            "tags_sample":      tag_names[:6],
            "courses_passed":   len(passed),
            "courses_total":    len(cb_courses),
            "courses":          cb_courses,
        })

    # Build the event feed: merge activations, course passes, project changes, pause events
    # Each event has: ts (ISO), kind (str), label (str), cb_tag (optional), cb_email (optional)
    events: list[dict] = []
    cb_tag_by_uid = {c["user_id"]: (c["cb_tag"], c["email"]) for c in cbs if c.get("user_id")}

    # Resolve operator IDs (assigned_by, moved_away_by) to emails — small follow-up query.
    operator_ids: set[str] = set()
    for r in projects_data["rows"]:
        for fld in ("ASSIGNED_BY_ID", "MOVED_AWAY_BY_ID"):
            v = r.get(fld)
            if isinstance(v, str) and len(v) == 24:
                operator_ids.add(v)
    operator_email: dict[str, str] = {}
    if operator_ids:
        in_list = ",".join(f"'{x}'" for x in operator_ids)
        try:
            d = lib.run_query(
                f"SELECT _id::STRING AS id, email FROM public.users WHERE _id IN ({in_list})",
                key, timeout=20,
            )
            for r in d["rows"]:
                operator_email[r["ID"]] = r.get("EMAIL") or ""
        except Exception:
            pass

    # Helper for cb_tag/email tuple lookup (falls back to a fresh hash if uid not in scorecard)
    def _tag_email(uid: str | None, fallback_email: str = "") -> tuple[str, str]:
        if uid and uid in cb_tag_by_uid:
            return cb_tag_by_uid[uid]
        return (_cb_short(fallback_email or uid or ""), fallback_email or "")

    # Pause events removed from UI surface (noisy, not actionable on this dashboard).
    # The pause data is still pulled in fetch_snapshot for legacy callers but not surfaced.

    # Activations
    for r in activations_data["rows"]:
        uid = r.get("USER_ID")
        tag = (cb_tag_by_uid.get(uid, (_cb_short(r.get("EMAIL")), r.get("EMAIL") or ""))[0]
               if uid else _cb_short(r.get("EMAIL")))
        country = r.get("COUNTRY") or "?"
        events.append({
            "ts": r.get("ACTIVATED_AT") or "",
            "kind": "activation",
            "label": f"{tag} took first Thoth task ({country})",
            "cb_tag": tag,
            "cb_email": r.get("EMAIL") or "",
        })

    # Course passes (only show pass events; status='pass' with completed_at non-null)
    for r in courses_data["rows"]:
        if (r.get("STATUS") or "").lower() != "pass":
            continue
        completed = r.get("COMPLETED_AT") or ""
        if not completed: continue
        try:
            ts_epoch = _parse_iso_to_epoch(completed)
            if ts_epoch is None: continue
            if ts_epoch < time.time() - 30 * 86400: continue  # outside 14d window
        except Exception:
            continue
        uid = r.get("USER_ID")
        info = cb_tag_by_uid.get(uid)
        tag = info[0] if info else _cb_short(uid)
        rating = r.get("RATING")
        rating_str = f" · rating {rating}" if rating not in (None, 0) else ""
        events.append({
            "ts": completed,
            "kind": "course_pass",
            "label": f"{tag} passed {r.get('COURSE_NAME') or 'course'}{rating_str}",
            "cb_tag": tag,
        })

    # Project assignments / unassignments — the SQL emits one row per Thoth flip.
    now_epoch = time.time()
    for r in projects_data["rows"]:
        kind = r.get("EVENT_KIND") or ""
        if kind not in ("ASSIGN", "UNASSIGN"): continue
        uid = r.get("USER_ID")
        info = cb_tag_by_uid.get(uid)
        tag = info[0] if info else _cb_short(r.get("EMAIL"))
        cap = r.get("CAPACITY_REQUEST_ID") or ""
        cap_str = f" (cap req {cap})" if cap else ""
        ts = r.get("EVENT_TIME") or ""
        if kind == "ASSIGN":
            events.append({
                "ts": ts,
                "kind": "project_assigned",
                "label": f"{tag} assigned to Thoth ({r.get('ASSIGNMENT_TYPE') or 'manual'}){cap_str}",
                "cb_tag": tag,
            })
        else:  # UNASSIGN
            events.append({
                "ts": ts,
                "kind": "project_unassigned",
                "label": f"{tag} unassigned from Thoth{cap_str}",
                "cb_tag": tag,
            })

    # Sort newest first; cap at 100
    events.sort(key=lambda e: e["ts"] or "", reverse=True)
    events = events[:100]

    # ─── Movements: flat detailed table for CSV export ──────────────────────
    # Columns: type, when, cb_tag, email, country, tier, details, by
    movements: list[dict] = []
    cb_country = {c["user_id"]: (c.get("country") or "") for c in cbs if c.get("user_id")}
    cb_tier    = {c["user_id"]: (c.get("tier") or "")    for c in cbs if c.get("user_id")}

    # Project Thoth-flip events — one row per ASSIGN/UNASSIGN flip
    for r in projects_data["rows"]:
        kind = r.get("EVENT_KIND") or ""
        if kind not in ("ASSIGN", "UNASSIGN"): continue
        uid = r.get("USER_ID")
        tag, email = _tag_email(uid, r.get("EMAIL") or "")
        cap = r.get("CAPACITY_REQUEST_ID") or ""
        atype = r.get("ASSIGNMENT_TYPE") or "manual"
        ev_t = r.get("EVENT_TIME") or ""
        prev_t = r.get("PREV_EVENT_TIME") or ""

        if kind == "ASSIGN":
            details = f"type={atype}" + (f"; cap={cap}" if cap else "")
            by_op = operator_email.get(r.get("ASSIGNED_BY_ID") or "", "")
        else:  # UNASSIGN
            # Days on Thoth = current event time minus previous state's start (rough)
            cur_ep = _parse_iso_to_epoch(ev_t)
            prev_ep = _parse_iso_to_epoch(prev_t) if prev_t else None
            duration_days = ""
            if cur_ep is not None and prev_ep is not None:
                duration_days = f"{(cur_ep - prev_ep)/86400:.1f}d"
            bits = []
            if duration_days: bits.append(f"on Thoth ≥ {duration_days}")
            if cap: bits.append(f"cap={cap}")
            details = "; ".join(bits)
            by_op = (operator_email.get(r.get("MOVED_AWAY_BY_ID") or "", "")
                     or operator_email.get(r.get("ASSIGNED_BY_ID") or "", ""))

        movements.append({
            "type":    kind,
            "when":    ev_t[:19],
            "cb_tag":  tag,
            "email":   email,
            "country": cb_country.get(uid, ""),
            "tier":    cb_tier.get(uid, ""),
            "details": details,
            "by":      by_op,
        })

    # Activations
    for r in activations_data["rows"]:
        uid = r.get("USER_ID")
        tag, email = _tag_email(uid, r.get("EMAIL") or "")
        movements.append({
            "type":     "ACTIVATE",
            "when":     (r.get("ACTIVATED_AT") or "")[:19],
            "cb_tag":   tag,
            "email":    email,
            "country":  r.get("COUNTRY") or cb_country.get(uid, ""),
            "tier":     cb_tier.get(uid, ""),
            "details":  "first Thoth attempt",
            "by":       "",
        })

    # Course completions (status='pass') in last 14d
    for r in courses_data["rows"]:
        if (r.get("STATUS") or "").lower() != "pass": continue
        completed = r.get("COMPLETED_AT") or ""
        if not completed: continue
        ep = _parse_iso_to_epoch(completed)
        if ep is None or now_epoch - ep > 30 * 86400: continue
        uid = r.get("USER_ID")
        tag, email = _tag_email(uid)
        rating = r.get("RATING")
        rating_str = f"; rating={rating}" if rating not in (None, 0) else ""
        movements.append({
            "type":     "COURSE_PASS",
            "when":     completed[:19],
            "cb_tag":   tag,
            "email":    email,
            "country":  cb_country.get(uid, ""),
            "tier":     cb_tier.get(uid, ""),
            "details":  f"course={r.get('COURSE_NAME') or ''}{rating_str}",
            "by":       "",
        })

    # Pause-as-movement rows removed: pause is queue-level noise without CB context
    # and not actionable from this dashboard.

    movements.sort(key=lambda m: m["when"] or "", reverse=True)

    # ─── Dedicated Unassignments table ────────────────────────────────────
    # One row per unassign event in the last 14d, with richer columns than the
    # generic Movements view: assigned_at + unassigned_at + duration + last
    # Thoth activity + tasks count.
    cb_last_activity = {c["user_id"]: c.get("last_activity", "") for c in cbs if c.get("user_id")}
    cb_tasks_30d     = {c["user_id"]: c.get("tasks_30d", 0)      for c in cbs if c.get("user_id")}
    cb_courses       = {c["user_id"]: f"{c.get('courses_passed',0)}/{c.get('courses_total',0)}"
                         for c in cbs if c.get("user_id")}
    unassignments: list[dict] = []
    for r in projects_data["rows"]:
        if r.get("EVENT_KIND") != "UNASSIGN":
            continue
        ev_t = r.get("EVENT_TIME") or ""
        prev_t = r.get("PREV_EVENT_TIME") or ""
        ep = _parse_iso_to_epoch(ev_t)
        if ep is None or now_epoch - ep > 30 * 86400:
            continue
        uid = r.get("USER_ID")
        tag, email = _tag_email(uid, r.get("EMAIL") or "")
        prev_ep = _parse_iso_to_epoch(prev_t) if prev_t else None
        days = f"{(ep - prev_ep)/86400:.1f}" if prev_ep is not None else ""
        unassignments.append({
            "unassigned_at":  ev_t[:19],
            "assigned_at":    (prev_t or "")[:19],
            "days_active":  days,                # ≥ this — actually since previous-state-start
            "cb_tag":         tag,
            "email":          email,
            "country":        cb_country.get(uid, "") or "",
            "tier":           cb_tier.get(uid, "") or "",
            "assignment_type": r.get("ASSIGNMENT_TYPE") or "",
            "capacity_req":   r.get("CAPACITY_REQUEST_ID") or "",
            "moved_away_by":  (operator_email.get(r.get("MOVED_AWAY_BY_ID") or "", "")
                                or operator_email.get(r.get("ASSIGNED_BY_ID") or "", "")),
            "last_activity":  cb_last_activity.get(uid, ""),
            "tasks_30d":      cb_tasks_30d.get(uid, 0),
            "courses":        cb_courses.get(uid, ""),
        })
    unassignments.sort(key=lambda u: u["unassigned_at"] or "", reverse=True)

    # ─── Dedicated Assignments table ──────────────────────────────────────
    # One row per assignment event in the last 14d. Includes a "status" column
    # so you can see at a glance whether the CB is still on Thoth or already
    # got unassigned within the window.
    # Pre-compute UNASSIGN events per user — used to determine if an assignment
    # has already ended within the window
    unassign_after_assign: dict[tuple[str, str], str] = {}  # (uid, assign_iso) → unassign_iso
    for r in projects_data["rows"]:
        if r.get("EVENT_KIND") != "UNASSIGN":
            continue
        # The previous-state start for an UNASSIGN row IS the time Thoth was added
        # in the previous run — i.e., the matching assign event time.
        ua_uid = r.get("USER_ID")
        prev_t = r.get("PREV_EVENT_TIME") or ""
        if ua_uid and prev_t:
            unassign_after_assign[(ua_uid, prev_t)] = r.get("EVENT_TIME") or ""

    cb_activated = {c["user_id"]: c.get("activated_at", "") for c in cbs if c.get("user_id")}
    assignments: list[dict] = []
    for r in projects_data["rows"]:
        if r.get("EVENT_KIND") != "ASSIGN":
            continue
        ev_t = r.get("EVENT_TIME") or ""
        ep = _parse_iso_to_epoch(ev_t)
        if ep is None or now_epoch - ep > 30 * 86400:
            continue

        uid = r.get("USER_ID")
        tag, email = _tag_email(uid, r.get("EMAIL") or "")

        # Did a matching UNASSIGN happen later? Look it up.
        unassigned_at = unassign_after_assign.get((uid, ev_t), "")
        unassigned_ep = _parse_iso_to_epoch(unassigned_at) if unassigned_at else None

        if unassigned_ep is None:
            status = "still on Thoth"
            elapsed_days = (now_epoch - ep) / 86400
        else:
            status = f"unassigned after {(unassigned_ep - ep)/86400:.1f}d"
            elapsed_days = (unassigned_ep - ep) / 86400

        # First-time vs re-assignment heuristic
        first_attempt = cb_activated.get(uid, "")
        first_attempt_ep = _parse_iso_to_epoch(first_attempt) if first_attempt else None
        if first_attempt_ep is not None and first_attempt_ep < ep - 86400:
            onboarding_kind = "re-assignment"
        elif first_attempt_ep is not None:
            onboarding_kind = "first time"
        else:
            onboarding_kind = "no activity yet"

        assignments.append({
            "assigned_at":       ev_t[:19],
            "cb_tag":            tag,
            "email":             email,
            "country":           cb_country.get(uid, "") or "",
            "tier":              cb_tier.get(uid, "") or "",
            "assignment_type":   r.get("ASSIGNMENT_TYPE") or "",
            "capacity_req":      r.get("CAPACITY_REQUEST_ID") or "",
            "assigned_by":       operator_email.get(r.get("ASSIGNED_BY_ID") or "", ""),
            "status":            status,
            "days_elapsed":      f"{elapsed_days:.1f}",
            "onboarding":        onboarding_kind,
            "first_active_at":    first_attempt[:10] if first_attempt else "",
            "last_activity":     cb_last_activity.get(uid, ""),
            "tasks_30d":         cb_tasks_30d.get(uid, 0),
            "courses":           cb_courses.get(uid, ""),
        })
    assignments.sort(key=lambda a: a["assigned_at"] or "", reverse=True)

    # ─── Reviewers (L0/L10/L12 perms + activity) ───────────────────────────
    # FTE detection: emails matching +worker@*.scale.com, scale@scale.com, or
    # firstname.lastname@outlier.ai+outlier are FTE/Scale-internal.
    import re as _re
    _outlier_fte_re = _re.compile(r"^[a-z]+\.[a-z]+@outlier\.ai\+outlier$")

    def _is_fte(email: str | None) -> bool:
        if not email: return False
        e = email.lower()
        if "+worker@" in e and e.endswith("scale.com"): return True
        if e == "scale@scale.com": return True
        if _outlier_fte_re.match(e): return True
        return False

    reviewers: list[dict] = []
    for r in reviewers_data["rows"]:
        email = r.get("EMAIL") or ""
        uid = r.get("USER_ID") or ""
        permed_l0  = bool(r.get("PERMED_L0"))
        permed_l10 = bool(r.get("PERMED_L10"))
        permed_l12 = bool(r.get("PERMED_L12"))
        permed_attempt = bool(r.get("PERMED_ATTEMPT"))
        # Build "permed at" summary string
        permed_at = []
        if permed_attempt: permed_at.append("L-1")
        if permed_l0:      permed_at.append("L0")
        if permed_l10:     permed_at.append("L10")
        if permed_l12:     permed_at.append("L12")
        reviewers.append({
            "user_id":          uid,
            "cb_tag":           _cb_short(email),
            "email":            email,
            "country":          r.get("COUNTRY") or "",
            "worker_status":    r.get("WORKER_STATUS") or "",
            "is_fte":           _is_fte(email),
            "permed_l0":        permed_l0,
            "permed_l10":       permed_l10,
            "permed_l12":       permed_l12,
            "permed_attempt":   permed_attempt,
            "permed_at":        " ".join(permed_at) or "—",
            "disabled":         bool(r.get("DISABLED")),
            "suspended":        bool(r.get("SUSPENDED")),
            "can_review":       bool(r.get("CAN_REVIEW")),
            "passed_gate":      bool(r.get("PASSED_GATE")),
            "attempt_total":    int(r.get("ATTEMPT_TOTAL") or 0),
            "attempt_30d":      int(r.get("ATTEMPT_30D") or 0),
            "attempt_7d":       int(r.get("ATTEMPT_7D") or 0),
            "attempt_last":     (r.get("ATTEMPT_LAST") or "")[:19],
            "l0_total":         int(r.get("L0_TOTAL") or 0),
            "l0_30d":           int(r.get("L0_30D") or 0),
            "l0_7d":            int(r.get("L0_7D") or 0),
            "l0_last":          (r.get("L0_LAST") or "")[:19],
            "l10_total":        int(r.get("L10_TOTAL") or 0),
            "l10_30d":          int(r.get("L10_30D") or 0),
            "l10_7d":           int(r.get("L10_7D") or 0),
            "l10_last":         (r.get("L10_LAST") or "")[:19],
            "l12_total":        int(r.get("L12_TOTAL") or 0),
            "l12_30d":          int(r.get("L12_30D") or 0),
            "l12_7d":           int(r.get("L12_7D") or 0),
            "l12_last":         (r.get("L12_LAST") or "")[:19],
        })

    # Sort: anyone who reviewed L0/L10/L12 in last 30d first (by total reviews 30d desc),
    # then permed-but-dormant, then everything else.
    def _rev_sort_key(rv):
        rev_30d = rv["l0_30d"] + rv["l10_30d"] + rv["l12_30d"]
        is_active = rev_30d > 0
        is_permed_review = rv["permed_l0"] or rv["permed_l10"] or rv["permed_l12"]
        return (
            not is_active,                   # active first
            not is_permed_review,            # then permed-but-dormant
            -rev_30d,                        # most reviews first
            -(rv["l0_30d"] + rv["l10_30d"] + rv["l12_30d"] + rv["attempt_30d"]),
            (rv["email"] or "").lower(),
        )
    reviewers.sort(key=_rev_sort_key)

    # Reviewer summary cards
    reviewer_summary = {
        "permed_l0_total":     sum(1 for rv in reviewers if rv["permed_l0"] and not rv["disabled"] and not rv["suspended"]),
        "permed_l10_total":    sum(1 for rv in reviewers if rv["permed_l10"] and not rv["disabled"] and not rv["suspended"]),
        "permed_l12_total":    sum(1 for rv in reviewers if rv["permed_l12"] and not rv["disabled"] and not rv["suspended"]),
        "active_l0_30d":       sum(1 for rv in reviewers if rv["l0_30d"] > 0),
        "active_l10_30d":      sum(1 for rv in reviewers if rv["l10_30d"] > 0),
        "active_l12_30d":      sum(1 for rv in reviewers if rv["l12_30d"] > 0),
        "active_l0_7d":        sum(1 for rv in reviewers if rv["l0_7d"] > 0),
        "fte_active_l0_30d":   sum(1 for rv in reviewers if rv["l0_30d"] > 0 and rv["is_fte"]),
        "cb_active_l0_30d":    sum(1 for rv in reviewers if rv["l0_30d"] > 0 and not rv["is_fte"]),
        "permed_l0_dormant":   sum(1 for rv in reviewers if rv["permed_l0"] and rv["l0_30d"] == 0
                                                            and not rv["disabled"] and not rv["suspended"]),
    }

    elapsed_ms = int((time.time() - started) * 1000)
    return {
        "as_of":     time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "elapsed_ms": elapsed_ms,
        "errors":     errors,
        "pipeline":   pipeline,
        "cbs":        cbs,
        "events":     events,
        "movements":  movements,
        "unassignments": unassignments,
        "assignments":   assignments,
        "reviewers":     reviewers,
        "reviewer_summary": reviewer_summary,
    }

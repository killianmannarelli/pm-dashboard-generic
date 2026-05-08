#!/usr/bin/env python3
"""PM Dashboard — generic, project-agnostic.

Project_id is supplied at runtime via `?project=<24-char hex>` on every endpoint.
Validated against the Mongo ObjectId regex before SQL interpolation.

Endpoints:
    GET  /                       — main UI
    GET  /healthz                — liveness probe
    GET  /project-info?project=  — project metadata + auto-detected layer shape
    GET  /<tab>?project=         — tab data, project-scoped, 60-600s cached
"""
from __future__ import annotations
import os, sys, threading, time, traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lib  # noqa: E402
import pm   # noqa: E402

try:
    from flask import Flask, render_template, request, jsonify
except ImportError:
    sys.stderr.write("ERROR: Flask is not installed.\n")
    sys.exit(2)

app = Flask(__name__)

# Per-project caches: keyed on (cache_name, project_id) so projects don't
# share each other's data.
_cache: dict[tuple[str, str], tuple[float, dict]] = {}
_cache_lock = threading.Lock()
_DEFAULT_TTL = {
    "snapshot": 60, "trends": 300, "stuck": 90, "layer_flow": 300,
    "layer_aht": 600, "qc": 600, "reporting": 300, "funnel": 600,
    "cohort": 600, "ssot": 120, "project_info": 3600,
}


def get_redash_key() -> str:
    return os.environ.get("REDASH_KEY", "")


def _validated_project():
    """Read ?project=... from request, validate. Returns (pid, None) on success
    or (None, Flask error response tuple) on failure."""
    raw = request.args.get("project") or ""
    try:
        return lib.validate_project_id(raw), None
    except ValueError as e:
        return None, (jsonify({"error": str(e)}), 400)


def _cached(cache_name: str, pid: str, ttl: int, fn):
    """Run fn() if cache miss/forced, return whatever fn returns. Caches per
    (cache_name, project_id). Reads `force=1` from request.args."""
    force = request.args.get("force") == "1"
    now = time.time()
    key = (cache_name, pid)
    with _cache_lock:
        hit = _cache.get(key)
        if not force and hit and (now - hit[0] < ttl):
            return jsonify({**hit[1], "cached": True})
    try:
        data = fn()
    except Exception as e:
        traceback.print_exc()
        return jsonify({"error": f"{cache_name} failed: {e}"}), 500
    with _cache_lock:
        _cache[key] = (now, data)
    return jsonify({**data, "cached": False})


@app.route("/healthz")
def healthz():
    return jsonify({"ok": True, "redash_key_present": bool(get_redash_key())})


@app.route("/")
def index():
    return render_template("pm.html",
                           redash_key_present=bool(get_redash_key()))


@app.route("/project-info")
def project_info():
    """Project metadata + auto-detected pipeline layers. Cached 1h per project."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("project_info", pid, _DEFAULT_TTL["project_info"],
                   lambda: lib.fetch_project_info(pid, key))


@app.route("/snapshot")
def snapshot():
    """Pipeline state + CB scorecard, cached 60s."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("snapshot", pid, _DEFAULT_TTL["snapshot"],
                   lambda: pm.fetch_snapshot(pid, key))


@app.route("/trends")
def trends():
    """30-day daily time-series — throughput / activations / pauses. Cached 300s."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("trends", pid, _DEFAULT_TTL["trends"],
                   lambda: pm.fetch_trends(pid, key))


@app.route("/cb/<user_id>")
def cb_details(user_id):
    """Per-CB drill-down. Cached 60s per (project, user_id)."""
    if not user_id or len(user_id) != 24:
        return jsonify({"error": "user_id must be a 24-char ObjectId"}), 400
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached(f"cb_{user_id}", pid, _DEFAULT_TTL["snapshot"],
                   lambda: pm.fetch_cb_details(user_id, pid, key))


@app.route("/digest/brief")
def digest_brief():
    """Standup brief — Markdown + Slack flavors derived from /snapshot + /trends.
    No new Snowflake hit; pure presentation on top of cached fetches."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    try:
        snap = pm.fetch_snapshot(pid, key)
        tr   = pm.fetch_trends(pid, key)
    except Exception as e:
        traceback.print_exc()
        return jsonify({"error": f"Brief failed: {e}"}), 500
    md, slack = pm.build_standup_brief(snap, tr)
    return jsonify({"markdown": md, "slack": slack, "as_of": snap.get("as_of")})


@app.route("/stuck")
def stuck():
    """Stuck humannodes (pending >=24h). Cached 90s."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("stuck", pid, _DEFAULT_TTL["stuck"],
                   lambda: pm.fetch_stuck(pid, key))


@app.route("/layer-flow")
def layer_flow():
    """Daily layer entry counts grouped by status, last 14d. Cached 300s."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("layer_flow", pid, _DEFAULT_TTL["layer_flow"],
                   lambda: pm.fetch_layer_flow(pid, key))


@app.route("/layer-aht")
def layer_aht():
    """Per-layer handle-time (P50/P90/mean) over 14d + 30d. Cached 600s."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("layer_aht", pid, _DEFAULT_TTL["layer_aht"],
                   lambda: pm.fetch_layer_aht(pid, key))


@app.route("/qc")
def qc():
    """QC defects (last 90d) — per-CB PDR + per-dimension breakdown. Cached 600s."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("qc", pid, _DEFAULT_TTL["qc"],
                   lambda: pm.fetch_qc(pid, key))


@app.route("/reporting")
def reporting():
    """Reporting tab: routing-based pass/kick metrics. Cached 300s."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("reporting", pid, _DEFAULT_TTL["reporting"],
                   lambda: pm.fetch_reporting(pid, key))


@app.route("/funnel")
def funnel():
    """4-stage funnel: Course Pass → Activated → Active 7d → Trusted/Reviewer.
    Cached 600s (slowest-moving)."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("funnel", pid, _DEFAULT_TTL["funnel"],
                   lambda: pm.fetch_funnel(pid, key))


@app.route("/wow")
def wow():
    """Week-over-week snapshot for the Friday customer-update ritual."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    try:
        snap = pm.fetch_snapshot(pid, key)
        tr = pm.fetch_trends(pid, key)
    except Exception as e:
        traceback.print_exc()
        return jsonify({"error": f"WoW failed: {e}"}), 500
    return jsonify(pm.build_wow_snapshot(snap, tr))


@app.route("/cohort")
def cohort():
    """Activation-cohort retention grid — N weekly cohorts × M weeks-since.
    Cached 600s (slowest-moving series; week-grain). Cell value = % of
    cohort with ≥1 attempt in that week."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("cohort", pid, _DEFAULT_TTL["cohort"],
                   lambda: pm.fetch_cohort(pid, key))


@app.route("/ssot")
def ssot():
    """Contributor SSOT — active CBs joined with GQA + daily throughput.
    Cached 120s (heavier query)."""
    key = get_redash_key()
    if not key:
        return jsonify({"error": "REDASH_KEY env var not set on server"}), 400
    pid, err = _validated_project()
    if err:
        return err
    return _cached("ssot", pid, _DEFAULT_TTL["ssot"],
                   lambda: pm.fetch_ssot(pid, key))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8767"))
    if not get_redash_key():
        sys.stderr.write("⚠️  REDASH_KEY not set — every fetch will fail.\n")
    print(f"PM Dashboard (generic) running on http://localhost:{port}")
    app.run(host="127.0.0.1", port=port, debug=False)

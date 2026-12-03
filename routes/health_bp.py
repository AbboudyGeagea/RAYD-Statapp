from flask import Blueprint, jsonify

health_bp = Blueprint("health", __name__)


@health_bp.route("/health")
def health():
    """The app answers. No database query: cheap enough for any monitor to call often."""
    from utils.version import version_info
    return jsonify({"status": "ok", "service": "rayd-statapp", **version_info()})


@health_bp.route("/readiness")
def readiness():
    """The checks of the System status page (utils/system_health.py), state only.

    Open without signing in (an external monitor calls it), so it says which check is in which
    state and nothing more: no detail, no path, no count. 503 while any check has failed.
    """
    from utils.system_health import overall, run_checks
    checks = run_checks()
    state = overall(checks)
    return jsonify({
        "status": {"ok": "ready", "warn": "degraded", "fail": "not_ready"}[state],
        "checks": {c["key"]: c["level"] for c in checks if c["level"] != "info"},
    }), (503 if state == "fail" else 200)

# routes/report_registry.py
"""
Central registry for all report modules.

To add a new report (e.g. report 40):
  1. Create routes/report_40.py with blueprint, view function, and export function
  2. At the bottom of report_40.py, add:
       from routes.report_registry import register_report
       register_report(40, report_40_bp, report_40, export_report_40)
  3. That's it. No other files need to change.

The registry is consumed by:
  - routes/registry.py        → blueprint registration + license gating
  - routes/viewer_controller.py → report rendering + export dispatch
  - routes/auth_controller.py  → default report access for new users
"""

_REPORTS = {}  # {report_id: {"bp": blueprint, "view": fn, "export": fn}}


def can_open_report(user, report_id):
    """The rule /viewer/<id> applies (routes/viewer_controller.py): admin, or the report assigned
    to the account (report_access_control, enabled)."""
    if not getattr(user, 'is_authenticated', False):
        return False
    if user.role == 'admin':
        return True
    from db import ReportAccessControl
    return ReportAccessControl.query.filter_by(
        user_id=user.id, report_template_id=int(report_id), is_enabled=True).first() is not None


def register_report(report_id, blueprint, view_fn, export_fn=None, open_endpoints=()):
    """Register a report module. Called at import time by each report file.

    Every address of the report's blueprint needs the report's own access, checked here once for
    all of them (ported from LAUMC, 2026-12-19): /viewer/<id> checked it, but the same data at
    /report/<id>/... did not, so an account without the report could read it by URL.
    open_endpoints names the routes another page uses with its own rule (they check it).
    """
    _REPORTS[report_id] = {
        "bp": blueprint,
        "view": view_fn,
        "export": export_fn,
    }
    if getattr(blueprint, '_rayd_report_gate', None) is None:
        blueprint._rayd_report_gate = report_id
        exempt = frozenset(open_endpoints)

        @blueprint.before_request
        def _report_access():
            from flask import abort, current_app, request
            from flask_login import current_user
            if request.endpoint in exempt:
                return None
            if not current_user.is_authenticated:      # signed out: to the sign-in page, not a 403
                return current_app.login_manager.unauthorized()
            if not can_open_report(current_user, report_id):
                abort(403)
            return None


def get_all_reports():
    """Return dict of all registered reports: {id: {bp, view, export}}."""
    return _REPORTS


def get_report_ids():
    """Return sorted list of all registered report IDs."""
    return sorted(_REPORTS.keys())


def get_report(report_id):
    """Return a single report's registration, or None."""
    return _REPORTS.get(report_id)

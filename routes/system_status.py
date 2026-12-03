"""
routes/system_status.py — Administration > System status (support handover V3, V4, V7).

One page for the support staff: every health check with what to do (utils/system_health.py), who
receives the alert emails (utils/health_alerts.py) and the recent configuration changes with who
made them (utils/change_log.py, migration 0186). Settings capability (Super user, CHT,
Administrator), no licence: it is about RAYD itself, like the Email Server page.

  GET  /admin/system-status               the page
  POST /admin/system-status/alerts        save the recipients     {recipients: "a@x, b@x"}
  POST /admin/system-status/alerts/test   send the current state to them now
"""
import datetime as dt
import logging

from flask import Blueprint, abort, jsonify, render_template, request
from flask_login import current_user, login_required
from sqlalchemy import text

from utils.roles import can

logger = logging.getLogger("SYSTEM_STATUS")

system_status_bp = Blueprint('system_status', __name__)


def _require():
    if not can(current_user, 'settings'):
        abort(403)


def _changes():
    """Recent changes of the main database and of the site picked in the header, merged."""
    from db import db
    from utils import change_log, site_db
    rows = [dict(r, db='main') for r in change_log.recent(db.engine)]
    eng = site_db.current_engine()
    if eng is not db.engine:
        code = site_db.site_code(site_db.current_site_id()) or 'site'
        rows += [dict(r, db=code) for r in change_log.recent(eng)]
    rows.sort(key=lambda r: r['when'], reverse=True)
    return rows[:200]


@system_status_bp.route('/admin/system-status')
@login_required
def page():
    _require()
    from utils import health_alerts, system_health, worklist_email
    checks = system_health.run_checks()
    order = {'fail': 0, 'warn': 1, 'ok': 2, 'info': 3}
    counts = {lvl: sum(1 for c in checks if c['level'] == lvl) for lvl in order}
    try:
        changes = _changes()
    except Exception as e:
        logger.warning("recent changes not read: %s", e)
        changes = []
    state = health_alerts.load_state()
    return render_template(
        'system_status.html',
        checks=checks, counts=counts, overall=system_health.overall(checks),
        checked_at=dt.datetime.now(), changes=changes,
        recipients=', '.join(health_alerts.recipients()),
        mail_ready=worklist_email.is_ready(health_alerts.mail_config()),
        alert_state=state, daily_hour=health_alerts.daily_hour(),
    )


@system_status_bp.route('/admin/system-status/alerts', methods=['POST'])
@login_required
def save_alerts():
    _require()
    from utils import health_alerts, site_db, worklist_email
    raw = (request.get_json(silent=True) or {}).get('recipients', '')
    try:
        to = worklist_email.clean_recipients(raw, health_alerts.mail_config()) if str(raw).strip() else []
    except worklist_email.ScheduleError as e:
        return jsonify({'status': 'error', 'message': str(e)}), 400
    from db import db
    with site_db.use_site(site_db.default_site_id()):
        db.session.execute(text("INSERT INTO settings (key, value) VALUES ('health_alert_recipients', :v) "
                                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"), {'v': ', '.join(to)})
        db.session.commit()
    return jsonify({'status': 'ok', 'recipients': to,
                    'message': f"Alerts go to {', '.join(to)}." if to else 'Alert emails are off.'})


@system_status_bp.route('/admin/system-status/alerts/test', methods=['POST'])
@login_required
def test_alert():
    _require()
    from utils import health_alerts, system_health, worklist_email
    now = dt.datetime.now()
    checks = system_health.run_checks(now)
    problems = [c for c in checks if c['level'] in ('warn', 'fail')]
    subject, body, html_body = health_alerts.compose(checks, [], [], True, now)
    subject = 'TEST — ' + subject
    try:
        to = health_alerts.send(subject, body, html_body)
    except (worklist_email.ScheduleError, Exception) as e:
        return jsonify({'status': 'error', 'message': str(e)}), 400
    return jsonify({'status': 'ok', 'message': f"Sent to {', '.join(to)} ({len(problems)} open problem(s))."})

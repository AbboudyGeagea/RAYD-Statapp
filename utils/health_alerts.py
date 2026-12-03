"""
utils/health_alerts.py — alert emails from the health checks (support handover V4).

Every 15 minutes (app.py job 'health_alerts', main database) the checks of utils/system_health.py
run. An email goes to the recipients set on Administration > System status when:
  - a check gets worse (OK → warning, or anything → failed): "needs attention", with what to do;
  - a check that was a warning or failed is OK again: "back to normal";
  - once a day after RAYD_HC_DAILY_HOUR (default 7, hospital time): the daily check, "all OK" or
    the open problems — so silence never means "the alerts stopped".
A problem that stays is not sent again until the next daily check. Nothing is sent while no
recipient is set or the mail server (Administration > Email Server, main database) is not ready.
If a send fails, the state is kept as it was, so the next run tries again.

Settings (main database): health_alert_recipients (comma separated, allowed domains only),
health_alert_state (JSON: levels last sent, date of the last daily check, last result).
"""
import datetime as dt
import html
import json
import logging
import os

from sqlalchemy import text

from utils import system_health

logger = logging.getLogger("HEALTH_ALERTS")

RANK = {'ok': 0, 'info': 0, 'warn': 1, 'fail': 2}
WORD = {'ok': 'OK', 'info': 'info', 'warn': 'warning', 'fail': 'FAILED'}
COLOR = {'ok': '#059669', 'info': '#64748b', 'warn': '#d97706', 'fail': '#dc2626'}


def daily_hour():
    try:
        return int(os.environ.get('RAYD_HC_DAILY_HOUR', '7'))
    except ValueError:
        return 7


def instance_name():
    return os.environ.get('RAYD_INSTANCE_NAME', 'RAYD')


# ── settings, on the main database ───────────────────────────────────────────

def _main():
    from db import db
    return db.engine


def _get(key):
    with _main().connect() as c:
        return c.execute(text("SELECT value FROM settings WHERE key = :k"), {'k': key}).scalar()


def _set(conn, key, value):
    conn.execute(text("INSERT INTO settings (key, value) VALUES (:k, :v) "
                      "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"), {'k': key, 'v': value})


def recipients():
    raw = _get('health_alert_recipients') or ''
    return [a.strip() for a in raw.split(',') if a.strip()]


def load_state():
    try:
        return json.loads(_get('health_alert_state') or '{}')
    except ValueError:
        return {}


def save_state(state, conn=None):
    value = json.dumps(state, default=str)
    if conn is not None:
        _set(conn, 'health_alert_state', value)
        return
    with _main().begin() as c:
        _set(c, 'health_alert_state', value)


def mail_config():
    """The main database's mail server, also when called inside a request on another site."""
    from utils import site_db, worklist_email
    with site_db.use_site(site_db.default_site_id()):
        return worklist_email.mail_config()


# ── the message ──────────────────────────────────────────────────────────────

def compose(checks, worse, better, daily, now):
    problems = [c for c in checks if c['level'] in ('warn', 'fail')]
    n = len(problems)
    name = instance_name()
    if worse:
        subject = f"{name}: {len(worse)} problem{'s' if len(worse) > 1 else ''} need{'' if len(worse) > 1 else 's'} attention"
    elif better and not problems:
        subject = f"{name}: back to normal"
    elif better:
        subject = f"{name}: {len(better)} problem{'s' if len(better) > 1 else ''} solved, {n} still open"
    elif n:
        subject = f"{name} daily check: {n} open problem{'s' if n > 1 else ''}"
    else:
        subject = f"{name} daily check: all OK"

    lines, rows = [], []
    lines.append(f"{name} health, {now:%d/%m/%Y %H:%M}.")
    if worse:
        lines.append('\nNEEDS ATTENTION')
        for c in worse:
            lines.append(f"- {c['label']}: {WORD[c['level']]}, {c['detail']}\n  What to do: {c['fix']}")
    if better:
        lines.append('\nBACK TO NORMAL')
        for c in better:
            lines.append(f"- {c['label']}: {c['detail']}")
    still = [c for c in problems if c not in worse]
    if still:
        lines.append('\nSTILL OPEN')
        for c in still:
            lines.append(f"- {c['label']}: {WORD[c['level']]}, {c['detail']}\n  What to do: {c['fix']}")
    if daily and not problems:
        lines.append('\nEvery check is OK.')
    lines.append('\nAll checks: Administration > System status in RAYD. On the server: '
                 'sudo bash /opt/rayd/scripts/healthcheck.sh')
    body = '\n'.join(lines)

    for c in checks:
        if c['level'] == 'info':
            continue
        fix = f"<div style='color:#475569;font-size:12px'>{html.escape(c['fix'])}</div>" \
            if c['level'] in ('warn', 'fail') and c['fix'] else ''
        rows.append(
            f"<tr><td style='padding:6px 10px;color:{COLOR[c['level']]};font-weight:700'>{WORD[c['level']]}</td>"
            f"<td style='padding:6px 10px;font-weight:600'>{html.escape(c['label'])}</td>"
            f"<td style='padding:6px 10px'>{html.escape(c['detail'])}{fix}</td></tr>")
    head = ''
    if worse:
        head = "<p style='color:#dc2626;font-weight:700'>Needs attention: " + \
               html.escape(', '.join(c['label'] for c in worse)) + '</p>'
    if better:
        head += "<p style='color:#059669;font-weight:700'>Back to normal: " + \
                html.escape(', '.join(c['label'] for c in better)) + '</p>'
    html_body = (
        f"<div style='font-family:Segoe UI,Arial,sans-serif;font-size:14px;color:#0f172a'>"
        f"<p><b>{html.escape(name)}</b> health, {now:%d/%m/%Y %H:%M}.</p>{head}"
        f"<table style='border-collapse:collapse;border:1px solid #e2e8f0'>{''.join(rows)}</table>"
        f"<p style='color:#64748b;font-size:12px'>All checks: Administration &gt; System status in RAYD. "
        f"On the server: sudo bash /opt/rayd/scripts/healthcheck.sh</p></div>")
    return subject, body, html_body


def send(subject, body, html_body, to=None):
    from utils import worklist_email
    cfg = mail_config()
    if not worklist_email.is_ready(cfg):
        raise worklist_email.ScheduleError('the mail server is not set (Administration > Email Server)')
    to = worklist_email.clean_recipients(to if to is not None else recipients(), cfg)
    worklist_email.send_mail(cfg, to, subject, body, html=html_body)
    return to


# ── the job ──────────────────────────────────────────────────────────────────

def run(now=None, checks=None, sender=None):
    """One round. Returns what it did: 'off', 'quiet', or the subject sent."""
    now = now or dt.datetime.now()
    checks = checks if checks is not None else system_health.run_checks(now)
    state = load_state()
    before = state.get('levels') or {}
    levels = {c['key']: c['level'] for c in checks if c['level'] != 'info'}
    worse = [c for c in checks if RANK[c['level']] > RANK.get(before.get(c['key'], 'ok'), 0)]
    better = [c for c in checks if RANK.get(before.get(c['key'], 'ok'), 0) > 0 and RANK[c['level']] == 0]
    today = now.strftime('%Y-%m-%d')
    daily = now.hour >= daily_hour() and state.get('daily') != today

    state['last_run'] = now.strftime('%d/%m/%Y %H:%M')
    state['overall'] = system_health.overall(checks)
    if not recipients():
        state['levels'] = levels            # nobody to tell: start from today's state when set
        save_state(state)
        return 'off'
    if not (worse or better or daily):
        save_state(state)
        return 'quiet'
    subject, body, html_body = compose(checks, worse, better, daily, now)
    try:
        (sender or send)(subject, body, html_body)
    except Exception as e:
        logger.error("health alert not sent (%s): %s", subject, e)
        state['last_error'] = f"{now:%d/%m/%Y %H:%M} {e}"
        save_state(state)                   # levels unchanged: the next run tries again
        return 'error'
    state['levels'] = levels
    if daily:
        state['daily'] = today
    state['last_sent'] = f"{now:%d/%m/%Y %H:%M} {subject}"
    state.pop('last_error', None)
    save_state(state)
    logger.info("health alert sent: %s", subject)
    return subject

"""
utils/change_log.py — who changed what in the configuration (support handover V7, migration 0186).

The triggers of migration 0186 record a change to settings, devices, schedules, database
connections and BRAYN's lists only when the transaction names a person. This module names them:
just before each INSERT / UPDATE / DELETE sent while a signed-in user's request runs, it sets
rayd.user = "<id>:<username>" for that transaction only (set_config(..., true)). Not at the
start of the transaction: a request's transaction begins with loading that very user, before
anyone is known. Jobs, the ETL and copies made through raw connections name nobody, so they leave
no rows. Reads cost nothing extra.

Read back with recent(): System status page, "Recent changes".
"""
import json
import logging

from flask import g, has_request_context
from sqlalchemy import event, text

logger = logging.getLogger("CHANGE_LOG")

TABLE_LABELS = {
    'settings': 'Setting',
    'aetitle_modality_map': 'Device',
    'device_weekly_schedule': 'Device opening hours',
    'device_exceptions': 'Device closed / short day',
    'db_params': 'Database connection',
    'go_live_config': 'ETL start date',
    'brayn_rules': 'BRAYN rule',
    'brayn_placeholders': 'BRAYN placeholder list',
    'oru_diagnosis_vocabulary': 'ORU findings vocabulary',   # migration 0191: the critical tick
}


_WRITES = ('INSERT', 'UPDATE', 'DELETE')


def _who():
    """The signed-in user of this request, only once Flask-Login has loaded them (g._login_user):
    asking current_user here would load them, a query inside this very hook."""
    if not has_request_context():
        return None
    user = getattr(g, '_login_user', None)
    try:
        if user is not None and user.is_authenticated:
            return f"{user.id}:{user.username}"
    except Exception:
        return None
    return None


def install(engine):
    """Attach the hook to an engine (main and each site database)."""
    if getattr(engine, '_rayd_change_log', False):
        return
    engine._rayd_change_log = True

    @event.listens_for(engine, 'before_cursor_execute')
    def _name_the_user(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip()[:6].upper() not in _WRITES:
            return
        who = _who()
        if who:
            cursor.execute("SELECT set_config('rayd.user', %s, true)", (who,))


def _short(value, limit=80):
    if value is None:
        return ''
    s = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return s if len(s) <= limit else s[:limit - 1] + '…'


def describe(row):
    """One change in words: 'smtp_host: relay.old → relay.new'."""
    old, new = row['old_values'] or {}, row['new_values'] or {}
    if row['table_name'] == 'settings':
        if row['action'] == 'changed':
            return f"{_short(old.get('value'))} → {_short(new.get('value'))}"
        return _short((new or old).get('value'))
    if row['action'] == 'changed':
        return '; '.join(f"{k}: {_short(old.get(k), 40)} → {_short(new.get(k), 40)}" for k in new)
    body = new or old
    shown = {k: v for k, v in body.items() if k not in ('id', 'created_at', 'updated_at') and v not in (None, '')}
    return _short(', '.join(f"{k}={v}" for k, v in list(shown.items())[:6]), 160)


def recent(engine, limit=200):
    """The latest changes recorded in one database, newest first, as dicts for the page."""
    with engine.connect() as conn:
        if not conn.execute(text("SELECT to_regclass('public.config_change_log') IS NOT NULL")).scalar():
            return []
        rows = conn.execute(text("""
            SELECT changed_at, changed_by, table_name, action, row_key, old_values, new_values
              FROM public.config_change_log ORDER BY changed_at DESC, id DESC LIMIT :n
        """), {'n': limit}).mappings().all()
    out = []
    for r in rows:
        r = dict(r)
        out.append({
            'when': r['changed_at'],
            'who': (r['changed_by'] or '').split(':', 1)[-1],
            'what': TABLE_LABELS.get(r['table_name'], r['table_name']),
            'action': r['action'],
            'key': r['row_key'] or '',
            'detail': describe(r),
        })
    return out

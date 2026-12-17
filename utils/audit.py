"""
utils/audit.py — fire-and-forget system event logger.

Call log_event() from any route to write one audit row and immediately
commit its own transaction, independent of the caller's DB state.
Never raises — silently swallows errors so route handlers are unaffected.
"""


def log_event(action, category='system', resource_type=None, detail=None):
    try:
        from flask import request
        from flask_login import current_user
        from db import db, UserAuditLog

        actor = None
        try:
            if current_user.is_authenticated:
                actor = current_user.id
        except Exception:
            pass

        ip = None
        try:
            ip = request.remote_addr
        except Exception:
            pass

        db.session.add(UserAuditLog(
            actor_user_id=actor,
            action=action,
            event_category=category,
            resource_type=resource_type,
            detail=detail,
            ip_address=ip,
        ))
        db.session.commit()
    except Exception:
        # An audit entry that cannot be written must not break the page, but it must not
        # vanish unseen either (security review, 2026-12-14).
        import logging
        logging.getLogger(__name__).exception("audit entry %s (%s) not written", action, category)
        try:
            from db import db
            db.session.rollback()
        except Exception:
            pass


# ── refusals (security, 2026-12-17) ───────────────────────────────────────────
# A 403 is written once per account, address and 10 minutes: a page that polls an address it may
# not read would otherwise fill the log.
_DENIED_EVERY = 600
_denied_seen = {}


def log_denied(response):
    """Write an 'access_denied' entry for a 403 given to a signed-in account. Never raises.

    On its own connection to the main database, where the audit log lives: the refused request's
    own transaction is neither committed nor touched."""
    if response.status_code != 403:
        return
    import json
    import logging
    import time
    try:
        from flask import request
        from flask_login import current_user
        from sqlalchemy import text
        from db import db
        if not current_user.is_authenticated:
            return
        now = time.time()
        key = (current_user.id, request.method, request.path)
        if now - _denied_seen.get(key, 0) < _DENIED_EVERY:
            return
        if len(_denied_seen) > 5000:
            _denied_seen.clear()
        _denied_seen[key] = now
        with db.engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO user_audit_log (actor_user_id, action, event_category, resource_type, detail, ip_address)
                VALUES (:u, 'access_denied', 'auth', :r, CAST(:d AS jsonb), :ip)"""),
                {'u': current_user.id, 'r': (request.endpoint or '')[:50], 'ip': request.remote_addr,
                 'd': json.dumps({'method': request.method, 'path': request.path[:200]})})
    except Exception:
        logging.getLogger(__name__).exception("refusal not written to the audit log")

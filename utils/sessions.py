"""
utils/sessions.py — is this signed-in request a session RAYD opened? (security, ported from LAUMC
2026-12-19; docs/SECURITY_PORTING.md sections 1 and 2 on the LAUMC branch)

The session cookie is only signed: whoever knows SECRET_KEY can write one naming any account, and
install.sh ships the same key to every site. active_sessions is what RAYD itself recorded at
sign-in, so a request counts as signed in only when its cookie carries the id of a row there, of
that same account. Until now a cookie WITHOUT an id was let through, so a forged one was never
compared with anything.

A sign-in lasts LIFETIME from the moment it was made, used or not (7 days, the operator's choice
on LAUMC; it was Flask's 31, renewed by every request, so someone working every day never signed
in again). The cookie gets the same lifetime (app.py), but the cookie renews itself: the row's
login_time is what ends it. Times are UTC, as last_login is.
"""
from datetime import datetime, timedelta, timezone

LIFETIME = timedelta(days=7)


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def session_is_live(user_id, sid):
    """True when sid is a session RAYD opened for this account, nobody ended, and younger than
    LIFETIME. An expired one is removed."""
    if not sid or user_id is None:
        return False
    from db import active_sessions, db
    row = db.session.get(active_sessions, str(sid))
    if row is None or row.user_id != user_id:
        return False
    if row.login_time is not None and row.login_time < utc_now() - LIFETIME:
        try:
            db.session.delete(row)
            db.session.commit()
        except Exception:
            db.session.rollback()
        return False
    return True


def purge_expired():
    """Remove sessions older than LIFETIME (at each sign-in), so the licence's session count
    (max_sessions) counts no browser closed days ago. The caller commits."""
    from db import active_sessions
    active_sessions.query.filter(active_sessions.login_time < utc_now() - LIFETIME).delete(
        synchronize_session=False)

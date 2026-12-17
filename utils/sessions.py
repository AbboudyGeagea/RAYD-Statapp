"""
utils/sessions.py — is this signed-in request a session RAYD opened? (security, 2026-12-17)

The session cookie is only signed: whoever knows SECRET_KEY can write one naming any account.
active_sessions is what RAYD itself recorded at sign-in, so a request counts as signed in only
when its cookie carries the id of a row there, of that same account. Until 2026-12-17 a cookie
WITHOUT an id was let through, so a forged one was never compared with anything.
"""


def session_is_live(user_id, sid):
    """True when sid is a session RAYD opened for this account and nobody ended."""
    if not sid or user_id is None:
        return False
    from db import active_sessions, db
    row = db.session.get(active_sessions, str(sid))
    return row is not None and row.user_id == user_id

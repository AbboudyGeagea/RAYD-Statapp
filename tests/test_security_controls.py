"""
tests/test_security_controls.py — the controls of the review of 2026-12-17.

    sessions      a signed-in request needs a session RAYD opened for that account; a cookie without
                  one (forged with a known SECRET_KEY) is not signed in
    audit log     refusals (403) and failed sign-ins are written; what was typed as a name is not
    groups        an Administrator changes only the accounts it manages, whatever number it sends
    drivers       DB Manager installs only the drivers it offers
    CSP           allows every address the templates load from, and no data goes anywhere but RAYD
    seeded        the accounts in schema.sql are closed unless somebody uses them (migration 0199)
    static/       holds no data files: everything there is served without signing in
"""
import os
import re
import subprocess

import pytest
from sqlalchemy import text

from test_report_22_volume import ctx, sql  # noqa: F401
from test_roles_access import hdr, people, sites  # noqa: F401

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(path):
    with open(os.path.join(ROOT, path), encoding='utf8') as f:
        return f.read()


# ── sessions ──────────────────────────────────────────────────────────────────

def test_only_a_session_rayd_opened_for_this_account_is_live(people, ctx):  # noqa: F811
    from utils.sessions import session_is_live
    mine, other = people('mine', 'user'), people('other', 'user')
    sql("INSERT INTO active_sessions (session_id, user_id, role, ip_address) VALUES ('sc-1', :u, 'user', '10.0.0.1')", u=mine)
    assert session_is_live(mine, 'sc-1')
    assert not session_is_live(other, 'sc-1')       # somebody else's session
    assert not session_is_live(mine, 'sc-none')     # ended, or made up
    assert not session_is_live(mine, None)          # a cookie that carries no session


def test_a_sign_in_lasts_seven_days_used_or_not(people, ctx):  # noqa: F811
    from db import db
    from utils.sessions import LIFETIME, session_is_live
    mine = people('week', 'user')
    sql("""INSERT INTO active_sessions (session_id, user_id, role, ip_address, login_time) VALUES
           ('sc-young', :u, 'user', '10.0.0.1', (now() AT TIME ZONE 'UTC') - interval '6 days 23 hours'),
           ('sc-old',   :u, 'user', '10.0.0.1', (now() AT TIME ZONE 'UTC') - interval '7 days 1 hour')""", u=mine)
    assert session_is_live(mine, 'sc-young')
    assert not session_is_live(mine, 'sc-old')
    assert db.session.execute(text("SELECT COUNT(*) FROM active_sessions WHERE session_id = 'sc-old'")).scalar() == 0
    assert LIFETIME.days == 7 and "app.config['PERMANENT_SESSION_LIFETIME'] = _SESSION_LIFETIME" in _read('app.py')


def test_the_app_asks_for_a_live_session_on_every_request():
    source = _read('app.py')
    assert "if not session_is_live(current_user.id, flask_session.get('sid')):" in source


# ── audit log ─────────────────────────────────────────────────────────────────

def test_a_refusal_is_written_once(app, people, ctx):  # noqa: F811
    from flask import Response
    from db import db
    from utils import audit
    uid = people('refused', 'user')
    audit._denied_seen.clear()
    for status in (200, 403, 403):
        with app.test_request_context('/admin/users', headers=hdr(uid)):
            audit.log_denied(Response(status=status))
    rows = db.session.execute(text("""SELECT detail->>'path' FROM user_audit_log
                                       WHERE actor_user_id = :u AND action = 'access_denied'"""), {'u': uid}).fetchall()
    assert [r[0] for r in rows] == ['/admin/users']


def test_a_failed_sign_in_is_written_without_what_was_typed(app, client, people, ctx):  # noqa: F811
    from db import db
    from utils.rate_limit import limiter
    limiter.enabled = False
    uid = people('signin', 'user')
    db.session.execute(text("DELETE FROM user_audit_log WHERE action = 'login_failed'"))
    db.session.commit()
    client.post('/login', data={'username': 'rt_signin', 'password': 'wrong'})
    client.post('/login', data={'username': 'My-Secret-Password', 'password': 'x'})
    rows = db.session.execute(text("""SELECT target_user_id, detail::text FROM user_audit_log
                                       WHERE action = 'login_failed' ORDER BY id""")).fetchall()
    assert [r[0] for r in rows] == [uid, None]
    assert 'Secret' not in str(rows)
    db.session.execute(text("DELETE FROM user_audit_log WHERE action = 'login_failed'"))
    db.session.commit()


# ── permission groups: only the accounts one manages ──────────────────────────

def test_an_administrator_cannot_change_another_sites_account(client, people):  # noqa: F811
    boss = people('boss', 'administrator', ('RH',))
    mine = people('rh_user', 'user', ('RH',))
    theirs = people('sjh_user', 'user', ('SJH',))
    top = people('top', 'superuser', ())
    h = hdr(boss)
    assert client.post(f'/admin/users/{mine}/group', headers=h, json={'group_id': None}).status_code == 200
    for uid in (theirs, top):
        assert client.post(f'/admin/users/{uid}/group', headers=h, json={'group_id': None}).status_code == 403
        assert client.post(f'/admin/users/{uid}/overrides', headers=h, json={}).status_code == 403
        assert client.get(f'/admin/users/{uid}/overrides', headers=h).status_code == 403
    listed = {u['id'] for u in client.get('/admin/groups/users', headers=h).get_json()['users']}
    assert mine in listed and not listed & {theirs, top}


# ── DB Manager drivers ────────────────────────────────────────────────────────

@pytest.mark.parametrize('name', ['requests', '--index-url=http://evil/ x', 'oracledb==1.0', 'git+https://evil/x', ''])
def test_only_the_offered_drivers_can_be_installed(client, people, monkeypatch, name):  # noqa: F811
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: pytest.fail('pip was started'))
    r = client.post('/admin/db-manager/drivers/install', headers=hdr(people('cht', 'cht')), json={'pip': name})
    assert r.status_code == 400


# ── Content-Security-Policy ───────────────────────────────────────────────────

def _policy():
    source = _read('app.py')
    block = source[source.index('_CDNS = '):source.index('# CREATE APP')]
    ns = {}
    exec(block[:block.rindex('))') + 2], ns)         # the two constants, without starting the app
    return {d.split()[0]: d.split()[1:] for d in ns['CONTENT_SECURITY_POLICY'].split('; ')}


def test_the_policy_allows_every_script_and_stylesheet_the_templates_load():
    policy, missing = _policy(), []
    folder = os.path.join(ROOT, 'templates')
    for name in sorted(n for n in os.listdir(folder) if n.endswith('.html')):
        html = _read(f'templates/{name}')
        for directive, pattern in (('script-src', r'<script[^>]*\ssrc="(https?://[^/"]+)'),
                                   ('style-src', r'<link[^>]*\shref="(https?://[^/"]+)[^"]*"[^>]*>')):
            missing += [f'{name}: {directive} {h}' for h in re.findall(pattern, html)
                        if h not in policy[directive]]
    assert not missing, missing


def test_data_goes_back_to_rayd_only():
    policy = _policy()
    assert not [s for s in policy['connect-src'] + policy['form-action'] if s.startswith('http')]
    assert policy['object-src'] == ["'none'"] and policy['frame-ancestors'] == ["'none'"]


# ── seeded accounts (migration 0199) ──────────────────────────────────────────

def test_the_seeded_accounts_are_closed(ctx):  # noqa: F811
    from db import db
    rows = dict(db.session.execute(text("""SELECT username, status FROM users
        WHERE username IN ('admin', 'viewer', 'role', 'roles', 'administrator', '')""")).fetchall())
    assert rows.pop('admin') == 'active'
    assert set(rows.values()) == {'disabled'} and len(rows) == 5
    assert db.session.execute(text("SELECT must_change_password FROM users WHERE username = 'admin'")).scalar()


def test_an_account_somebody_uses_is_left_alone(ctx):  # noqa: F811
    from db import db
    db.session.execute(text("UPDATE users SET status = 'active', last_login = NOW() WHERE username = 'administrator'"))
    db.session.execute(text("UPDATE users SET status = 'active', password_hash = 'own' WHERE username = 'viewer'"))
    db.session.execute(text(_read('migrations/0199_seeded_accounts_closed.sql')))
    rows = dict(db.session.execute(text(
        "SELECT username, status FROM users WHERE username IN ('administrator', 'viewer', 'role')")).fetchall())
    db.session.rollback()
    assert rows == {'administrator': 'active', 'viewer': 'active', 'role': 'disabled'}


# ── Super Report and Capacity Ladder: a page tick each (migration 0200) ──────────────

@pytest.mark.parametrize('page, url', [('super_report', '/viewer/super-report-page'),
                                       ('super_report', '/viewer/super-report/filters'),
                                       ('capacity_ladder', '/viewer/capacity-ladder'),
                                       ('capacity_ladder', '/viewer/capacity-ladder/overview?date=2026-12-01')])
def test_the_super_report_and_the_ladder_need_their_tick(client, people, sites, page, url):  # noqa: F811
    from db import db
    uid = people(f'tick_{page}', 'user')
    assert client.get(url, headers=hdr(uid)).status_code == 403
    with client.application.app_context():
        db.session.execute(text("""INSERT INTO user_page_permissions (user_id, site_id, page_key, is_enabled)
                                   VALUES (:u, :s, :k, TRUE)"""), {'u': uid, 's': sites['RH'], 'k': page})
        db.session.commit()
    assert client.get(url, headers=hdr(uid)).status_code == 200
    assert client.get(url, headers=hdr(people(f'admin_{page}', 'administrator'))).status_code == 200


def test_every_user_keeps_them_on_the_day_they_become_ticks(people, sites, ctx):  # noqa: F811
    from db import db
    user = people('kept', 'user', ('RH', 'SJH'))
    admin = people('kept_admin', 'administrator')
    db.session.execute(text(_read('migrations/0200_super_report_capacity_ladder_pages.sql')))
    rows = db.session.execute(text("""SELECT user_id, site_id, page_key FROM user_page_permissions
        WHERE user_id = ANY(:u) AND is_enabled ORDER BY 1, 2, 3"""), {'u': [user, admin]}).fetchall()
    db.session.rollback()
    assert [tuple(r) for r in rows] == sorted(
        (user, s, k) for s in (sites['RH'], sites['SJH']) for k in ('capacity_ladder', 'super_report'))


# ── CSRF: every form sends its token (2026-12-18) ─────────────────────────────

def _token(html):
    return re.search(r'name="csrf_token" value="([^"]+)"', html).group(1)


def test_a_forced_password_change_goes_through_with_csrf_on(app, people, ctx, monkeypatch):  # noqa: F811
    """profile_password.html had no token (no _header.html, whose script adds it): every save was
    refused, sent to /login, and the forced change brought the account back: a loop."""
    from werkzeug.security import generate_password_hash
    from db import User, db
    from utils.rate_limit import limiter
    limiter.enabled = False
    uid = people('forced', 'user')
    sql("UPDATE users SET password_hash = :h, must_change_password = TRUE WHERE id = :u",
        h=generate_password_hash('Old-pass-2026!'), u=uid)
    app.config['WTF_CSRF_ENABLED'] = True
    try:
        client = app.test_client()
        r = client.post('/login', data={'username': 'rt_forced', 'password': 'Old-pass-2026!',
                                        'csrf_token': _token(client.get('/login').get_data(as_text=True))})
        assert r.status_code == 302 and r.headers['Location'].endswith('/profile/password')
        # the test app signs in by header with a stand-in user; this route needs the real account
        monkeypatch.setattr(app.login_manager, '_request_callback',
                            lambda req: db.session.get(User, uid) if req.headers.get('X-Test-Uid') else None)
        page = client.get('/profile/password', headers=hdr(uid)).get_data(as_text=True)
        r = client.post('/profile/password', headers=hdr(uid), data={'current_password': 'Old-pass-2026!',
                                                   'new_password': 'Brand-new-pass-77', 'confirm_password': 'Brand-new-pass-77',
                                                   'csrf_token': _token(page)})
        assert r.status_code == 302 and r.headers['Location'].endswith('/login')
    finally:
        app.config['WTF_CSRF_ENABLED'] = False
    db.session.rollback()
    assert db.session.execute(text("SELECT must_change_password FROM users WHERE id = :u"), {'u': uid}).scalar() is False


def test_a_page_without_the_header_script_puts_the_token_in_its_forms():
    """_header.html adds the token to the forms present when the page loads; a page without it, or
    a piece loaded into a page later, carries its own."""
    missing = []
    for name in sorted(n for n in os.listdir(os.path.join(ROOT, 'templates')) if n.endswith('.html')):
        html = _read(f'templates/{name}')
        if re.search(r'<form[^>]*method="post"', html, re.I) and "_header.html" not in html \
                and 'csrf_token' not in html:
            missing.append(name)
    assert not missing, missing


# ── static/ ───────────────────────────────────────────────────────────────────

def test_static_holds_no_data_files():
    found = [os.path.join(d, f) for d, _, files in os.walk(os.path.join(ROOT, 'static')) for f in files
             if f.lower().endswith(('.csv', '.xlsx', '.xls', '.json', '.sql', '.db', '.gz', '.tgz', '.zip', '.log', '.txt'))]
    assert not found, found

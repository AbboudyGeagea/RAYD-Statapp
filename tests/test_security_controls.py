"""
tests/test_security_controls.py — LAUMC's security controls as ported to CHN (2026-12-19;
LAUMC docs/SECURITY_PORTING.md).

    sessions      a signed-in request needs a session RAYD opened for that account, within 7 days;
                  a cookie without one (forged with the shared SECRET_KEY) is not signed in
    gates         the data addresses of a page need its tick; Super Report and Capacity Ladder
                  are ticks of their own (migration 0084 keeps them for everyone on the day)
    audit log     refusals (403) and failed sign-ins are written; what was typed as a name is not
    drivers       DB Manager installs only the drivers it offers
    CSP           allows every address the templates load from; data goes nowhere but RAYD
    CSRF          every POST form of a page without the header script carries its token
    static/       holds no data files: everything there is served without signing in
    key rotation  scripts/rekey_secrets.py re-encrypts every value and reads each one back
"""
import os
import re
import subprocess

import pytest

from conftest import PASSWORD, ROOT, sign_in, sql


def _read(path):
    with open(os.path.join(ROOT, path), encoding='utf8') as f:
        return f.read()


# ── sessions ──────────────────────────────────────────────────────────────────

def test_only_a_session_rayd_opened_for_this_account_is_live(people, ctx):
    from utils.sessions import session_is_live
    mine, other = people('mine', 'viewer'), people('other', 'viewer')
    sql("INSERT INTO active_sessions (session_id, user_id, role, ip_address) VALUES ('sc-1', :u, 'viewer', '10.0.0.1')", u=mine)
    assert session_is_live(mine, 'sc-1')
    assert not session_is_live(other, 'sc-1')       # somebody else's session
    assert not session_is_live(mine, 'sc-none')     # ended, or made up
    assert not session_is_live(mine, None)          # a cookie that carries no session


def test_a_forged_cookie_without_a_session_is_not_signed_in(app, people):
    """What the shared SECRET_KEY allowed: a cookie naming an account, no session id in it."""
    admin = people('forged_admin', 'admin')
    client = app.test_client()
    with client.session_transaction() as s:
        s['_user_id'] = str(admin)
        s['_fresh'] = True
    r = client.get('/admin/users')
    assert r.status_code == 302 and '/login' in r.headers['Location']


def test_a_real_sign_in_opens_pages_and_signing_out_ends_it(app, people):
    uid = people('real', 'viewer')
    client = sign_in(app, uid)
    assert client.get('/viewer/dashboard').status_code == 200
    client.get('/logout')
    assert client.get('/viewer/dashboard').status_code == 302


def test_a_sign_in_lasts_seven_days_used_or_not(app, people, ctx):
    from utils.sessions import LIFETIME, session_is_live
    mine = people('week', 'viewer')
    sql("""INSERT INTO active_sessions (session_id, user_id, role, ip_address, login_time) VALUES
           ('sc-young', :u, 'viewer', '10.0.0.1', (now() AT TIME ZONE 'UTC') - interval '6 days 23 hours'),
           ('sc-old',   :u, 'viewer', '10.0.0.1', (now() AT TIME ZONE 'UTC') - interval '7 days 1 hour')""", u=mine)
    assert session_is_live(mine, 'sc-young')
    assert not session_is_live(mine, 'sc-old')
    assert sql("SELECT COUNT(*) FROM active_sessions WHERE session_id = 'sc-old'").scalar() == 0
    assert LIFETIME.days == 7 and app.config['PERMANENT_SESSION_LIFETIME'] == LIFETIME


def test_a_signed_in_browser_is_signed_out_after_seven_days(app, people):
    uid = people('aged', 'viewer')
    client = sign_in(app, uid)
    with app.app_context():
        sql("UPDATE active_sessions SET login_time = login_time - interval '8 days' WHERE user_id = :u", u=uid)
    r = client.get('/viewer/dashboard')
    assert r.status_code == 302 and '/login' in r.headers['Location']


# ── page gates ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('page, url', [
    ('super_report', '/viewer/super-report-page'),
    ('super_report', '/viewer/super-report/filters'),
    ('super_report', '/viewer/super-report/order-candidates?start=2026-11-10&end=2026-11-10'),
    ('capacity_ladder', '/viewer/capacity-ladder'),
    ('capacity_ladder', '/viewer/capacity-ladder/overview?date=2026-12-01'),
    ('referring_intel', '/viewer/referring-intel/list'),
    ('oru', '/oru/'),
    ('hl7_orders', '/hl7-orders/field-map'),
    ('hl7_orders', '/hl7-orders/count'),
    ('er', '/er'),
    ('er', '/er/data'),
])
def test_a_page_and_its_data_need_its_tick(app, people, page, url):
    without = sign_in(app, people(f'no_{page}', 'viewer', {page: False}))
    assert without.get(url).status_code == 403
    with_it = sign_in(app, people(f'yes_{page}', 'viewer', {page: True}))
    assert with_it.get(url).status_code != 403
    admin = sign_in(app, people(f'admin_{page}', 'admin'))
    assert admin.get(url).status_code != 403


def test_everyone_keeps_the_super_report_and_ladder_on_the_day(app, people, ctx):
    """Migration 0084: a tec account (whose role defaults hold neither) keeps both."""
    from db import db, User, user_has_page
    tec, viewer, admin = people('kept_tec', 'tec'), people('kept_viewer', 'viewer'), people('kept_admin', 'admin')
    for statement in [s for s in _read('migrations/0084_security_page_ticks.sql').split(';') if 'INSERT' in s]:
        sql(statement)
    for uid in (tec, viewer, admin):
        user = db.session.get(User, uid)
        assert user_has_page(user, 'super_report') and user_has_page(user, 'capacity_ladder')
    rows = sql("SELECT COUNT(*) FROM user_page_permissions WHERE user_id = :u", u=admin).scalar()
    assert rows == 0                                   # admin opens every page without rows


def test_everyone_who_opened_the_er_panel_keeps_it(app, people, ctx):
    """Migration 0086: every account but tec opened /er before the tick; each keeps it."""
    from db import db, User, user_has_page
    sec, viewer, tec = people('er_sec', 'secretary'), people('er_viewer', 'viewer'), people('er_tec', 'tec')
    sql(_read('migrations/0086_er_page_tick.sql').split('INSERT', 1)[1].join(['INSERT', '']))
    assert user_has_page(db.session.get(User, sec), 'er')
    assert user_has_page(db.session.get(User, viewer), 'er')
    assert not user_has_page(db.session.get(User, tec), 'er')


# ── audit log ─────────────────────────────────────────────────────────────────

def test_a_refusal_is_written_once(app, people, ctx):
    from utils import audit
    audit._denied_seen.clear()
    client = sign_in(app, people('refused', 'viewer', {'oru': False}))
    for _ in range(3):
        assert client.get('/oru/').status_code == 403
    uid = sql("SELECT id FROM users WHERE username = 'rt_refused'").scalar()
    rows = sql("""SELECT detail->>'path' FROM user_audit_log
                  WHERE actor_user_id = :u AND action = 'access_denied'""", u=uid).fetchall()
    assert [r[0] for r in rows] == ['/oru/']


def test_a_failed_sign_in_is_written_without_what_was_typed(app, people, ctx):
    uid = people('signin', 'viewer')
    sql("DELETE FROM user_audit_log WHERE action = 'login_failed'")
    client = app.test_client()
    client.post('/login', data={'username': 'rt_signin', 'password': 'wrong'})
    client.post('/login', data={'username': 'My-Secret-Password', 'password': 'x'})
    rows = sql("""SELECT target_user_id, detail::text FROM user_audit_log
                  WHERE action = 'login_failed' ORDER BY id""").fetchall()
    assert [r[0] for r in rows] == [uid, None]
    assert 'Secret' not in str(rows)
    sql("DELETE FROM user_audit_log WHERE action = 'login_failed'")


# ── DB Manager drivers ────────────────────────────────────────────────────────

@pytest.mark.parametrize('name', ['requests', '--index-url=http://evil/ x', 'oracledb==1.0', 'git+https://evil/x', ''])
def test_only_the_offered_drivers_can_be_installed(app, people, monkeypatch, name):
    client = sign_in(app, people('drivers', 'admin'))
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: pytest.fail('pip was started'))
    r = client.post('/admin/db-manager/drivers/install', json={'pip': name})
    assert r.status_code == 400


# ── Content-Security-Policy ───────────────────────────────────────────────────

def _policy():
    from app import CONTENT_SECURITY_POLICY
    return {d.split()[0]: d.split()[1:] for d in CONTENT_SECURITY_POLICY.split('; ')}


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


def test_data_goes_back_to_rayd_only(app):
    policy = _policy()
    assert not [s for s in policy['connect-src'] + policy['form-action'] if s.startswith('http')]
    assert policy['object-src'] == ["'none'"] and policy['frame-ancestors'] == ["'none'"]
    assert 'Content-Security-Policy' in app.test_client().get('/login').headers


# ── CSRF: every form sends its token ──────────────────────────────────────────

def test_a_page_without_the_header_script_puts_the_token_in_its_forms():
    """_header.html's script adds the token to the forms present when it runs: a page without it,
    or a piece loaded later, must carry its own, or every save is refused and sent to /login."""
    folder, missing = os.path.join(ROOT, 'templates'), []
    for name in sorted(n for n in os.listdir(folder) if n.endswith('.html')):
        html = _read(f'templates/{name}')
        has_header = "_header.html" in html and not name.startswith('_')
        for form in re.findall(r'<form[^>]*method="post"[^>]*>(.*?)</form>', html, re.I | re.S):
            if not has_header and 'csrf_token' not in form:
                missing.append(name)
    assert not missing, missing


def test_a_forced_password_change_goes_through_with_csrf_on(app, people):
    from werkzeug.security import generate_password_hash
    uid = people('forced', 'viewer')
    with app.app_context():
        sql("UPDATE users SET password_hash = :h, must_change_password = TRUE WHERE id = :u",
            h=generate_password_hash(PASSWORD, method='pbkdf2:sha256'), u=uid)
    app.config['WTF_CSRF_ENABLED'] = True
    token = lambda html: re.search(r'name="csrf_token" value="([^"]+)"', html).group(1)  # noqa: E731
    try:
        client = app.test_client()
        r = client.post('/login', data={'username': 'rt_forced', 'password': PASSWORD,
                                        'csrf_token': token(client.get('/login').get_data(as_text=True))})
        assert r.status_code == 302 and r.headers['Location'].endswith('/profile/password')
        page = client.get('/profile/password').get_data(as_text=True)
        r = client.post('/profile/password', data={'current_password': PASSWORD, 'new_password': 'Brand-new-pass-77',
                                                   'confirm_password': 'Brand-new-pass-77', 'csrf_token': token(page)})
        assert r.status_code == 302 and r.headers['Location'].endswith('/login')
    finally:
        app.config['WTF_CSRF_ENABLED'] = False


# ── static/ ───────────────────────────────────────────────────────────────────

def test_static_holds_no_data_files():
    out = subprocess.run(['git', 'ls-files', 'static'], cwd=ROOT, capture_output=True, text=True).stdout.split()
    assert not [f for f in out if re.search(r'\.(csv|xlsx?|sql|db|gz|tgz|zip|log)$', f, re.I)]


# ── key rotation (scripts/rekey_secrets.py) ───────────────────────────────────

def test_the_new_key_reads_every_value_and_the_old_one_none(app, ctx):
    import importlib.util
    from db import db
    spec = importlib.util.spec_from_file_location('rekey', os.path.join(ROOT, 'scripts', 'rekey_secrets.py'))
    rekey = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rekey)
    old, new = 'old-key-for-the-test', 'new-key-for-the-test'
    sql("INSERT INTO db_params (name, db_role, db_type, password) VALUES ('rk_pacs', 'rk', 'oracle', :p)", p=rekey.fernet(old).encrypt(b'pacs-pw').decode())
    sql("INSERT INTO settings (key, value) VALUES ('rk_smtp', :p), ('rk_plain', 'not a token')",
        p=rekey.fernet(old).encrypt(b'mail-pw').decode())
    try:
        conn = db.engine.raw_connection()
        try:
            done = rekey.rekey(conn, old, new)
            conn.commit()
            after = rekey.survey(conn, new)
        finally:
            conn.close()
        assert done['db_params'] >= 1 and done['settings'] >= 1
        pw = sql("SELECT password FROM db_params WHERE name = 'rk_pacs'").scalar()
        assert rekey.fernet(new).decrypt(pw.encode()) == b'pacs-pw'
        assert after['settings']['unreadable'] == 0
        assert sql("SELECT value FROM settings WHERE key = 'rk_plain'").scalar() == 'not a token'
    finally:
        sql("DELETE FROM db_params WHERE name = 'rk_pacs'")
        sql("DELETE FROM settings WHERE key IN ('rk_smtp', 'rk_plain')")

"""
tests/test_security_review_port.py — LAUMC's security review of 2026-12-14 (commit 0ac1ba87),
ported to CHN on 2026-12-23, with the start-up check and the broken report downloads.

CHN had section 15 of that review (the report gate) since 19 Dec; this is the rest: one password
rule, rate limits, sessions that end with a password change, the demo account, the HL7 forward
test, and downloads that check the licence first and keep text cells from running as formulas.
"""
import csv
import io
import re
from pathlib import Path

import pytest

from conftest import PASSWORD, sign_in, sql

ROOT = Path(__file__).resolve().parent.parent

# Tests that sign in never hold the ctx fixture: a test-client request reuses an app context that
# is already pushed, flask-login's user with it, so a second sign-in would see the first account.
# Their database reads and writes go through _db(), each in an app context of its own.


def _db(app, statement, **params):
    with app.app_context():
        return sql(statement, **params).fetchall() if statement.lstrip().upper().startswith('SELECT') \
            else sql(statement, **params)


def _grant(app, uid, *reports):
    for rid in reports:
        _db(app, "INSERT INTO report_template (report_id, report_name) VALUES (:r, :n) ON CONFLICT DO NOTHING",
            r=rid, n=f'Report {rid}')
        _db(app, "INSERT INTO report_access_control (user_id, report_template_id, is_enabled) VALUES (:u, :r, TRUE)",
            u=uid, r=rid)


def _sessions(app, uid):
    return _db(app, "SELECT COUNT(*) FROM active_sessions WHERE user_id = :u", u=uid)[0][0]


# ── the password rule ─────────────────────────────────────────────────────────

@pytest.mark.parametrize('password, username, ok', [
    ('short-pw', 'ana', False),                     # under 10
    ('ana-the-user', 'ana-the-user', False),       # the username
    ('password123', 'ana', False),                  # on every guessing list
    ('aaaaaaaaaaaa', 'ana', False),                 # one character
    ('Long-enough-77', 'ana', True),
])
def test_one_password_rule(password, username, ok):
    from utils.passwords import password_problem
    assert (password_problem(password, username) is None) is ok


def test_registration_takes_the_rule_and_one_name_whatever_its_case(app, people):
    people('Casey', 'viewer')
    client = app.test_client()
    r = client.post('/register', data={'username': 'new_short', 'password': 'abc123',
                                       'confirm_password': 'abc123'})
    assert b'at least 10 characters' in r.data
    r = client.post('/register', data={'username': 'RT_CASEY', 'password': 'Long-enough-77',
                                       'confirm_password': 'Long-enough-77'})
    assert b'already taken' in r.data
    assert _db(app, "SELECT COUNT(*) FROM users WHERE username IN ('new_short', 'RT_CASEY')")[0][0] == 0


def test_a_new_password_signs_the_account_out_everywhere(app, people):
    uid = people('twice', 'viewer')
    first, second = sign_in(app, uid), sign_in(app, uid)
    assert _sessions(app, uid) == 2
    r = first.post('/profile/password', data={'current_password': PASSWORD, 'new_password': 'Brand-new-pass-77',
                                              'confirm_password': 'Brand-new-pass-77'})
    assert r.status_code == 302 and r.headers['Location'].endswith('/login')
    assert _sessions(app, uid) == 0
    assert second.get('/viewer/dashboard').status_code == 302      # the other browser too


def test_an_admin_set_password_takes_the_rule_and_ends_the_sessions(app, people):
    admin = sign_in(app, people('setter', 'admin'))
    uid = people('target', 'viewer')
    sign_in(app, uid)
    r = admin.post('/admin/users/set-password', json={'user_id': uid, 'password': 'short'})
    assert r.status_code == 400 and 'at least 10' in r.get_json()['message']
    assert _sessions(app, uid) == 1
    r = admin.post('/admin/users/set-password', json={'user_id': uid, 'password': 'Temporary-pass-88'})
    assert r.get_json()['status'] == 'ok' and _sessions(app, uid) == 0


def test_a_forced_reset_applies_now(app, people):
    admin = sign_in(app, people('forcer', 'admin'))
    uid = people('forced_now', 'viewer')
    sign_in(app, uid)
    assert admin.post('/admin/users/force-reset', json={'user_id': uid}).get_json()['status'] == 'ok'
    assert _sessions(app, uid) == 0


def test_demo_mode_cannot_set_another_accounts_password(app, people):
    admin = sign_in(app, people('demo_admin', 'admin'))
    other_admin = people('other_admin', 'admin')
    hash_of = lambda: _db(app, "SELECT password_hash FROM users WHERE id = :u", u=other_admin)[0][0]  # noqa: E731
    before = hash_of()
    r = admin.post('/admin/demo-mode', json={'enabled': False, 'demo_user': 'rt_other_admin',
                                             'demo_password': 'Taken-over-pass-1'})
    assert r.status_code == 400 and 'existing account' in r.get_json()['message']
    assert hash_of() == before
    _db(app, "DELETE FROM settings WHERE key IN ('demo_mode', 'demo_start', 'demo_end', 'demo_user')")


# ── sign-in is rate limited ───────────────────────────────────────────────────

def test_the_sixth_sign_in_attempt_in_a_minute_waits(app):
    from utils.rate_limit import limiter
    limiter.enabled = True
    limiter.reset()
    try:
        client = app.test_client()
        codes = [client.post('/login', data={'username': 'nobody', 'password': 'x'}).status_code
                 for _ in range(6)]
        assert codes[:5] == [200] * 5 and codes[5] == 429
        assert b'Too many sign-in attempts' in client.post('/login', data={'username': 'n', 'password': 'x'}).data
    finally:
        limiter.reset()
        limiter.enabled = False


# ── HL7 forward ───────────────────────────────────────────────────────────────

def test_the_forward_test_sends_no_patient_and_checks_the_address(app, people, monkeypatch):
    import utils.hl7_forward as fwd
    sent = []
    monkeypatch.setattr(fwd, 'test_forward', lambda h, p, msg: sent.append((h, p, msg)) or (True, 'ok'))
    admin = sign_in(app, people('fwd', 'admin'))
    r = admin.post('/admin/hl7-forward', data={'action': 'test', 'host': 'evil host;rm', 'port': '2575'})
    assert b'The host is a name or an IP address' in r.data and not sent
    r = admin.post('/admin/hl7-forward', data={'action': 'test', 'host': '10.0.0.5', 'port': '70000'})
    assert b'The port is a number' in r.data and not sent
    admin.post('/admin/hl7-forward', data={'action': 'test', 'host': '10.0.0.5', 'port': '2575'})
    assert len(sent) == 1 and 'PID|1||TEST^^^RAYD||TEST^CONNECTION' in sent[0][2]


# ── downloads ────────────────────────────────────────────────────────────────

@pytest.fixture
def formula_study(app):
    _db(app, """INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_date, study_modality,
                                              original_storing_ae, study_status,
                                              referring_physician_first_name, accession_number)
                VALUES (990001, 990001, DATE '2026-03-02', 'CT', 'CT', 'FINAL',
                        '=HYPERLINK("http://x")', 'ACC990001')""")
    yield
    _db(app, "DELETE FROM etl_didb_studies WHERE study_db_uid = 990001")


def test_report_22_csv_keeps_a_formula_as_text(app, people, formula_study):
    uid = people('r22_csv', 'viewer')
    _grant(app, uid, 22)
    client = sign_in(app, uid)
    r = client.post('/report/22/export', data={'start_date': '2026-03-01', 'end_date': '2026-03-31'})
    assert r.status_code == 200
    assert r.headers['Content-Disposition'] == 'attachment; filename="raw_data.csv"'
    rows = list(csv.reader(io.StringIO(r.get_data(as_text=True))))
    assert rows[1][6].startswith("'=HYPERLINK")


def test_report_22_csv_needs_the_licence_and_a_real_date(app, people):
    uid = people('r22_lic', 'viewer')
    _grant(app, uid, 22)
    client = sign_in(app, uid)
    assert client.post('/report/22/export', data={'start_date': 'x; DROP', 'end_date': '2026-03-31'}).status_code == 400
    lic = app.config['LICENSE']
    app.config['LICENSE'] = {**lic, 'export': False}
    try:
        assert client.post('/report/22/export', data={'start_date': '2026-03-01',
                                                      'end_date': '2026-03-31'}).status_code == 403
    finally:
        app.config['LICENSE'] = lic


def test_report_25_shift_hours_are_the_admins_and_hours(app, people):
    viewer = people('r25_viewer', 'viewer')
    _grant(app, viewer, 25)
    assert sign_in(app, viewer).post('/report/25/save-shifts', data={'morning_start': '6'}).status_code == 403
    admin = sign_in(app, people('r25_admin', 'admin'))
    assert admin.post('/report/25/save-shifts', data={'morning_start': '25'}).status_code == 400
    assert admin.post('/report/25/save-shifts', data={'morning_start': '6'}).status_code == 302
    assert _db(app, "SELECT value FROM settings WHERE key = 'shift_morning_start'")[0][0] == '6'
    _db(app, "DELETE FROM settings WHERE key = 'shift_morning_start'")


def test_the_report_downloads_post_with_their_token():
    """Report 22's two CSV buttons built a POST form with no CSRF token (refused, sent to the
    sign-in page); Report 25's Excel buttons sent the GET filter form (405) or sat outside any
    form (nothing happened). Each now posts its own form with the token."""
    r22 = (ROOT / 'templates' / 'report_22.html').read_text(encoding='utf-8')
    for fn in ('exportDrilldown', 'doExport'):
        body = r22[r22.index(f'function {fn}()'):][:1600]
        assert 'csrf_token' in body, fn
    r25 = (ROOT / 'templates' / 'report_25.html').read_text(encoding='utf-8')
    assert not re.search(r'formaction="[^"]*export', r25)
    assert r25.count("onclick=\"postFiltersTo(") == 1          # the technician file
    assert "export_url=url_for('report_25.export_report_25')" in r25   # the panel's rfpExport
    panel = (ROOT / 'templates' / '_report_filter_panel.html').read_text(encoding='utf-8')
    assert 'csrf_token' in panel[panel.index('function rfpExport('):][:600]


# ── start-up ──────────────────────────────────────────────────────────────────

def test_the_start_up_check_asks_for_one_row_not_a_count(ctx):
    import inspect
    import app as app_module
    source = inspect.getsource(app_module.is_db_empty)
    assert 'SELECT EXISTS' in source and 'SELECT COUNT(*)' not in source
    assert app_module.is_db_empty() in (True, False)

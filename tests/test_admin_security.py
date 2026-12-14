"""
tests/test_admin_security.py
────────────────────────────────────────────────────────────────
The security review of Administration, sign-in and the API (2026-12-14), through the real routes:

    passwords   one rule everywhere (utils/passwords.py): 10 characters, not the username, not
                a common one, not the current one
    sessions    a password an administrator sets, or a forced reset, signs the account out
    demo mode   naming an existing account never sets its password (a CHT account could take
                over a Super user's); a new demo account is a User
    HL7 forward a test sends a made-up message, never a patient's; host and port are checked;
                saving is audited
    errors      no traceback or exception text reaches the browser
    audit CSV   a cell that starts like a formula is text
    /api/reports is gone (it could never run and checked no report access)
"""
import pytest
from sqlalchemy import text

from test_roles_access import hdr, people, sites  # noqa: F401
from test_report_22_volume import ctx, sql  # noqa: F401

from utils.passwords import MIN_LENGTH, password_problem


# ── the password rule ─────────────────────────────────────────────────────────

@pytest.mark.parametrize('password, username', [
    ('short', None), ('x' * (MIN_LENGTH - 1), None), ('x' * 129, None),
    ('mariesmith1', 'MarieSmith1'), ('1234567890', None), ('aaaaaaaaaaaa', None),
    ('ababababababab', None),
])
def test_a_weak_password_is_refused(password, username):
    assert password_problem(password, username)


def test_a_long_plain_password_is_accepted():
    assert password_problem('blue horse battery', 'marie') is None


def test_the_current_password_cannot_be_kept():
    from werkzeug.security import generate_password_hash
    current = generate_password_hash('blue horse battery', method='pbkdf2:sha256')
    assert password_problem('blue horse battery', 'marie', current)
    assert password_problem('green horse battery', 'marie', current) is None


# ── an administrator's password reset ends the account's sessions ─────────────

def _session(uid, sid):
    sql("INSERT INTO active_sessions (session_id, user_id, role, ip_address) VALUES (:s, :u, 'user', '10.0.0.1')", s=sid, u=uid)


def _sessions(uid):
    from db import db
    return db.session.execute(text("SELECT COUNT(*) FROM active_sessions WHERE user_id = :u"), {'u': uid}).scalar()


def test_a_password_set_by_an_administrator_signs_the_account_out(client, people):
    admin, target = people('sa_admin', 'superuser'), people('sa_target', 'user')
    _session(target, 'sess-target-1')
    response = client.post('/admin/users/set-password', headers=hdr(admin),
                           json={'user_id': target, 'password': 'green horse battery'})
    assert response.get_json()['status'] == 'ok'
    assert _sessions(target) == 0


def test_a_password_set_by_an_administrator_follows_the_rule(client, people):
    admin, target = people('sa_admin2', 'superuser'), people('sa_target2', 'user')
    response = client.post('/admin/users/set-password', headers=hdr(admin),
                           json={'user_id': target, 'password': 'abc123'})
    assert response.get_json()['status'] == 'error'


def test_a_forced_reset_signs_the_account_out(client, people):
    admin, target = people('fr_admin', 'superuser'), people('fr_target', 'user')
    _session(target, 'sess-target-2')
    client.post('/admin/users/force-reset', headers=hdr(admin), json={'user_id': target})
    assert _sessions(target) == 0


def test_a_new_account_follows_the_rule(client, people, sites):
    admin = people('cu_admin', 'superuser')
    response = client.post('/admin/users/create', headers=hdr(admin),
                           json={'username': 'rt_new_weak', 'password': '123456', 'role': 'user',
                                 'site_ids': [sites['RH']]})
    assert response.status_code == 400


# ── demo mode cannot take an account over ─────────────────────────────────────

@pytest.fixture
def no_demo():
    sql("DELETE FROM settings WHERE key IN ('demo_mode','demo_start','demo_end','demo_user')")
    yield
    sql("DELETE FROM settings WHERE key IN ('demo_mode','demo_start','demo_end','demo_user')")
    sql("DELETE FROM user_page_permissions WHERE user_id IN (SELECT id FROM users WHERE username = 'rt_new_demo')")
    sql("DELETE FROM user_sites WHERE user_id IN (SELECT id FROM users WHERE username = 'rt_new_demo')")
    sql("DELETE FROM user_audit_log WHERE actor_user_id IN (SELECT id FROM users WHERE username = 'rt_new_demo') "
        "OR target_user_id IN (SELECT id FROM users WHERE username = 'rt_new_demo')")
    sql("DELETE FROM users WHERE username = 'rt_new_demo'")


def _hash(uid):
    from db import db
    return db.session.execute(text("SELECT password_hash FROM users WHERE id = :u"), {'u': uid}).scalar()


def test_a_cht_account_cannot_set_a_super_users_password_through_demo_mode(client, people, no_demo):
    cht, boss = people('dm_cht', 'cht'), people('dm_boss', 'superuser')
    before = _hash(boss)
    response = client.post('/admin/demo-mode', headers=hdr(cht),
                           json={'enabled': False, 'demo_user': 'rt_dm_boss',
                                 'demo_password': 'taken over at last'})
    assert response.status_code == 400
    assert _hash(boss) == before


def test_an_existing_user_cannot_become_the_demo_account_either(client, people, no_demo):
    cht, staff = people('dm_cht2', 'cht'), people('dm_staff', 'user')
    before = _hash(staff)
    response = client.post('/admin/demo-mode', headers=hdr(cht),
                           json={'enabled': False, 'demo_user': 'RT_DM_STAFF',
                                 'demo_password': 'taken over at last'})
    assert response.status_code == 400
    assert _hash(staff) == before


def test_demo_mode_makes_a_new_user_account_and_resets_only_that_one(client, people, no_demo):
    cht = people('dm_cht3', 'cht')
    response = client.post('/admin/demo-mode', headers=hdr(cht),
                           json={'enabled': False, 'demo_user': 'rt_new_demo',
                                 'demo_password': 'demo password one'})
    assert response.get_json()['status'] == 'ok'
    from db import db
    uid, role = db.session.execute(text("SELECT id, role FROM users WHERE username = 'rt_new_demo'")).one()
    assert role == 'user'
    first = _hash(uid)
    response = client.post('/admin/demo-mode', headers=hdr(cht),
                           json={'enabled': False, 'demo_user': 'rt_new_demo',
                                 'demo_password': 'demo password two'})
    assert response.get_json()['status'] == 'ok'
    assert _hash(uid) != first


def test_demo_dates_are_dates(client, people, no_demo):
    cht = people('dm_cht4', 'cht')
    response = client.post('/admin/demo-mode', headers=hdr(cht),
                           json={'enabled': True, 'start': '<script>', 'end': ''})
    assert response.status_code == 400


# ── HL7 forwarding ────────────────────────────────────────────────────────────

@pytest.fixture
def no_forward():
    keys = "('hl7_forward_host','hl7_forward_port','hl7_forward_enabled')"
    sql(f"DELETE FROM settings WHERE key IN {keys}")
    yield
    sql(f"DELETE FROM settings WHERE key IN {keys}")


def test_the_forward_test_sends_no_patient(client, people, no_forward, monkeypatch):
    sent = {}

    def fake(host, port, message):
        sent.update(host=host, port=port, message=message)
        return True, 'ok'

    import utils.hl7_forward
    monkeypatch.setattr(utils.hl7_forward, 'test_forward', fake)
    sql("""INSERT INTO hl7_orders (message_id, raw_message, received_at)
           VALUES ('rt-fwd-1', 'MSH|^~\\&|HIS\rPID|1||REALMRN^^^HIS||REAL^PATIENT', NOW())""")
    try:
        cht = people('fw_cht', 'cht')
        page = client.post('/admin/hl7-forward', headers=hdr(cht),
                           data={'action': 'test', 'host': 'integration.example', 'port': '2575'})
        assert page.status_code == 200
        assert sent['host'] == 'integration.example' and sent['port'] == '2575'
        assert 'REAL^PATIENT' not in sent['message'] and 'TEST^CONNECTION' in sent['message']
        assert 'REAL^PATIENT' not in page.get_data(as_text=True)
    finally:
        sql("DELETE FROM hl7_orders WHERE message_id = 'rt-fwd-1'")


@pytest.mark.parametrize('host, port', [('evil host', '2575'), ('a;b', '2575'), ('ok.example', '0'),
                                        ('ok.example', '70000'), ('ok.example', 'x')])
def test_a_bad_forward_address_is_not_saved(client, people, no_forward, host, port):
    cht = people('fw_cht2', 'cht')
    client.post('/admin/hl7-forward', headers=hdr(cht),
                data={'action': 'save', 'host': host, 'port': port, 'enabled': 'on'})
    from db import db
    assert db.session.execute(text("SELECT COUNT(*) FROM settings WHERE key LIKE 'hl7\\_forward\\_%'")).scalar() == 0


def test_saving_the_forward_address_is_audited(client, people, no_forward):
    cht = people('fw_cht3', 'cht')
    client.post('/admin/hl7-forward', headers=hdr(cht),
                data={'action': 'save', 'host': 'integration.example', 'port': '2575', 'enabled': 'on'})
    from db import db
    assert db.session.execute(text(
        "SELECT value FROM settings WHERE key = 'hl7_forward_host'")).scalar() == 'integration.example'
    assert db.session.execute(text(
        "SELECT COUNT(*) FROM user_audit_log WHERE action = 'hl7_forward_saved' AND actor_user_id = :u"),
        {'u': cht}).scalar() == 1


# ── no traceback or exception text to the browser ────────────────────────────

def test_a_failed_phase_9_returns_no_traceback(client, people, monkeypatch):
    import ETL_JOBS.etl_phase9_clustering as phase9

    def boom(conn, logger):
        raise RuntimeError('secret detail: password=hunter2')

    monkeypatch.setattr(phase9, 'run_phase9_clustering', boom)
    cht = people('p9_cht', 'cht')
    response = client.post('/admin/etl/trigger-phase9', headers=hdr(cht))
    assert response.status_code == 500
    body = response.get_data(as_text=True)
    assert 'trace' not in response.get_json() and 'hunter2' not in body and 'Traceback' not in body


def test_failed_alerts_return_no_exception_text(client, monkeypatch):
    import routes.ai_alerts as ai_alerts

    def boom():
        raise RuntimeError('secret detail: host=10.0.0.9')

    monkeypatch.setattr(ai_alerts, 'current_engine', boom)
    body = client.get('/ai/alerts', headers={'X-Test-Role': 'user'}).get_data(as_text=True)
    assert '10.0.0.9' not in body


def test_the_dead_reports_api_is_gone(client):
    assert client.post('/api/reports', json={}, headers={'X-Test-Role': 'superuser'}).status_code == 404


# ── the audit export ──────────────────────────────────────────────────────────

def test_the_audit_export_writes_a_formula_as_text(client, people):
    admin = people('ae_admin', 'superuser')
    sql("""INSERT INTO user_audit_log (actor_user_id, action, event_category, detail)
           VALUES (:u, '=cmd|calc', 'config', '{"x": 1}')""", u=admin)
    body = client.get('/admin/audit/export', headers=hdr(admin)).get_data(as_text=True)
    assert "'=cmd|calc" in body and ',=cmd' not in body


def test_a_bad_actor_filter_is_a_400(client, people):
    admin = people('ae_admin2', 'superuser')
    assert client.get('/admin/audit/export?user_id=x', headers=hdr(admin)).status_code == 400

"""
Support handover V1 / V3 / V4 / V7 (docs/LAUMC_NEXT_SESSION.md, "Support handover to Intermedic"):
the health checks (utils/system_health.py), the System status page (routes/system_status.py), the
alert emails (utils/health_alerts.py) and who changed what (migration 0186, utils/change_log.py).
"""
import datetime as dt
import json

import pytest
from flask import g
from sqlalchemy import text

from tests.conftest import FakeUser

ADMIN = {'X-Test-Role': 'administrator'}
USER = {'X-Test-Role': 'user'}


def _run(app, sql, params=None):
    from db import db
    with app.app_context():
        db.session.execute(text(sql), params or {})
        db.session.commit()


def _by_key(checks):
    return {c['key']: c for c in checks}


@pytest.fixture
def no_etl_log(app):
    _run(app, "DELETE FROM etl_job_log")
    yield
    _run(app, "DELETE FROM etl_job_log")


# ── V1: the checks ───────────────────────────────────────────────────────────

def test_import_and_hl7_checks(app, no_etl_log):
    from utils import system_health
    now = dt.datetime(2026, 12, 3, 9, 0)
    with app.app_context():
        c = _by_key(system_health.run_checks(now))
        assert c['import']['level'] == 'fail' and 'no successful import' in c['import']['detail']
        assert c['hl7_oru']['level'] == 'warn' and c['hl7_oru']['detail'] == 'never received'

    _run(app, "INSERT INTO etl_job_log (job_name, status, start_time) VALUES "
              "('STUDIES_ETL', 'SUCCESS', '2026-12-03 05:00'), ('SERIES_ETL', 'FAILED', '2026-12-03 05:10')")
    _run(app, "INSERT INTO hl7_oru_reports (accession_number, received_at) VALUES ('A1', '2026-12-03 08:30')")
    with app.app_context():
        c = _by_key(system_health.run_checks(now))
        assert c['import']['level'] == 'ok' and c['import']['detail'] == 'studies imported 4 h ago'
        assert c['import_steps']['level'] == 'warn' and 'SERIES_ETL' in c['import_steps']['detail']
        assert c['import_steps']['fix']                       # every problem says what to do
        assert c['hl7_oru']['level'] == 'ok'
        # 40 hours later: the import is a day late, the reports have stopped
        c = _by_key(system_health.run_checks(now + dt.timedelta(hours=40)))
        assert c['import']['level'] == 'fail' and c['hl7_oru']['level'] == 'fail'
        assert 'Control Room' in c['import']['fix'] and 'Mirth' in c['hl7_oru']['fix']


def test_orders_are_read_in_every_site_database(app):
    from utils import site_db, system_health
    now = dt.datetime(2026, 12, 3, 9, 0)
    with app.app_context():
        sjh = next(s for s in site_db.each_site_id() if site_db.site_code(s) == 'SJH')
        with site_db.engine_for(sjh).begin() as c:
            c.execute(text("DELETE FROM hl7_orders"))
            c.execute(text("INSERT INTO hl7_orders (message_id, accession_number, received_at) "
                           "VALUES ('M1', 'S1', '2026-12-03 07:00')"))
        try:
            assert _by_key(system_health.run_checks(now))['hl7_orm']['detail'] == 'last one 2 h ago'
        finally:
            with site_db.engine_for(sjh).begin() as c:
                c.execute(text("DELETE FROM hl7_orders"))


def test_backup_check(app, tmp_path, monkeypatch):
    from utils import system_health
    monkeypatch.setattr(system_health, 'LOG_ROOT', str(tmp_path))
    now = dt.datetime(2026, 12, 3, 9, 0)
    assert system_health.check_backup(now)[0]['level'] == 'fail'
    (tmp_path / 'backup').mkdir()
    (tmp_path / 'backup' / 'LAST_OK').write_text('2026-12-03 02:00:10\n/opt/rayd/backups/x\n')
    (tmp_path / 'backup' / 'LAST_STATUS').write_text('2026-12-03 02:01:00 OK nightly x; off-server: not set (RAYD_BACKUP_COPY_TO)')
    b = system_health.check_backup(now)[0]
    assert b['level'] == 'warn' and 'this server only' in b['detail']
    (tmp_path / 'backup' / 'LAST_STATUS').write_text('2026-12-03 02:01:00 OK nightly x; off-server: copied to /mnt/nas')
    assert system_health.check_backup(now)[0]['level'] == 'ok'
    assert system_health.check_backup(now + dt.timedelta(hours=30))[0]['level'] == 'warn'
    assert system_health.check_backup(now + dt.timedelta(hours=60))[0]['level'] == 'fail'


def test_backup_check_small_and_complete(app, tmp_path, monkeypatch):
    """2026-12-07: nightly backups are small, Sunday's is complete. No complete one yet (the
    first week) is fine; one over 8 days old, or a Sunday with no room for it, warns."""
    from utils import system_health
    monkeypatch.setattr(system_health, 'LOG_ROOT', str(tmp_path))
    now = dt.datetime(2026, 12, 3, 9, 0)
    (tmp_path / 'backup').mkdir()
    (tmp_path / 'backup' / 'LAST_OK').write_text('2026-12-03 02:00:10\nx\n')
    ok_status = '2026-12-03 02:01:00 OK nightly x; off-server: copied to /mnt/nas'
    (tmp_path / 'backup' / 'LAST_STATUS').write_text(ok_status)
    assert system_health.check_backup(now)[0]['level'] == 'ok'                 # no LAST_FULL yet
    (tmp_path / 'backup' / 'LAST_FULL').write_text('2026-11-30 02:00:00\nx\n')
    assert system_health.check_backup(now)[0]['level'] == 'ok'
    (tmp_path / 'backup' / 'LAST_FULL').write_text('2026-11-23 02:00:00\nx\n')
    b = system_health.check_backup(now)[0]
    assert b['level'] == 'warn' and 'last complete one' in b['detail'] and 'backup.sh full' in b['fix']
    (tmp_path / 'backup' / 'LAST_FULL').write_text('2026-11-30 02:00:00\nx\n')
    (tmp_path / 'backup' / 'LAST_STATUS').write_text(
        ok_status + '; WARNING: no room for the weekly complete backup (30G free, about 40G needed); small one taken instead')
    b = system_health.check_backup(now)[0]
    assert b['level'] == 'warn' and 'no room for the weekly complete backup' in b['detail']


def test_migrations_check_names_what_is_missing(app):
    from db import db
    from utils import system_health
    with app.app_context():
        assert system_health.check_migrations([('main', db.engine)])[0]['level'] == 'ok'
        db.session.execute(text("DELETE FROM schema_migrations WHERE name = '0186_config_change_log.sql'"))
        db.session.commit()
        try:
            m = system_health.check_migrations([('main', db.engine)])[0]
            assert m['level'] == 'warn' and '0186_config_change_log.sql' in m['detail']
        finally:
            db.session.execute(text("INSERT INTO schema_migrations (name) VALUES ('0186_config_change_log.sql')"))
            db.session.commit()


def test_a_check_that_breaks_does_not_break_the_page(app, monkeypatch):
    from utils import system_health
    monkeypatch.setattr(system_health, 'check_disk', lambda: 1 / 0)
    with app.app_context():
        checks = system_health.run_checks()
    broken = [c for c in checks if 'ZeroDivisionError' in c['detail']]
    assert len(broken) == 1 and broken[0]['level'] == 'warn'


def test_overall():
    from utils.system_health import overall
    assert overall([{'level': 'ok'}, {'level': 'info'}]) == 'ok'
    assert overall([{'level': 'ok'}, {'level': 'warn'}]) == 'warn'
    assert overall([{'level': 'fail'}, {'level': 'warn'}]) == 'fail'


def test_readiness_gives_states_only(app):
    from routes.health_bp import readiness
    with app.test_request_context('/readiness'):
        resp, code = readiness()
    body = resp.get_json()
    assert code in (200, 503) and body['status'] in ('ready', 'degraded', 'not_ready')
    assert set(body['checks'].values()) <= {'ok', 'warn', 'fail'}       # no detail leaves


# ── V4: the alert emails ─────────────────────────────────────────────────────

def _chk(key, level):
    return {'key': key, 'label': key.title(), 'level': level, 'detail': f'{key} is {level}', 'fix': f'fix {key}'}


def test_alerts_once_per_change_and_daily(app):
    from utils import health_alerts
    sent = []
    sender = lambda s, b, h: sent.append(s)
    t = dt.datetime(2026, 12, 3, 3, 0)          # before the daily hour
    with app.app_context():
        assert health_alerts.run(t, [_chk('import', 'fail')], sender) == 'off'     # nobody set
        _run(app, "INSERT INTO settings (key, value) VALUES ('health_alert_recipients', 'it@laumc.com') "
                  "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value")
        # the state recorded while off is the starting point: no burst when recipients appear
        assert health_alerts.run(t, [_chk('import', 'fail')], sender) == 'quiet'
        assert health_alerts.run(t, [_chk('import', 'ok'), _chk('disk', 'ok')], sender) == 'RAYD: back to normal'
        r = health_alerts.run(t, [_chk('import', 'ok'), _chk('disk', 'warn')], sender)
        assert r == 'RAYD: 1 problem needs attention'
        assert health_alerts.run(t, [_chk('import', 'ok'), _chk('disk', 'warn')], sender) == 'quiet'
        assert health_alerts.run(t, [_chk('import', 'fail'), _chk('disk', 'warn')], sender) == 'RAYD: 1 problem needs attention'
        # the daily check, once
        t8 = t.replace(hour=8)
        assert health_alerts.run(t8, [_chk('import', 'fail'), _chk('disk', 'warn')], sender) == 'RAYD daily check: 2 open problems'
        assert health_alerts.run(t8.replace(hour=9), [_chk('import', 'fail'), _chk('disk', 'warn')], sender) == 'quiet'
    assert len(sent) == 4


def test_alert_retried_when_the_send_fails(app):
    from utils import health_alerts
    _run(app, "INSERT INTO settings (key, value) VALUES ('health_alert_recipients', 'it@laumc.com') "
              "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value")
    t = dt.datetime(2026, 12, 3, 3, 0)

    def broken(*a):
        raise RuntimeError('relay down')
    with app.app_context():
        health_alerts.run(t, [_chk('import', 'ok')], lambda *a: None)
        assert health_alerts.run(t, [_chk('import', 'fail')], broken) == 'error'
        assert 'relay down' in health_alerts.load_state()['last_error']
        assert health_alerts.run(t, [_chk('import', 'fail')], lambda *a: None) == 'RAYD: 1 problem needs attention'
        assert 'last_error' not in health_alerts.load_state()


def test_alert_message_says_what_to_do():
    from utils import health_alerts
    checks = [_chk('import', 'fail'), _chk('disk', 'warn'), _chk('backup', 'ok')]
    subject, body, html_body = health_alerts.compose(checks, [checks[0]], [checks[2]], False,
                                                     dt.datetime(2026, 12, 3, 9, 15))
    assert subject == 'RAYD: 1 problem needs attention'
    assert 'NEEDS ATTENTION' in body and 'What to do: fix import' in body and 'STILL OPEN' in body
    assert '03/12/2026 09:15' in body and 'fix disk' in html_body


# ── V7: who changed what ─────────────────────────────────────────────────────

def _changes(app):
    from db import db
    with app.app_context():
        return [dict(r) for r in db.session.execute(text(
            "SELECT changed_by, table_name, action, row_key, old_values, new_values "
            "FROM config_change_log ORDER BY id")).mappings()]


def test_change_log_records_people_not_jobs(app):
    from db import db
    _run(app, "INSERT INTO settings (key, value) VALUES ('shift_morning_start', '07:00') "
              "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value")
    assert _changes(app) == []                                   # no person: not recorded
    with app.test_request_context('/'):
        g._login_user = FakeUser('administrator', 77)
        db.session.execute(text("UPDATE settings SET value = '07:30' WHERE key = 'shift_morning_start'"))
        db.session.execute(text("UPDATE settings SET value = '07:30' WHERE key = 'shift_morning_start'"))  # same value
        db.session.execute(text("INSERT INTO settings (key, value) VALUES ('smtp_password', 'hunter2') "
                                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"))
        db.session.execute(text("UPDATE settings SET value = 'hunter3' WHERE key = 'smtp_password'"))
        db.session.commit()
    rows = _changes(app)
    assert len(rows) == 3
    assert rows[0]['changed_by'] == '77:test-administrator' and rows[0]['action'] == 'changed'
    assert rows[0]['row_key'] == 'shift_morning_start'
    assert rows[0]['old_values'] == {'value': '07:00'} and rows[0]['new_values'] == {'value': '07:30'}
    assert rows[1]['new_values']['value'] == '***' and rows[2]['action'] == 'changed'
    assert rows[2]['old_values'] == {'value': '***'} and rows[2]['new_values'] == {'value': '***'}
    assert 'hunter' not in json.dumps(rows, default=str)


def test_change_log_on_devices_and_the_page(app, client):
    from db import db
    from utils import change_log
    with app.test_request_context('/'):
        g._login_user = FakeUser('cht', 5)
        db.session.execute(text("INSERT INTO aetitle_modality_map (aetitle, modality) VALUES ('TESTCT1', 'CT')"))
        db.session.commit()
        rows = change_log.recent(db.engine)
    assert rows[0]['what'] == 'Device' and rows[0]['key'] == 'TESTCT1' and rows[0]['who'] == 'test-cht'
    assert 'modality=CT' in rows[0]['detail']
    html = client.get('/admin/system-status', headers=ADMIN).get_data(as_text=True)
    assert 'TESTCT1' in html and 'Recent changes' in html


# ── V3: the page ─────────────────────────────────────────────────────────────

def test_page_for_settings_roles_only(app, client):
    r = client.get('/admin/system-status', headers=ADMIN)
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    for part in ('Health checks', 'Alert emails', 'Recent changes', 'Nightly import', 'data-explain="sys-checks"'):
        assert part in html
    assert client.get('/admin/system-status', headers=USER).status_code == 403


def test_save_recipients_checks_domains_and_is_logged(app, client):
    _run(app, "INSERT INTO settings (key, value) VALUES ('smtp_allowed_domains', 'laumc.com') "
              "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value")
    r = client.post('/admin/system-status/alerts', json={'recipients': 'it@gmail.com'}, headers=ADMIN)
    assert r.status_code == 400 and 'allowed domains' in r.get_json()['message']
    r = client.post('/admin/system-status/alerts', json={'recipients': 'IT@laumc.com; manager@laumc.com'}, headers=ADMIN)
    assert r.status_code == 200 and r.get_json()['recipients'] == ['it@laumc.com', 'manager@laumc.com']
    from utils import health_alerts
    with app.app_context():
        assert health_alerts.recipients() == ['it@laumc.com', 'manager@laumc.com']
    logged = [c for c in _changes(app) if c['row_key'] == 'health_alert_recipients']
    assert logged and logged[-1]['changed_by'] == '4242:test-administrator'
    r = client.post('/admin/system-status/alerts', json={'recipients': ''}, headers=ADMIN)
    assert r.get_json()['message'] == 'Alert emails are off.'
    assert client.post('/admin/system-status/alerts', json={'recipients': ''}, headers=USER).status_code == 403

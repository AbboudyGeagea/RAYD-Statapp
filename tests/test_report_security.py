"""
tests/test_report_security.py
────────────────────────────────────────────────────────────────
The security review of Reports 22, 23 and 25 (2026-12-14), pinned through the real routes:

    access     every route of a numbered report needs that report (routes/report_registry.py),
               not only /viewer/<id>; the conflict COUNT stays open (the Super Report shows it)
    licence    an export is refused before any query when the licence has no export
    exports    a cell that starts like a formula reaches the file as text; the file name in
               Content-Disposition carries no request value unchecked
    input      a date or an age that is not one is a 400, not a 500
    settings   the shift hours of Report 25 need the settings capability and are hours 0-23
    Report 23  its stored query is patched by text: without the text the site filter attaches
               to, the report reads nothing rather than every hospital
"""
import pytest
from sqlalchemy import text

from test_roles_access import hdr, people, sites, tick  # noqa: F401
from test_report_22_volume import ctx, sql, device, study  # noqa: F401

from utils.safe_export import attachment, csv_cell, csv_row, safe_filename

ADMIN = {'X-Test-Role': 'administrator'}
OCTOBER = {'start_date': '2026-10-01', 'end_date': '2026-10-31'}


# ── the helpers ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize('value', ['=HYPERLINK("http://x","y")', '+1+1', '-2+3', '@SUM(A1)',
                                   '\t=1', '\r=1'])
def test_a_cell_that_starts_like_a_formula_is_text(value):
    assert csv_cell(value) == "'" + value


@pytest.mark.parametrize('value', ['CT', 'Smith, John', '', None, 5, -5, 2.5])
def test_other_cells_are_unchanged(value):
    assert csv_cell(value) == value


def test_a_row_is_escaped_cell_by_cell():
    assert csv_row(['=1', 'CT', -3]) == ["'=1", 'CT', -3]


@pytest.mark.parametrize('name, expected', [
    ('READ_studies_2026-10-01_to_2026-10-31.csv', 'READ_studies_2026-10-01_to_2026-10-31.csv'),
    ('a"; filename=evil.exe', 'a_filename_evil.exe'),
    ('x\r\nSet-Cookie: s=1.csv', 'x_Set-Cookie_s_1.csv'),
    ('../../etc/passwd', 'etc_passwd'),
    ('', 'export'),
])
def test_a_file_name_keeps_only_safe_characters(name, expected):
    assert safe_filename(name) == expected
    assert attachment(name) == f'attachment; filename="{expected}"'


# ── access: every route of the report, not only /viewer/<id> ──────────────────

REPORT_ROUTES = [
    ('get',  '/report/22', None),
    ('post', '/report/22/export', OCTOBER),
    ('post', '/report/22/status-drilldown', {**OCTOBER, 'status': 'READ'}),
    ('post', '/report/22/rows?chart=studies', OCTOBER),
    ('get',  '/report/23', None),
    ('post', '/report/23/export', OCTOBER),
    ('get',  '/patients/conflicts/export', None),
    ('get',  '/report/25/patient-journey?pid=123', None),
    ('post', '/report/25/save-shifts', {'morning_start': '7'}),
]


@pytest.mark.parametrize('method, url, data', REPORT_ROUTES)
def test_a_user_without_the_report_cannot_read_it_by_url(client, people, method, url, data):
    uid = people('noreports', 'user')
    response = getattr(client, method)(url, data=data, headers=hdr(uid))
    assert response.status_code == 403


def test_the_report_granted_opens_and_only_that_one(app, client, people, sites):
    uid = people('r22', 'user')
    tick(app, uid, sites['RH'], report=22)
    assert client.post('/report/22/export', data=OCTOBER, headers=hdr(uid)).status_code == 200
    assert client.post('/report/23/export', data=OCTOBER, headers=hdr(uid)).status_code == 403


def test_the_conflict_count_stays_open_for_the_super_report(client, people):
    uid = people('countonly', 'user')
    response = client.get('/patients/conflicts', headers=hdr(uid))
    assert response.status_code == 200
    assert set(response.get_json()) == {'count', 'error'}


# ── licence: refused before any query ─────────────────────────────────────────

@pytest.mark.parametrize('url, data', [
    ('/report/22/export', OCTOBER),
    ('/report/22/rows?chart=studies', OCTOBER),
    ('/report/22/status-drilldown', {**OCTOBER, 'status': 'READ', 'export': '1'}),
    ('/report/23/export', OCTOBER),
])
def test_an_export_the_licence_does_not_hold_is_refused(app, client, url, data, monkeypatch):
    monkeypatch.setitem(app.config, 'LICENSE', {'export': False})
    response = client.post(url, data=data, headers=ADMIN)
    assert response.status_code == 403
    assert 'license' in response.get_json()['error'].lower()


# ── exports: text stays text, file names are clean ────────────────────────────

@pytest.fixture
def formula_study():
    device('CT1', 'CT')
    study(9101, 'CT1', modality='CT')
    sql("""UPDATE etl_didb_studies
           SET referring_physician_first_name = '=HYPERLINK("http://evil","click")',
               study_status = 'READ'
           WHERE study_db_uid = 9101""")
    yield
    sql("DELETE FROM etl_didb_studies WHERE study_db_uid = 9101")


def test_the_raw_export_writes_a_formula_as_text(client, formula_study):
    body = client.post('/report/22/export', data=OCTOBER, headers=ADMIN).get_data(as_text=True)
    assert '\'=HYPERLINK(""http://evil""' in body
    assert ',=HYPERLINK' not in body and ',"=HYPERLINK' not in body


def test_the_status_drilldown_export_writes_a_formula_as_text(client, formula_study):
    response = client.post('/report/22/status-drilldown',
                           data={**OCTOBER, 'status': 'READ', 'export': '1'}, headers=ADMIN)
    body = response.get_data(as_text=True)
    assert '\'=HYPERLINK(""http://evil""' in body


def test_the_status_cannot_shape_the_download_header(client, formula_study):
    response = client.post('/report/22/status-drilldown',
                           data={**OCTOBER, 'status': 'READ"; filename=x.exe', 'export': '1'},
                           headers=ADMIN)
    response.get_data()
    assert response.headers['Content-Disposition'] == (
        'attachment; filename="READ_filename_x.exe_studies_2026-10-01_to_2026-10-31.csv"')


def test_the_modality_cannot_shape_the_download_header(client):
    response = client.post('/report/22/export', query_string={'modality': 'CT"; x=1'},
                           data=OCTOBER, headers=ADMIN)
    response.get_data()
    assert response.headers['Content-disposition'] == 'attachment; filename="raw_data_CT_x_1.csv"'


# ── input: a 400, not a 500 ───────────────────────────────────────────────────

@pytest.mark.parametrize('url, data', [
    ('/report/22/export', {'start_date': "2026-10-01'; --", 'end_date': '2026-10-31'}),
    ('/report/22/rows?chart=studies', {'start_date': '01/10/2026', 'end_date': '2026-10-31'}),
    ('/report/23/export', {'start_date': 'yesterday', 'end_date': '2026-10-31'}),
    ('/report/23/export', {**OCTOBER, 'f_age_min': 'ten'}),
    ('/report/23/export', {**OCTOBER, 'f_age_max': '-4'}),
])
def test_a_bad_date_or_age_is_a_400(client, url, data):
    assert client.post(url, data=data, headers=ADMIN).status_code == 400


# ── Report 25's shift hours ───────────────────────────────────────────────────

@pytest.fixture
def no_shift_settings():
    sql("DELETE FROM settings WHERE key LIKE 'shift\\_%'")
    yield
    sql("DELETE FROM settings WHERE key LIKE 'shift\\_%'")


def test_a_reader_of_report_25_cannot_change_the_shift_hours(app, client, people, sites, no_shift_settings):
    uid = people('r25', 'user')
    tick(app, uid, sites['RH'], report=25)
    response = client.post('/report/25/save-shifts', data={'morning_start': '3'}, headers=hdr(uid))
    assert response.status_code == 403
    from db import db
    assert db.session.execute(text("SELECT COUNT(*) FROM settings WHERE key LIKE 'shift\\_%'")).scalar() == 0


@pytest.mark.parametrize('hour', ['24', '-1', 'seven', '7; DROP TABLE settings'])
def test_a_shift_hour_is_0_to_23(client, no_shift_settings, hour):
    assert client.post('/report/25/save-shifts', data={'morning_start': hour},
                       headers=ADMIN).status_code == 400


def test_an_administrator_saves_the_shift_hours(client, no_shift_settings):
    response = client.post('/report/25/save-shifts', data={'morning_start': '6', 'morning_end': '14'},
                           headers=ADMIN)
    assert response.status_code == 302
    from db import db
    saved = dict(db.session.execute(text("SELECT key, value FROM settings WHERE key LIKE 'shift\\_%'")).all())
    assert saved == {'shift_morning_start': '6', 'shift_morning_end': '14'}


def test_a_bad_stored_hour_falls_back_to_its_default_alone(no_shift_settings):
    sql("INSERT INTO settings (key, value) VALUES ('shift_morning_start', 'x'), ('shift_night_start', '22')")
    from routes.report_25 import _load_shift_config
    hours = _load_shift_config()
    assert hours['morning_start'] == 7 and hours['night_start'] == 22


# ── Report 23 fails closed ────────────────────────────────────────────────────

def test_report_23_reads_nothing_when_its_site_filter_cannot_attach(app):
    from db import db
    from routes.report_23 import get_report_config
    original = db.session.execute(text("SELECT report_sql_query FROM report_template WHERE report_id = 23")).scalar()
    assert 'WHERE 1=1' in original
    try:
        sql("UPDATE report_template SET report_sql_query = replace(report_sql_query, 'WHERE 1=1', 'WHERE true') "
            "WHERE report_id = 23")
        with app.test_request_context('/report/23', data=OCTOBER, method='POST'):
            base_sql = get_report_config({})[0]
        assert base_sql is None
    finally:
        sql("UPDATE report_template SET report_sql_query = :q WHERE report_id = 23", q=original)

    with app.test_request_context('/report/23', data=OCTOBER, method='POST'):
        assert 'rh_site_id' in get_report_config({})[0]

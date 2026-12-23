"""
tests/test_report_panel_port.py — LAUMC's report UI on CHN (2026-12-23): Reports 22, 25 and 36 on
the shared left panel, saved presets and the studies-behind-the-tree Excel on Report 22, and JIT
off on the heaviest pages.

Tests that sign in hold no app context of their own (see test_security_review_port.py): the
database is reached through _db(), each call in a context of its own.
"""
import csv
import io

import pytest

from conftest import sign_in, sql

PERIOD = {'start_date': '2026-03-01', 'end_date': '2026-03-31'}


def _db(app, statement, **params):
    with app.app_context():
        res = sql(statement, **params)
        return res.fetchall() if res.returns_rows else None


def _grant(app, uid, *reports):
    for rid in reports:
        _db(app, "INSERT INTO report_template (report_id, report_name) VALUES (:r, :n) ON CONFLICT DO NOTHING",
            r=rid, n=f'Report {rid}')
        _db(app, "INSERT INTO report_access_control (user_id, report_template_id, is_enabled) VALUES (:u, :r, TRUE)",
            u=uid, r=rid)


def _side(html):
    assert html.count('aria-label="Report filters"') == 1, 'not exactly one shared panel'
    return html[html.index('aria-label="Report filters"'):html.index('</aside>')]


@pytest.fixture
def studies(app):
    """Two CT studies and one MR in March 2026, one CT with a formula in its description."""
    rows = ((990101, 'CT', 'FINAL', 'ACC-1', 'Head CT'), (990102, 'CT', 'FINAL', 'ACC-2', '=1+1'),
            (990103, 'MR', 'PRELIM', 'ACC-3', 'Knee MR'))
    for uid, mod, status, acc, desc in rows:
        _db(app, """INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_date, study_modality,
                                                  original_storing_ae, study_status, accession_number,
                                                  study_description, number_of_study_images)
                    VALUES (:u, :u, DATE '2026-03-10', :m, :m, :s, :a, :d, 12)""",
            u=uid, m=mod, s=status, a=acc, d=desc)
    _db(app, "INSERT INTO etl_patient_view (patient_db_uid, id, fallback_id) VALUES (990101, 'MRN-1', 'F-1')")
    # Report 22's page reads the modality from the map (one row per modality)
    added = [mod for mod in ('CT', 'MR')
             if not _db(app, "SELECT 1 FROM aetitle_modality_map WHERE aetitle = :m", m=mod)]
    for mod in added:
        _db(app, "INSERT INTO aetitle_modality_map (aetitle, modality) VALUES (:m, :m)", m=mod)
    yield
    for mod in added:
        _db(app, "DELETE FROM aetitle_modality_map WHERE aetitle = :m", m=mod)
    _db(app, "DELETE FROM etl_didb_studies WHERE study_db_uid BETWEEN 990101 AND 990103")
    _db(app, "DELETE FROM etl_patient_view WHERE patient_db_uid = 990101")


# ── the shared panel ─────────────────────────────────────────────────────────

@pytest.mark.parametrize('url, pairs', [
    ('/report/22', (('f_status', 'f_status_active'), ('f_mod', 'f_mod_active'),
                    ('f_class', 'f_class_active'), ('f_sex', 'f_sex_active'))),
    ('/report/25', (('patient_class', 'class_enabled'), ('modality', 'mod_enabled'),
                    ('aetitle', 'ae_enabled'), ('patient_location', 'loc_enabled'))),
    ('/report/36', (('patient_class', 'class_enabled'), ('modality', 'mod_enabled'),
                    ('patient_location', 'loc_enabled'))),
])
def test_the_report_draws_the_shared_panel(app, people, url, pairs):
    client = sign_in(app, people(f'panel{url[-2:]}', 'admin'))
    mod, mod_tick = next(p for p in pairs if 'mod' in p[0])
    page = client.get(url, query_string={**PERIOD, mod: 'CT', mod_tick: 'on'})
    assert page.status_code == 200, page.get_data(as_text=True)[:400]
    side = _side(page.get_data(as_text=True))
    assert 'name="start_date" value="2026-03-01"' in side
    for name, toggle in pairs:
        assert f'name="{name}" multiple' in side and f'name="{toggle}"' in side
    assert '<option value="CT" selected>CT</option>' in side          # the choice shows at once
    assert 'class="rfp-generate">Generate</button>' in side


def test_a_tick_turned_off_stays_off_after_generate(app, people):
    client = sign_in(app, people('ticks', 'admin'))
    first = _side(client.get('/report/25').get_data(as_text=True))
    assert first.count('class="rfp-tick" checked') == 4               # before the first Generate: on
    after = _side(client.get('/report/25', query_string={**PERIOD, 'mod_enabled': 'on'}).get_data(as_text=True))
    assert 'name="mod_enabled" class="rfp-tick" checked' in after
    assert 'name="class_enabled" class="rfp-tick" checked' not in after
    assert 'name="active_tab"' in after and "rfpExport('/report/25/export')" in after


def test_report_22_filters_take_several_values_and_exclude(app, people, studies):
    uid = people('r22_multi', 'viewer')
    _grant(app, uid, 22)
    client = sign_in(app, uid)

    def statuses(**query):
        r = client.post('/report/22/export', data={**PERIOD, **query})
        assert r.status_code == 200
        return sorted(row[4] for row in list(csv.reader(io.StringIO(r.get_data(as_text=True))))[1:])

    assert statuses() == ['FINAL', 'FINAL', 'PRELIM']
    assert statuses(f_mod='CT', f_mod_active='on') == ['FINAL', 'FINAL']
    assert statuses(f_mod=['CT', 'MR'], f_mod_active='on') == ['FINAL', 'FINAL', 'PRELIM']
    assert statuses(f_mod='CT', f_mod_active='on', f_mod_mode='exclude') == ['PRELIM']
    assert statuses(f_mod='CT') == ['FINAL', 'FINAL', 'PRELIM']       # tick off: no filter


# ── saved presets (Report 22) ────────────────────────────────────────────────

URL = '/report/22/presets'


@pytest.fixture(autouse=True)
def _report_22_template(app):
    """saved_reports.base_report_id points at report_template: Report 22 must have its row."""
    _db(app, "INSERT INTO report_template (report_id, report_name) VALUES (22, 'Report 22') ON CONFLICT DO NOTHING")


def test_report_22_shows_the_presets_under_its_panel(app, people):
    client = sign_in(app, people('rp_page', 'admin'))
    html = client.get('/report/22').get_data(as_text=True)
    assert 'id="rp-presets" data-report="22"' in html and 'js/report_presets.js' in html


def test_a_preset_is_saved_listed_replaced_by_name_and_deleted(app, people):
    client = sign_in(app, people('rp_admin', 'admin'))
    panel = {'start_date': ['2026-10-01'], 'f_mod': ['CT', 'MR'], 'f_mod_active': ['on'],
             'f_mod_mode': ['exclude'], 'bad key!': ['x'], 'empty': ['']}
    r = client.post(URL, json={'name': '  October   CT/MR ', 'filters': panel})
    assert r.get_json()['success'] and r.get_json()['name'] == 'October CT/MR'
    got = client.get(URL).get_json()
    assert [p['name'] for p in got] == ['October CT/MR']
    assert got[0]['filters'] == {'start_date': ['2026-10-01'], 'f_mod': ['CT', 'MR'],
                                 'f_mod_active': ['on'], 'f_mod_mode': ['exclude']}
    again = client.post(URL, json={'name': 'October CT/MR', 'filters': {'f_mod': ['US']}})
    assert again.get_json()['id'] == got[0]['id']                       # same name: replaced
    assert client.post(URL, json={'name': ' ', 'filters': {}}).status_code == 400
    assert client.delete(f"{URL}/{got[0]['id']}").get_json()['success']
    assert client.get(URL).get_json() == []


def test_each_person_sees_their_own_and_only_with_the_report(app, people):
    admin = sign_in(app, people('rp_mine', 'admin'))
    other = sign_in(app, people('rp_other', 'admin'))
    viewer = sign_in(app, people('rp_viewer', 'viewer'))                # Report 22 not assigned
    mine = admin.post(URL, json={'name': 'Mine', 'filters': {'f_mod': ['CT']}}).get_json()
    assert other.get(URL).get_json() == []
    assert other.delete(f"{URL}/{mine['id']}").status_code == 404
    assert viewer.get(URL).status_code == 403
    assert viewer.post(URL, json={'name': 'x', 'filters': {}}).status_code == 403
    assert 'Mine' not in admin.get('/viewer/super-report/saved').get_data(as_text=True)  # kept apart


# ── the studies behind the tree (Report 22) ──────────────────────────────────

def test_the_studies_file_holds_the_trees_studies(app, people, studies):
    import openpyxl
    uid = people('r22_rows', 'viewer')
    _grant(app, uid, 22)
    client = sign_in(app, uid)
    r = client.post('/report/22/rows', data={**PERIOD, 'f_mod': 'CT', 'f_mod_active': 'on'})
    assert r.status_code == 200
    assert r.headers['Content-disposition'] == 'attachment; filename="report22_studies_2026-03-01_2026-03-31.xlsx"'
    sheet = openpyxl.load_workbook(io.BytesIO(r.data)).active
    rows = [row for row in sheet.iter_rows(min_row=4, values_only=True)]
    assert sorted(r[2] for r in rows) == ['ACC-1', 'ACC-2']
    assert {r[2]: r[3] for r in rows}['ACC-1'] == 'MRN-1'
    assert {r[2]: r[5] for r in rows}['ACC-2'] == '=1+1'               # text, not a formula
    page = client.get('/report/22', query_string=PERIOD).get_data(as_text=True)
    assert "rfpExport('/report/22/rows')" in page and 'Studies (Excel)' in page


def test_the_studies_file_needs_the_report_and_the_licence(app, people):
    viewer = sign_in(app, people('r22_rows_no', 'viewer'))
    assert viewer.post('/report/22/rows', data=PERIOD).status_code == 403
    uid = people('r22_rows_lic', 'viewer')
    _grant(app, uid, 22)
    client = sign_in(app, uid)
    lic = app.config['LICENSE']
    app.config['LICENSE'] = {**lic, 'export': False}
    try:
        assert client.post('/report/22/rows', data=PERIOD).status_code == 403
    finally:
        app.config['LICENSE'] = lic


# ── JIT ───────────────────────────────────────────────────────────────────────

def test_jit_off_lasts_the_transaction(app):
    from sqlalchemy import text
    from db import db
    from utils.pg_tuning import jit_off
    with app.app_context():
        jit_off()
        assert db.session.execute(text("SHOW jit")).scalar() == 'off'
        db.session.rollback()
        assert db.session.execute(text("SHOW jit")).scalar() != 'off' or \
            db.session.execute(text("SELECT reset_val FROM pg_settings WHERE name = 'jit'")).scalar() == 'off'
        db.session.rollback()

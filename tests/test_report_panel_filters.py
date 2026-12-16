"""
tests/test_report_panel_filters.py — the filters added on 2026-12-16 (operator: "is there any
filter we can add on report 27? 35? ... report 36, each end-user can filter specific rad, res"):

    Report 27   the shared panel; Modality and RIS Room on the RIS tab, Room, HIS location and
                Patient class on the HIS tab, in the figures and in the downloads
    Report 35   Technician, RIS Room, Patient Class, Patient Location next to Modality; an overlap
                is still worked out against every exam, whoever did it
    Report 36   one row per person, named as the KPI card names them, for the tabs' name filter
    the values  asked for by the page that needs them, kept, and only for who may open the report
"""
from datetime import date, datetime, timedelta

import pytest
from sqlalchemy import text
from werkzeug.datastructures import MultiDict

pd = pytest.importorskip('pandas')

ADMIN = {'X-Test-Role': 'administrator'}
NOV = {'start_date': '2026-11-02', 'end_date': '2026-11-02'}


@pytest.fixture(autouse=True)
def ctx(app):
    from db import db
    from routes import report_cache
    report_cache._store.clear()
    with app.app_context():
        yield
        db.session.rollback()
    report_cache._store.clear()


def sql(statement, **params):
    from db import db
    db.session.execute(text(statement), params)
    db.session.commit()


def device(ae, modality, room):
    sql("""INSERT INTO aetitle_modality_map (aetitle, modality, room_name, station_name, site_id)
           VALUES (:a, :m, :r, :r, (SELECT id FROM sites WHERE is_default LIMIT 1))""", a=ae, m=modality, r=room)


# ── Report 27, RIS orders vs PACS ─────────────────────────────────────────────

@pytest.fixture
def orders():
    """Three CT orders (one only booked, on the second CT) and one MR order, 2 Nov 2026."""
    device('PF_CT1', 'CT', 'CT one'); device('PF_CT2', 'CT', 'CT two'); device('PF_MR', 'MR', 'MR one')
    for k, ae, modality in ((97001, 'PF_CT1', 'CT'), (97002, 'PF_CT2', 'CT'), (97003, 'PF_MR', 'MR')):
        sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, storing_ae, study_date, study_modality, study_status)
               VALUES (:k, :k, :ae, '2026-11-02', :m, 'APPROVED')""", k=k, ae=ae, m=modality)
    for k, study, modality, booked, status in ((97001, 97001, 'CT', 'PF_CT1', 'CM'), (97002, 97002, 'CT', 'PF_CT2', 'CM'),
                                               (97003, 97003, 'MR', 'PF_MR', 'CM'), (97004, None, 'CT', 'PF_CT2', 'CA')):
        sql("""INSERT INTO etl_orders (order_dbid, accession_number, order_status, scheduled_datetime, study_db_uid,
                                       modality, booked_ae_title, has_study, patient_dbid, proc_id, proc_text,
                                       order_control, site_id)
               VALUES (:k, :a, :s, '2026-11-02 09:00', :st, :m, :b, :h, '97', :p, '=1+1', 'SAP_PROD',
                       (SELECT id FROM sites WHERE is_default LIMIT 1))""",
            k=k, a=f'PF{k}', s=status, st=study, m=modality, b=booked, h=study is not None, p=f'P{modality}')


def rows_27(client, url='/report/27/export', **query):
    import csv
    import io
    r = client.post(url, headers=ADMIN, data={**NOV, **query})
    assert r.status_code == 200, r.get_data(as_text=True)[:300]
    return list(csv.DictReader(io.StringIO(r.get_data(as_text=True))))


def test_report_27_keeps_the_picked_modality_and_room(client, orders):
    ids = lambda rows: sorted(int(r['order_dbid']) - 97000 for r in rows)
    assert ids(rows_27(client)) == [1, 2, 3, 4]
    assert ids(rows_27(client, modality='ct', mod_enabled='on')) == [1, 2, 4]
    # a room by its RIS name: the orders done there and the one only booked there
    assert ids(rows_27(client, aetitle='CT two', ae_enabled='on')) == [2, 4]
    assert ids(rows_27(client, aetitle='CT two')) == [1, 2, 3, 4]                  # its tick is off
    assert ids(rows_27(client, modality='MR', mod_enabled='on', aetitle='CT two', ae_enabled='on')) == []
    cancelled = rows_27(client, '/report/27/export-cancelled', modality='CT', mod_enabled='on')
    assert [r['Accession Number'] for r in cancelled] == ['PF97004']
    assert rows_27(client, '/report/27/export-cancelled', modality='MR', mod_enabled='on') == []


def test_report_27_compares_the_same_exams_on_both_sides(client, orders):
    from routes.report_27 import _build_system_agreement
    months = lambda chosen: [(m['ris_studies'], m['pacs_approved'])
                             for m in _build_system_agreement('2026-11-02', '2026-11-02', chosen)['months']]
    assert months(None) == [(3, 3)]
    assert months({'modality': ['CT']}) == [(2, 2)]
    assert months({'aetitle': ['PF_CT2']}) == [(1, 1)]


def test_report_27_the_page_and_its_filters(client, orders):
    page = client.get('/report/27', headers=ADMIN, query_string={**NOV, 'modality': 'MR', 'mod_enabled': 'on'}).get_data(as_text=True)
    assert "rfpExport('/report/27/export')" in page and "rfpExport('/report/27/export-cancelled')" in page
    assert 'name="tab" id="rfp-hidden-tab" value="ris"' in page
    none = client.get('/report/27', headers=ADMIN, query_string={**NOV, 'modality': 'NM', 'mod_enabled': 'on'}).get_data(as_text=True)
    assert 'No RIS order in this range with these filters' in none


def test_report_27_bad_dates_formulas_and_the_licence(app, client, orders, monkeypatch):
    for url in ('/report/27/export', '/report/27/export-cancelled', '/report/27/export-his-ris'):
        assert client.post(url, headers=ADMIN, data={'start_date': 'x', 'end_date': '2026-11-02'}).status_code == 400
        assert client.post(url, headers=ADMIN, data={}).status_code == 400
    assert client.get('/report/27', headers=ADMIN, query_string={'start_date': 'x'}).status_code == 400
    assert {r['proc_text'] for r in rows_27(client)} == {"'=1+1"}                 # text, not a formula
    monkeypatch.setitem(app.config, 'LICENSE', {'export': False})
    for url in ('/report/27/export', '/report/27/export-cancelled', '/report/27/export-his-ris'):
        assert client.post(url, headers=ADMIN, data=NOV).status_code == 403


# ── Report 35 ─────────────────────────────────────────────────────────────────

TODAY = date.today()
TEN = datetime.combine(TODAY, datetime.min.time()) + timedelta(hours=10)


@pytest.fixture
def technicians():
    """One CT room, three exams: ANNA 10:00-10:40, BOB from 10:20 (overlaps hers), ANNA later."""
    device('PF_T1', 'CT', 'CT tech one'); device('PF_T2', 'CT', 'CT tech two')
    for key, first in ((97101, 'Anna'), (97102, 'Bob')):
        sql("""INSERT INTO std_resources_ris (resource_id_key, first_name, last_name, role_code)
               VALUES (:k, :f, 'Tech', 'TEC') ON CONFLICT (resource_id_key) DO NOTHING""", k=key, f=first)
    for k, who, ae, cls, arrived, done in ((97201, 97101, 'PF_T1', 'O', 0, 40), (97202, 97102, 'PF_T2', 'I', 20, 50),
                                           (97203, 97101, 'PF_T1', 'O', 90, 110)):
        sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_instance_uid, accession_number, storing_ae,
                                             study_date, study_modality, patient_class, patient_location)
               VALUES (:k, :k, :x, :a, :ae, :d, 'CT', :c, 'DEF')""", k=k, x=f'1.97.{k}', a=f'PF{k}', ae=ae, d=TODAY, c=cls)
        sql("""INSERT INTO std_pps (pps_key, study_instance_uid, performing_ae_title, start_datetime, end_datetime)
               VALUES (:k, :x, :ae, :s, :e)""", k=k, x=f'1.97.{k}', ae=ae, s=TEN + timedelta(minutes=arrived),
            e=TEN + timedelta(minutes=done))
        sql("INSERT INTO std_pps_person_reference (pps_person_reference_key, pps_key, resource_id_key) VALUES (:k, :k, :w)", k=k, w=who)
        sql("INSERT INTO std_worklist_arrivals (site_worklist_key, pps_key, sps_id, arrived_at) VALUES (:k, :k, :a, :t)",
            k=k, a=f'PF{k}', t=TEN + timedelta(minutes=arrived))
        sql("INSERT INTO std_worklist_exam_done (site_worklist_key, pps_key, exam_done_at) VALUES (:k, :k, :t)",
            k=k, t=TEN + timedelta(minutes=done))


def tech(**filters):
    from routes.report_35 import get_technician_tat_data
    return get_technician_tat_data(MultiDict({'start_date': TODAY.isoformat(), 'end_date': TODAY.isoformat(), **filters}))['tech_data']


def test_report_35_by_technician_room_and_class(technicians):
    assert tech()['summary']['total_completed'] == 3
    anna = tech(technician='anna tech', tech_enabled='on')
    assert [t['name'] for t in anna['by_technician']] == ['Anna Tech'] and anna['summary']['total_completed'] == 2
    # her overlap is with Bob's exam: still found, though his exam is not shown
    assert any('overlap' in f['flags'] for f in anna['flagged'])
    # and she is compared with everyone (30 min of 40, 30 and 20), not with herself
    assert anna['summary']['avg_tat'] == 30.0 and anna['by_technician'][0]['dept_delta'] == 0.0
    bob = tech(technician='Bob Tech', tech_enabled='on', modality='CT', mod_enabled='on')
    assert bob['summary']['avg_tat'] == 30.0 and bob['summary']['total_completed'] == 1
    assert tech(aetitle='CT tech two', ae_enabled='on')['summary']['total_completed'] == 1
    assert tech(patient_class='I', class_enabled='on')['summary']['total_completed'] == 1
    assert tech(patient_location='ER', loc_enabled='on')['summary']['total_completed'] == 0      # nobody: no error
    assert tech(technician='Bob Tech')['summary']['total_completed'] == 3                        # its tick is off


def test_report_35_the_page_the_names_and_a_bad_date(client, technicians):
    query = {'start_date': TODAY.isoformat(), 'end_date': TODAY.isoformat()}
    page = client.get('/report/35', headers=ADMIN, query_string={**query, 'technician': 'Anna Tech', 'tech_enabled': 'on'})
    html = page.get_data(as_text=True)
    assert page.status_code == 200 and '<option value="Anna Tech" selected>' in html and 'never marked done are left out' in html
    names = client.get('/api/filter-options', headers=ADMIN, query_string={'keys': 'technicians'}).get_json()['technicians']
    assert {'Anna Tech', 'Bob Tech'} <= set(names)
    assert client.get('/report/35', headers=ADMIN, query_string={'start_date': 'x'}).status_code == 400
    assert client.post('/report/35/export', headers=ADMIN, data={'start_date': 'x'}).status_code == 400


# ── Report 36 ─────────────────────────────────────────────────────────────────

def test_report_36_one_row_per_person_for_the_name_filter(client):
    from routes.report_36 import get_resident_radiologist_tat
    device('PF_R1', 'CT', 'Room r one'); device('PF_R2', 'MR', 'Room r two')
    sql("""INSERT INTO pacs_user_role_override (login_id, role) VALUES ('PF.RAD', 'radiologists'), ('PF.RES', 'residents')
           ON CONFLICT DO NOTHING""")
    sql("""INSERT INTO physician_alias_map (alias, canonical_name) VALUES ('pf.rad@ad', 'Dr Curated Name')
           ON CONFLICT (alias) DO NOTHING""")
    # the radiologist: 1 h, 2 h on CT and 9 h on MR after the PACS arrival: median 2 h, not a mean of medians
    for k, ae, hours in ((97301, 'PF_R1', 1), (97302, 'PF_R1', 2), (97303, 'PF_R2', 9)):
        sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_instance_uid, storing_ae, study_date,
                                             study_modality, patient_class, insert_time, rep_prelim_signed_by, rep_prelim_timestamp,
                                             rep_study_last_composed_by, rep_study_last_composed_ts)
               VALUES (:k, :k, :x, :ae, :d, 'CT', 'O', :i, 'pf.res@ad', :p, 'pf.rad@ad', :c)""",
            k=k, x=f'1.97.{k}', ae=ae, d=TODAY, i=TEN, p=TEN + timedelta(minutes=30), c=TEN + timedelta(hours=hours))
    form = MultiDict({'start_date': TODAY.isoformat(), 'end_date': TODAY.isoformat()})
    pacs = get_resident_radiologist_tat(form)['pacs']
    rad = next(r for r in pacs['people']['radiologists'] if r['resident_name'] == 'PF.RAD')
    assert (rad['n'], float(rad['median_tat_h']), rad['bucket_0_3h'], rad['bucket_5h_plus']) == (3, 2.0, 2, 1)
    assert rad['person'] == 'Dr Curated Name'                                  # as the KPI card names them
    res = next(r for r in pacs['people']['residents'] if r['resident_name'] == 'PF.RES')
    assert res['n'] == 3 and res['person'] == 'Pf Res'
    # the chart's rows are still per modality and class, with no whole-person row among them
    cells = [r for r in pacs['radiologists'] if r['resident_name'] == 'PF.RAD']
    assert sorted(r['modality'] for r in cells) == ['CT', 'MR'] and all(r['person'] == 'Dr Curated Name' for r in cells)
    for part, prefix in (('radiologists', 'r36-rad'), ('residents', 'r36-res')):
        html = client.get(f'/report/36/part/{part}', headers=ADMIN, query_string=dict(form)).get_data(as_text=True)
        assert f'id="{prefix}-pick" multiple' in html and f'id="{prefix}-people"' in html


# ── the values ────────────────────────────────────────────────────────────────

def test_the_values_are_kept_and_only_for_who_may_open_the_report(client, monkeypatch):
    from db import db
    from routes import report_cache
    first = report_cache.get_filter_options(db)
    monkeypatch.setattr(db.session, 'execute', lambda *a, **k: pytest.fail('read again'))
    assert report_cache.get_filter_options(db) is first            # it was read anew on every page until 2026-12-16
    monkeypatch.undo()
    got = client.get('/api/filter-options', headers={'X-Test-Role': 'user'}, query_string={'keys': 'technicians'}).get_json()
    assert 'technicians' not in got and 'modalities' in got        # no access to Report 35: no staff names

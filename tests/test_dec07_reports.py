"""
tests/test_dec07_reports.py — the operator's list of 2026-12-07 (docs/LAUMC_NEXT_SESSION.md):
  2A/4A  Report 36 and Report 27 renamed (migration 0187)
  2C     Report 36 has saved filters (the shared presets)
  2D     Report 36 leaves out ER studies, exactly those Report 38 counts
  4B/4C  Report 27's HIS tab: MRN, visit number, HIS accession; cancellations on both sides
  5A     the left panel's device filter lists RIS rooms; a room stands for its AE titles
"""
import os
from datetime import date, datetime

import pytest
from sqlalchemy import text
from werkzeug.datastructures import MultiDict

ADMIN = {'X-Test-Role': 'administrator'}
DAY = date(2026, 10, 15)
PERIOD = {'start_date': '2026-10-01', 'end_date': '2026-10-31'}
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture
def sql(app):
    from db import db
    from routes.report_cache import cache_invalidate
    with app.app_context():
        def run(statement, **params):
            db.session.execute(text(statement), params)
            db.session.commit()
        cache_invalidate()
        yield run
        db.session.rollback()
        cache_invalidate()


def device(sql, ae, room_code=None, room_name=None, ris=False):
    sql("""INSERT INTO aetitle_modality_map (aetitle, modality, site_id, room_code, room_name, ris_modality_key)
           VALUES (:ae, 'CT', (SELECT id FROM sites WHERE is_default LIMIT 1), :rc, :rn, :rk)""",
        ae=ae, rc=room_code, rn=room_name, rk=(abs(hash(ae)) % 100000) if ris else None)


def study(sql, uid, ae, location=None, patient_class='I'):
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, accession_number, storing_ae, study_date,
               patient_location, patient_class, pacs_site_id_raw, insert_time)
           VALUES (:u, :u, :a, :ae, :d, :l, :c, (SELECT pacs_site_id FROM sites WHERE is_default LIMIT 1), :t)""",
        u=uid, a=f'D7{uid}', ae=ae, d=DAY, l=location, c=patient_class, t=datetime(2026, 10, 15, 10, 0))


# ── 2D: ER apart ──────────────────────────────────────────────────────────────

def test_report_36_leaves_out_exactly_the_studies_report_38_counts(sql):
    from db import db
    from routes import report_36, report_38
    from utils.report_filters import er_study_sql, sidebar_filters
    device(sql, 'CT_D7')
    study(sql, 70001, 'CT_D7', location='ER')
    study(sql, 70002, 'CT_D7', location='W5', patient_class='I')
    study(sql, 70003, 'CT_D7', location='W6', patient_class='O')
    base = ("SELECT COUNT(*) FROM etl_didb_studies s LEFT JOIN aetitle_modality_map m "
            "ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(s.storing_ae)) WHERE s.study_date BETWEEN :start AND :end")

    params, clause, _s, _e = report_36._sidebar_filters(MultiDict(PERIOD))
    assert db.session.execute(text(base + clause), params).scalar() == 2
    params, clause, _s, _e = sidebar_filters(MultiDict(PERIOD))           # other reports keep ER
    assert db.session.execute(text(base + clause), params).scalar() == 3
    er = db.session.execute(text(base + f" AND {report_38._ER_WHERE}"),
                            {'start': PERIOD['start_date'], 'end': PERIOD['end_date']}).scalar()
    assert er == 1 and report_38._ER_WHERE == er_study_sql('s.')


def test_an_order_from_the_emergency_department_makes_an_er_study(sql):
    """Operator 2026-12-11: SJH's PACS writes no location (DEF), so its ER studies are known by
    their HIS order's location: EM, ER, ED, at SJH with -J. One rule for Reports 36, 38 and 25."""
    from db import db
    from routes import report_36, report_38
    from routes.report_25 import get_gold_standard_data
    device(sql, 'CT_D7')
    for uid, his_location in ((70011, 'EM-J'), (70012, ' ed '), (70013, 'ER'), (70014, 'ABC-J'),
                              (70015, 'EMX'), (70016, None)):
        study(sql, uid, 'CT_D7', location='DEF', patient_class='O')
        sql("INSERT INTO etl_orders (order_dbid, study_db_uid, placer_order_number) VALUES (:u, :u, :p)",
            u=uid, p=f'00{uid}' if his_location else None)
        if his_location:
            sql("""INSERT INTO hl7_orders (message_id, placer_order_number, patient_location)
                   VALUES (:m, :p, :l)""", m=f'D7-{uid}', p=f' 00{uid}', l=his_location)
    base = ("SELECT s.study_db_uid FROM etl_didb_studies s LEFT JOIN aetitle_modality_map m "
            "ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(s.storing_ae)) WHERE s.study_date BETWEEN :start AND :end")
    span = {'start': PERIOD['start_date'], 'end': PERIOD['end_date']}
    er = {r[0] for r in db.session.execute(text(base + f" AND {report_38._ER_WHERE}"), span)}
    assert er == {70011, 70012, 70013}
    params, clause, _s, _e = report_36._sidebar_filters(MultiDict(PERIOD))
    assert {r[0] for r in db.session.execute(text(base + clause), params)} == {70014, 70015, 70016}
    # Report 36's workload tab: Report 25's template without ER (its rows carry study_db_uid, 0190)
    sql("""UPDATE etl_didb_studies SET rep_study_last_composed_ts = insert_time + interval '1 hour',
                                     rep_study_last_composed_by = 'dr.d7'
           WHERE study_db_uid BETWEEN 70011 AND 70016""")
    with_er = get_gold_standard_data(MultiDict(PERIOD))[0]
    without = get_gold_standard_data(MultiDict({**PERIOD, 'exclude_er': '1'}))[0]
    total = lambda d: sum(r['value'] for r in d['modality_split']) if d else None
    assert (total(with_er), total(without)) == (6, 3), (total(with_er), total(without))
    from utils.report_filters import er_study_sql
    with pytest.raises(ValueError):                 # an unqualified study id would be the order's
        er_study_sql('')


def test_an_urgent_ris_priority_makes_an_urgent_study(sql):
    """Operator 2026-12-22 (the customer): an order of urgent or emergency priority is urgent,
    whatever its department; patient class E too. Report 38 counts them, Report 36 leaves them out.
    The priority is the RIS worklist's ORDER_PRIORITY text (etl_orders.order_priority, 0201)."""
    from db import db
    from routes import report_36, report_38
    device(sql, 'CT_D7')
    priorities = {70021: 'Urgent', 70022: 'Very Urgent', 70023: ' emergency ', 70024: 'EMERGENCY(STAT)',
                  70025: 'Port. Emergency', 70026: 'Routine', 70027: 'TODAY', 70028: None,
                  70029: 'STATUS CHECK'}
    for uid, priority in priorities.items():
        study(sql, uid, 'CT_D7', location='W5', patient_class='O')
        sql("INSERT INTO etl_orders (order_dbid, study_db_uid, order_priority) VALUES (:u, :u, :p)",
            u=uid, p=priority)
    sql("INSERT INTO etl_orders (order_dbid, study_db_uid, order_priority) VALUES (70126, 70026, 'Routine')")
    sql("INSERT INTO etl_orders (order_dbid, study_db_uid, order_priority) VALUES (70199, NULL, 'Urgent')")
    study(sql, 70030, 'CT_D7', location='W5', patient_class='E')          # HL7's Emergency class
    base = ("SELECT s.study_db_uid FROM etl_didb_studies s LEFT JOIN aetitle_modality_map m "
            "ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(s.storing_ae)) WHERE s.study_date BETWEEN :start AND :end")
    span = {'start': PERIOD['start_date'], 'end': PERIOD['end_date']}
    urgent = {70021, 70022, 70023, 70024, 70025, 70030}
    assert {r[0] for r in db.session.execute(text(base + f" AND {report_38._ER_WHERE}"), span)} == urgent
    params, clause, _s, _e = report_36._sidebar_filters(MultiDict(PERIOD))
    assert {r[0] for r in db.session.execute(text(base + clause), params)} == {70026, 70027, 70028, 70029}


def test_report_36_workload_asks_report_25_without_er(sql, monkeypatch):
    from routes import report_36
    seen = {}

    def fake(form_data):
        seen['fd'] = form_data
        return {}, None, None
    monkeypatch.setattr(report_36, 'get_gold_standard_data', fake)
    report_36._gold(MultiDict({**PERIOD, 'modality': ['CT', 'MR']}))
    assert seen['fd'].get('exclude_er') == '1' and seen['fd'].getlist('modality') == ['CT', 'MR']


# ── 2A, 2C: Report 36's page ──────────────────────────────────────────────────

def test_report_36_page_has_saved_filters_and_points_to_report_38(client):
    page = client.get('/report/36', headers=ADMIN).get_data(as_text=True)
    assert 'Radiologist TAT' in page
    assert 'id="rp-presets"' in page and 'data-report="36"' in page
    assert '/viewer/38' in page


def test_migration_0187_renames_both_cards(sql):
    from db import db
    sql("""INSERT INTO report_template (report_id, report_name, is_base) VALUES (27, 'Order base Reports', TRUE),
           (36, 'Radiology Reporting Analytics', TRUE)
           ON CONFLICT (report_id) DO UPDATE SET report_name = EXCLUDED.report_name""")
    sql(open(os.path.join(ROOT, 'migrations', '0187_report_names_36_27.sql'), encoding='utf-8').read())
    names = dict(db.session.execute(text(
        "SELECT report_id, report_name FROM report_template WHERE report_id IN (27, 36)")).fetchall())
    assert names == {27: 'HIS vs RIS vs PACS', 36: 'Radiologist TAT & Reporting Analytics'}


# ── 5A: RIS rooms in the device filter ───────────────────────────────────────

def test_a_room_is_offered_once_and_stands_for_its_devices(sql):
    from db import db
    from routes.report_cache import get_filter_options
    from utils.report_filters import picked
    device(sql, 'CTROOM1', room_code='CT64', room_name='CT Room - 750 HD', ris=True)
    device(sql, 'AWS_D7', room_code='CT64', room_name='CT Room - 750 HD · AWS')
    device(sql, 'NOROOM_D7')
    for uid, ae in ((70011, 'CTROOM1'), (70012, 'AWS_D7'), (70013, 'NOROOM_D7')):
        study(sql, uid, ae)
    opts = get_filter_options(db)
    assert 'CT Room - 750 HD' in opts['rooms'] and 'NOROOM_D7' in opts['rooms']
    assert not any('AWS' in r for r in opts['rooms'])
    assert opts['room_aetitles']['CT Room - 750 HD'] == ['AWS_D7', 'CTROOM1']
    assert picked(MultiDict({'aetitle': 'CT Room - 750 HD'}), 'aetitle') == ['AWS_D7', 'CTROOM1']
    assert picked(MultiDict({'f_ae': ['CT Room - 750 HD', 'NOROOM_D7']}), 'f_ae') == ['AWS_D7', 'CTROOM1', 'NOROOM_D7']
    assert picked(MultiDict({'aetitle': 'CT99'}), 'aetitle') == ['CT99']      # an old address
    assert picked(MultiDict({'modality': 'CT Room - 750 HD'}), 'modality') == ['CT Room - 750 HD']


def test_the_panel_says_ris_room():
    from utils.report_filters import PANEL_FILTERS
    assert PANEL_FILTERS['aetitle'][1:] == ('RIS Room', 'rooms')


# ── 4B, 4C: Report 27's HIS tab ───────────────────────────────────────────────

def _case(control, ris):
    return {'control': control, 'ris': [{'order_status': s, 'exam_done_at': d} for s, d in ris]}


@pytest.mark.parametrize('control, ris, expected', [
    ('CA', [('CA', None)], 'both'),
    ('CA', [('SC', None)], 'his_open'),
    ('CA', [('CM', None)], 'his_done'),
    ('CA', [('SC', datetime(2026, 10, 1))], 'his_done'),
    ('CA', [], 'his_none'),
    ('NW', [('CA', None)], 'ris_only'),
    ('NW', [('CA', None), ('SC', None)], None),
    ('NW', [('SC', None)], None),
])
def test_cancellations_are_compared_on_both_sides(control, ris, expected):
    from utils import his_ris
    assert his_ris._cancel(_case(control, ris)) == expected


def test_his_columns_carry_mrn_visit_and_accession():
    from utils import his_ris
    keys = [k for _, k in his_ris.COLUMNS]
    assert {'patient_id', 'visit', 'cancelled_where'} <= set(keys)
    assert 'his_accession' not in keys          # the HIS sends no accession (0 of 11,367, 7 Dec)
    assert dict(his_ris.COLUMNS)['MRN'] == 'patient_id'
    assert "'|', 20)" in his_ris._HIS_SQL                                 # PV1-19

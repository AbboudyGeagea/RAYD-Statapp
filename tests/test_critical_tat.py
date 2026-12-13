"""
tests/test_critical_tat.py — Report 36, tab "Critical results" (2026-12-13, utils/critical_tat.py):
the turnaround of studies whose report holds a finding ticked critical (ORU page, migration 0191),
next to every other reported study. Pinned here: which studies count (an analysed report; no SR;
no ER, which is Report 38's), the clock (RIS exam done, else the PACS arrival), the first result
(the earlier of the preliminary and the final report), the per-finding rows following the ticks,
and the tab itself.
"""
from datetime import datetime, timedelta

import pytest
from sqlalchemy import text

T = datetime(2026, 10, 5, 8, 0)
DAY = T.date().isoformat()
ADMIN = {'X-Test-Role': 'administrator'}


@pytest.fixture(autouse=True)
def ctx(app):
    from db import db
    with app.app_context():
        yield
        db.session.rollback()


def sql(statement, **params):
    from db import db
    db.session.execute(text(statement), params)
    db.session.commit()


def h(hours):
    return T + timedelta(hours=hours)


def setup_site():
    sql("""INSERT INTO aetitle_modality_map (aetitle, modality, site_id)
           VALUES ('CTX1', 'CT', (SELECT id FROM sites WHERE is_default LIMIT 1)),
                  ('SRX1', 'SR', (SELECT id FROM sites WHERE is_default LIMIT 1))""")


def study(uid, labels, critical, final_h, prelim_h=None, exam_done_h=None, ae='CTX1',
          location='ICU', report=True):
    sql("""INSERT INTO etl_didb_studies
               (study_db_uid, patient_db_uid, study_instance_uid, accession_number, storing_ae, study_date,
                study_modality, patient_class, patient_location, insert_time,
                rep_prelim_timestamp, rep_study_last_composed_ts)
           VALUES (:u, :u, :x, :a, :ae, :d, 'CT', 'I', :l, :t, :p, :f)""",
        u=uid, x=f'1.2.9.{uid}', a=f'A{uid}', ae=ae, d=T.date(), l=location, t=T,
        p=h(prelim_h) if prelim_h is not None else None, f=h(final_h))
    if exam_done_h is not None:
        sql("INSERT INTO etl_orders (order_dbid, study_db_uid) VALUES (:o, :u)", o=7000 + uid, u=uid)
        sql("INSERT INTO std_worklist_exam_done (site_worklist_key, exam_done_at) VALUES (:o, :t)",
            o=7000 + uid, t=h(exam_done_h))
    if report:
        sql("INSERT INTO hl7_oru_reports (id, accession_number, report_text) VALUES (:u, :a, 'x')",
            u=uid, a=f'A{uid}')
        sql("""INSERT INTO hl7_oru_analysis (report_id, affirmed_labels, is_critical, nlp_version)
               VALUES (:u, :l, :c, 'medspacy-v6')""", u=uid, l=labels, c=critical)


def data():
    setup_site()
    # critical, exam done at 0: wet read after 30 min, final after 2 h
    study(1, ['Pneumothorax'], True, final_h=2, prelim_h=0.5, exam_done_h=0)
    # critical, no RIS exam done (clock = PACS arrival at 0), no wet read: first = final = 4 h
    study(2, ['Pneumothorax', 'Fracture'], True, final_h=4)
    # not critical: 10 h
    study(3, [], False, final_h=10, exam_done_h=0)
    # left out: an SR, a study with no analysed report, an ER study (Report 38's)
    study(4, ['Pneumothorax'], True, final_h=1, ae='SRX1')
    study(5, [], False, final_h=1, report=False)
    study(6, ['Pneumothorax'], True, final_h=1, location='ER')


def test_critical_and_other_studies_side_by_side():
    from utils import critical_tat
    data()
    c = critical_tat.build(DAY, DAY, {}, " AND s.patient_location <> 'ER'")
    assert (c['reported'], c['critical']) == (3, 2)
    cr, ot = c['overall']['critical'], c['overall']['other']
    assert cr['first'] == {'n': 2, 'median': 2.25, 'p90': 3.65}       # 0.5 h and 4 h
    assert cr['final'] == {'n': 2, 'median': 3.0, 'p90': 3.8}         # 2 h and 4 h
    assert ot['final']['median'] == 10.0
    assert c['first_within'] == {'limit': 3, 'n': 1, 'pct': 50.0}     # the first wet read band
    assert [b['n'] for b in cr['first_bands']] == [1, 1, 0, 0, 0]      # <= 3 h, 3-5 h, ...
    assert [(r['label'], r['n']) for r in c['by_label']] == [('Pneumothorax', 2), ('Fracture', 1)]
    assert [r['key'] for r in c['by_class']] == ['Inpatient']
    assert c['by_month'][0]['month'] == '2026-10'


def test_per_finding_rows_follow_the_tick():
    from utils import critical_tat
    data()
    sql("UPDATE oru_diagnosis_vocabulary SET is_critical = FALSE WHERE canonical_label = 'Fracture'")
    c = critical_tat.build(DAY, DAY, {}, '')
    assert 'Fracture' not in c['critical_labels']
    assert [r['label'] for r in c['by_label']] == ['Pneumothorax']


def test_the_tab_on_report_36(client):
    data()
    page = client.get('/report/36', headers=ADMIN).get_data(as_text=True)
    assert 'data-tab="critical"' in page and 'data-part-template="_report_36_critical.html"' in page

    r = client.get('/report/36/part/critical', headers=ADMIN,
                   query_string={'start_date': DAY, 'end_date': DAY})
    html = r.get_data(as_text=True)
    assert r.status_code == 200, html[:400]
    assert 'Per critical finding' in html and 'Pneumothorax' in html
    assert '66.7 % of 3 reported' in html                              # the ER study is Report 38's
    for key in ('r36-crit-count', 'r36-crit-first', 'r36-crit-final', 'r36-crit-within',
                'r36-crit-bands', 'r36-crit-labels', 'r36-crit-month', 'r36-crit-breakdown'):
        assert f'data-explain="{key}"' in html


def test_every_critical_explanation_exists():
    import pathlib
    js = (pathlib.Path(__file__).resolve().parent.parent / 'static' / 'js' / 'chart-explanations.js').read_text(encoding='utf-8')
    for key in ('r36-crit-count', 'r36-crit-first', 'r36-crit-final', 'r36-crit-within',
                'r36-crit-bands', 'r36-crit-labels', 'r36-crit-month', 'r36-crit-breakdown'):
        assert f"'{key}'" in js

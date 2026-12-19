"""
tests/test_super_report_changes.py — the Super Report changes of 2026-12-19 (CHN):

    Retired modality   a modality ticked Retired on Mapping (migration 0085: CR) is never the
                       "Quietest modality"; its old studies still count
    No comparison      compare=0: no previous values, no changes, an analysis without "before"
    Clinical Insights  the six checks come back with their values, so a green card says what passed
"""
import json

import pytest

from conftest import sign_in, sql

DAY = '2026-11-10'


@pytest.fixture
def studies(ctx):
    """Two CT studies, one MR, none CR, on DAY; the map holds CT, MR and CR (ticked Retired) only,
    the rows a fresh install seeds being set aside for the test."""
    sql("DROP TABLE IF EXISTS rt_map_kept")
    sql("CREATE TABLE rt_map_kept AS SELECT * FROM aetitle_modality_map")
    sql("DELETE FROM aetitle_modality_map")
    sql("DELETE FROM etl_didb_studies WHERE study_db_uid BETWEEN 990001 AND 990099")
    for uid, mod in ((990001, 'CT'), (990002, 'CT'), (990003, 'MR')):
        sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_date, study_modality,
                                             original_storing_ae, accession_number)
               VALUES (:u, 1, :d, :m, :m, :a)""", u=uid, d=DAY, m=mod, a=f'T{uid}')
    for mod, retired in (('CT', False), ('MR', False), ('CR', True)):
        sql("DELETE FROM aetitle_modality_map WHERE aetitle = :m", m=mod)
        sql("INSERT INTO aetitle_modality_map (aetitle, modality, retired) VALUES (:m, :m, :r)", m=mod, r=retired)
    from routes.report_cache import cache_invalidate
    cache_invalidate()
    yield
    sql("DELETE FROM etl_didb_studies WHERE study_db_uid BETWEEN 990001 AND 990099")
    sql("DELETE FROM aetitle_modality_map")
    sql("INSERT INTO aetitle_modality_map SELECT * FROM rt_map_kept")
    sql("DROP TABLE rt_map_kept")
    cache_invalidate()


def _run(client, **args):
    r = client.get('/viewer/super-report', query_string={'start': DAY, 'end': DAY, **args})
    assert r.status_code == 200, r.get_data(as_text=True)[:300]
    return r.get_json()


def test_a_retired_modality_is_never_the_quietest(app, people, studies):
    client = sign_in(app, people('sr_retired', 'admin'))
    d = _run(client)
    assert d['current']['ae_ops']['idle_ae'] == 'MR'        # CR (0 studies) is retired
    sql("UPDATE aetitle_modality_map SET retired = FALSE WHERE aetitle = 'CR'")
    from routes.report_cache import cache_invalidate
    cache_invalidate()
    assert _run(client)['current']['ae_ops']['idle_ae'] == 'CR'


def test_the_mapping_page_sets_and_clears_retired(app, people, studies):
    client = sign_in(app, people('sr_tick', 'admin'))
    assert client.post('/mapping/ae/update', json={'aetitle': 'MR', 'retired': True}).status_code == 200
    assert sql("SELECT retired FROM aetitle_modality_map WHERE aetitle = 'MR'").scalar() is True
    assert client.post('/mapping/ae/update', json={'aetitle': 'MR', 'retired': 'yes'}).status_code == 400
    assert client.post('/mapping/ae/update', json={'aetitle': 'MR', 'retired': False}).status_code == 200
    assert sql("SELECT retired FROM aetitle_modality_map WHERE aetitle = 'MR'").scalar() is False


def test_migration_0085_retires_cr_only_when_unused(ctx, studies):
    from conftest import ROOT
    import os
    with open(os.path.join(ROOT, 'migrations', '0085_modality_retired.sql'), encoding='utf8') as f:
        update = [s for s in f.read().split(';') if 'UPDATE' in s][0]
    sql("UPDATE aetitle_modality_map SET retired = FALSE WHERE aetitle = 'CR'")
    sql("INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_date, study_modality, original_storing_ae) "
        "VALUES (990050, 1, CURRENT_DATE - 10, 'CR', 'CR')")
    sql(update)
    assert sql("SELECT retired FROM aetitle_modality_map WHERE aetitle = 'CR'").scalar() is False
    sql("DELETE FROM etl_didb_studies WHERE study_db_uid = 990050")
    sql(update)
    assert sql("SELECT retired FROM aetitle_modality_map WHERE aetitle = 'CR'").scalar() is True


def test_no_comparison_reads_the_period_alone(app, people, studies):
    client = sign_in(app, people('sr_nocmp', 'admin'))
    d = _run(client, compare='0')
    assert d['compare'] is False and d['previous'] == {} and d['cmp_start'] is None
    assert d['current']['kpis']['total_studies'] == 3
    assert d['changes']['referrers'] is None
    written = json.dumps([s for s in d['narrative'] if s.get('title') != 'Clinical Insights']).lower()
    for word in ('before', 'compared', 'previous', 'prior'):
        assert word not in written, (word, written[:500])


def test_the_automatic_comparison_is_the_same_days_just_before(app, people, studies):
    client = sign_in(app, people('sr_auto', 'admin'))
    d = _run(client, start='2026-11-08', end='2026-11-14')
    assert (d['cmp_start'], d['cmp_end'], d['cmp_days']) == ('2026-11-01', '2026-11-07', 7)
    assert d['compare'] is True and d['previous']


@pytest.mark.parametrize('compare', ['1', '0'])
def test_clinical_insights_lists_its_six_checks(app, people, studies, compare):
    client = sign_in(app, people(f'sr_checks{compare}', 'admin'))
    d = _run(client, compare=compare)
    card = [s for s in d['narrative'] if s.get('title') == 'Clinical Insights']
    assert card, [s.get('title') for s in d['narrative']]
    checks = card[0]['checks']
    assert [c['check'] for c in checks] == ['Volume drop', 'Volume rise', 'Median turnaround',
                                           "Slowest modality's turnaround", 'Reporting coverage',
                                           'Storage growth']
    assert all(c['value'] and c['limit'] and c['state'] in ('ok', 'info', 'warning', 'critical', 'none')
               for c in checks)
    if compare == '0':
        assert checks[0]['state'] == 'none' and checks[0]['value'] == 'no comparison period'


def test_an_empty_period_raises_no_backlog_alarm():
    from routes.insights_engine import run_dept_insights
    assert not [s for s in run_dept_insights({'kpis': {'total_studies': 0}}, {}) if s['signal'] == 'low_coverage']
    low = run_dept_insights({'kpis': {'total_studies': 10}, 'tat': {'reported_count': 5}}, {})
    assert [s['severity'] for s in low if s['signal'] == 'low_coverage'] == ['critical']


# ── Orders: where they went (customer, 2026-12-19) ────────────────────────────

@pytest.fixture
def orders(studies):
    """Patient 1 is '501' on the orders side (etl_patient_view.mdl_patient_dbid). One order per
    row of the card, and a free DR study for a DX order (plain X-ray: one group)."""
    sql("DELETE FROM etl_orders WHERE order_dbid BETWEEN 880001 AND 880099")
    sql("DELETE FROM etl_patient_view WHERE patient_db_uid IN (1)")
    sql("INSERT INTO etl_patient_view (patient_db_uid, id, mdl_patient_dbid) VALUES (1, 'MRN1', '501')")
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_date, study_modality,
                                         original_storing_ae, accession_number, study_description)
           VALUES (990004, 1, :d, 'DR', 'DR', 'T990004', 'CHEST PA')""", d=DAY)
    for oid, pat, mod, ctl, study in ((880001, '501', 'CT', 'SC', 990001),   # became a study
                                      (880002, '501', 'MR', 'CA', 990003),   # cancelled, study attached
                                      (880003, '501', 'CT', 'CA', None),     # cancelled, no study
                                      (880004, '501', 'CT', 'SC', None),     # candidate: 990002 is free
                                      (880005, '501', 'MR', 'SC', None),     # MR study held by 880002
                                      (880006, '999', 'US', 'SC', None),     # nobody: no study
                                      (880007, '501', 'DX', 'SC', None)):    # candidate: DR 990004
        sql("""INSERT INTO etl_orders (order_dbid, patient_dbid, study_db_uid, scheduled_datetime,
                                       order_status, modality, has_study, order_control, proc_text)
               VALUES (:o, :p, :s, :d, 'IP', :m, :h, :c, :t)""",
            o=oid, p=pat, s=study, d=DAY + ' 09:00', m=mod, h=study is not None, c=ctl, t=f'PROC {oid}')
    yield
    sql("DELETE FROM etl_orders WHERE order_dbid BETWEEN 880001 AND 880099")
    sql("DELETE FROM etl_patient_view WHERE patient_db_uid IN (1)")


def test_every_order_is_accounted_for(app, people, orders):
    client = sign_in(app, people('sr_orders', 'admin'))
    o = _run(client, compare='0')['current']['orders']
    b = o['breakdown']
    assert o['total'] == 7
    assert (b['performed'], b['cancelled_with_study'], b['cancelled'], b['candidates'],
            b['other_study'], b['no_study']) == (1, 1, 1, 2, 1, 1)
    assert sum(b[k] for k in ('performed', 'cancelled_with_study', 'cancelled', 'candidates',
                              'other_study', 'no_study')) == o['total']
    assert b['candidate_studies'] == 2 and b['studies_without_order'] == 2   # 990002, 990004


def test_the_candidates_list_the_study_to_link_without_the_patient(app, people, orders):
    client = sign_in(app, people('sr_cand', 'admin'))
    r = client.get('/viewer/super-report/order-candidates', query_string={'start': DAY, 'end': DAY})
    assert r.status_code == 200
    pairs = r.get_json()['pairs']
    assert sorted((p['order_modality'], p['accession']) for p in pairs) == [('CT', 'T990002'), ('DX', 'T990004')]
    assert not [k for p in pairs for k in p if 'patient' in k or 'mrn' in k.lower()]
    assert client.get('/viewer/super-report/order-candidates?start=x&end=y').status_code == 400


def test_the_analysis_says_where_the_orders_went(app, people, orders):
    client = sign_in(app, people('sr_orders_txt', 'admin'))
    text = json.dumps([s for s in _run(client, compare='0')['narrative'] if s.get('title') == 'Orders'])
    assert '2 a study of the patient not linked' in text and '1 cancelled orders have a study' in text


def test_migration_0087_ignores_imported_cr_studies(ctx, studies):
    """CHN's recent CR studies are all imported: CR is retired all the same; a local one keeps it."""
    from conftest import ROOT
    import os
    with open(os.path.join(ROOT, 'migrations', '0087_retire_cr_imported_only.sql'), encoding='utf8') as f:
        update = [s for s in f.read().split(';') if 'UPDATE' in s][0]
    sql("UPDATE aetitle_modality_map SET retired = FALSE WHERE aetitle = 'CR'")
    sql("INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_date, study_modality, original_storing_ae, accession_number) "
        "VALUES (990060, 1, CURRENT_DATE - 10, 'CR', 'CR', 'Import-7C543AD421.'), (990061, 1, CURRENT_DATE - 20, 'CR', 'CR', 'A123')")
    sql(update)
    assert sql("SELECT retired FROM aetitle_modality_map WHERE aetitle = 'CR'").scalar() is False   # A123 is local
    sql("DELETE FROM etl_didb_studies WHERE study_db_uid = 990061")
    sql(update)
    assert sql("SELECT retired FROM aetitle_modality_map WHERE aetitle = 'CR'").scalar() is True
    sql("DELETE FROM etl_didb_studies WHERE study_db_uid = 990060")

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

"""
tests/test_report_41.py — Report 41, report turnaround by patient type (Urgent / IN / OUT),
utils/report_41.py, migration 0194.

Patient type in the order Urgent (Report 38's ER rule), IN, OUT; the columns from the RIS (exam
done, signed 1, approved and who), PACS (arrival, sticky note) and the audit copy (first open,
first open by a radiologist after signed 1); minutes and YES / NO against the hospital's limits;
one Excel file per patient type, behind the report's access and the licence. Since 2026-12-14
(migration 0195): who opened first, who wrote the sticky note and who opened after signed 1;
durations as hours:minutes in Excel; and a fourth tab, the critical results (the hospital's
scripts/sql/critical_results_simple_oracle.sql on RAYD's copies).
"""
import io
from datetime import date, datetime, timedelta

import pytest
from sqlalchemy import text

from conftest import grant_report
from utils import report_41 as tat

ADMIN = {'X-Test-Role': 'administrator'}
DAY = date(2026, 10, 5)
PERIOD = {'start_date': '2026-10-01', 'end_date': '2026-10-31'}
T0 = datetime(2026, 10, 5, 8, 0)
BASE = 41000
GRANTED, REFUSED = 9411, 9412


def m(minutes):
    return T0 + timedelta(minutes=minutes)


@pytest.fixture
def sql(app):
    from db import db

    def run(statement, **params):
        with app.app_context():
            db.session.execute(text(statement), params)
            db.session.commit()

    def clean():
        for t in ('etl_pacs_audit_events', 'etl_sticky_notes', 'std_ordering_organizations',
                  'pacs_user_role_override', 'physician_alias_map'):
            run(f"DELETE FROM {t}")
    clean()
    run("""INSERT INTO aetitle_modality_map (aetitle, modality, site_id)
           VALUES ('CT_41', 'CT', (SELECT id FROM sites WHERE is_default LIMIT 1))""")
    run("""INSERT INTO pacs_user_role_override (login_id, role)
           VALUES ('RES.ONE', 'residents'), ('RAD.TWO', 'radiologists')""")
    covered(run, date(2026, 10, 1))
    yield run
    clean()


def covered(sql, copied_from):
    """The audit copy holds from copied_from to now."""
    sql("DELETE FROM settings WHERE key IN ('pacs_audit_copied_from', 'pacs_audit_copied_until')")
    sql("""INSERT INTO settings (key, value) VALUES ('pacs_audit_copied_from', :f), ('pacs_audit_copied_until', :u)""",
        f=copied_from.isoformat(), u=datetime.now().strftime('%Y-%m-%d %H:%M:%S'))


def exam(sql, n, patient_class='I', location='W3', arrived=0, done=-10, signed=None, approved=None,
         note=None, opens=(), site_label='0', prelim_by=None, critical_flag=None):
    """One study n with its RIS order, exam done, report versions and audit events."""
    uid, acc = BASE + n, f'ACC{BASE + n}'
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, accession_number, storing_ae,
               study_date, patient_class, patient_location, pacs_site_id_raw, insert_time,
               study_instance_uid, study_description, study_modality, rep_prelim_signed_by,
               critical_results_status)
           VALUES (:u, :u, :a, 'CT_41', :d, :c, :l, :s, :t, :x, 'CT CHEST PACS', 'CT', :p, :f)""",
        u=uid, a=acc, d=DAY, c=patient_class, l=location, s=site_label, t=m(arrived), x=f'1.2.41.{uid}',
        p=prelim_by, f=critical_flag)
    sql("INSERT INTO etl_patient_view (patient_db_uid, fallback_id) VALUES (:u, :f)", u=uid, f=f'MRN{n}')
    sql("""INSERT INTO std_ordering_organizations (ordering_organization_key, name)
           VALUES (:k, 'Ward 3') ON CONFLICT DO NOTHING""", k=BASE)
    sql("""INSERT INTO etl_orders (order_dbid, study_db_uid, ordering_organization_key, proc_text, accession_number)
           VALUES (:o, :u, :k, 'CT CHEST WITH CONTRAST', :a)""", o=uid, u=uid, k=BASE, a=acc)
    if done is not None:
        sql("INSERT INTO std_worklist_exam_done (site_worklist_key, exam_done_at) VALUES (:o, :t)", o=uid, t=m(done))
    if signed is not None or approved is not None:
        sql("""INSERT INTO std_resources_ris (resource_id_key, first_name, last_name)
               VALUES (1, 'Res', 'One'), (2, 'Rad', 'Two') ON CONFLICT DO NOTHING""")
        # version 1: signed 1; version 2 (current): signed again later, approved
        sql("""INSERT INTO std_reports (report_key, version, is_max_version, reported_acc_number,
                   verified1_date, verified1_by_resource_id_key)
               VALUES (:k, 1, FALSE, :a, :v, 1)""", k=uid, a=acc, v=m(signed) if signed is not None else None)
        sql("""INSERT INTO std_reports (report_key, version, is_max_version, reported_acc_number,
                   verified1_date, verified1_by_resource_id_key, approved_date, approved_by_resource_id_key)
               VALUES (:k, 2, TRUE, :a, :v, 1, :ap, 2)""",
            k=uid, a=acc, v=m(signed + 5) if signed is not None else None,
            ap=m(approved) if approved is not None else None)
    if note is not None:
        sql("""INSERT INTO etl_sticky_notes (data_db_uid, study_db_uid, user_name, date_created,
                   delete_indication, data_len) VALUES (:d, :u, 'res.one@ad', :t, 'N', 40)""",
            d=uid, u=uid, t=m(note))
    for i, (minutes, login, kind) in enumerate(opens):
        sql("""INSERT INTO etl_pacs_audit_events (log_dbid, event_at, kind, user_name, study_instance_uid)
               VALUES (:i, :t, :k, :l, :x)""", i=uid * 100 + i, t=m(minutes), k=kind, l=login, x=f'1.2.41.{uid}')
    return acc


def build(app):
    """Every tab, each its own tat.build() as the page asks for them, gathered as
    ({tab: rows}, {'categories': [three types' figures], 'critical': ..., 'unclassified', ...})."""
    from utils.rh_scope import rh_scope
    rows, tabs = {}, {}
    with app.app_context(), rh_scope():
        for key, _ in tat.EXPORTS:
            rows[key], tabs[key] = tat.build(date(2026, 10, 1), date(2026, 10, 31), key)
    first = tabs[tat.CATEGORIES[0][0]]
    for key, _ in tat.CATEGORIES:
        assert tabs[key]['counts'] == first['counts'] and tabs[key]['unclassified'] == first['unclassified']
    for key, _ in tat.CATEGORIES:            # unfiltered: a type's count is its tab's exams
        assert first['counts'][key] == tabs[key]['tab']['exams']
    summary = {'categories': [tabs[k]['tab'] for k, _ in tat.CATEGORIES],
               'critical': tabs[tat.CRITICAL]['tab'], 'unclassified': first['unclassified'],
               'open_known_from': first['open_known_from']}
    return rows, summary


# ── the rules ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('is_er, cls, expected', [
    (True, 'I', 'urgent'), (True, 'O', 'urgent'), (True, None, 'urgent'),
    (False, 'I', 'in'), (False, ' i ', 'in'), (False, 'O', 'out'),
    (False, 'S', None), (False, None, None), (False, '', None)])
def test_patient_type_urgent_first_then_in_then_out(is_er, cls, expected):
    assert tat.classify(is_er, cls) == expected


def test_minutes_are_blank_when_missing_or_backwards():
    t = datetime(2026, 1, 1, 8)
    assert tat.minutes_between(t, t + timedelta(minutes=90, seconds=29)) == 90
    assert tat.minutes_between(t, t + timedelta(seconds=40)) == 1
    assert tat.minutes_between(t, t) == 0
    assert tat.minutes_between(t, t - timedelta(minutes=1)) is None
    assert tat.minutes_between(None, t) is None and tat.minutes_between(t, None) is None


@pytest.mark.parametrize('minutes, limit, expected', [(30, 30, 'YES'), (31, 30, 'NO'), (0, 30, 'YES'),
                                                      (None, 30, None), (10, None, None)])
def test_within_the_limit(minutes, limit, expected):
    assert tat.within(minutes, limit) == expected


def test_the_hospitals_limits():
    assert tat.LIMITS['urgent'] == {'done_to_open': None, 'open_to_signed': 30, 'signed_to_approved': 1440}
    assert tat.LIMITS['in'] == {'done_to_open': None, 'open_to_signed': 360, 'signed_to_approved': 1080,
                                'done_to_approved': 1440}
    assert tat.LIMITS['out'] == {'done_to_open': None, 'open_to_signed': 720, 'signed_to_approved': 2160,
                                 'done_to_approved': 2880}
    urgent = [h for h, _, _ in tat.columns('urgent')]
    assert 'Minutes exam done to approved' not in urgent
    assert 'Within 30 min' in urgent and 'Within 24 h' in urgent
    assert [h for h, _, _ in tat.columns('out')][-2:] == ['Minutes exam done to approved', 'Within 48 h']
    assert [h for h, _, _ in tat.columns('in')][:16] == [h for h, _, _ in tat.BASE_COLUMNS]


# ── the exams ─────────────────────────────────────────────────────────────────

def test_an_inpatient_exam_end_to_end(app, sql):
    acc = exam(sql, 1, 'I', signed=200, approved=900, note=50,
               opens=[(5, 'tech.one@ad', 'open'),            # not a reader
                      (20, 'res.one@ad', 'lock'), (21, 'res.one@ad', 'open'),
                      (100, 'rad.two@ad', 'open'),           # before signed 1: not "after"
                      (400, 'res.one@ad', 'open'),           # after, but a resident
                      (450, 'rad.two@ad', 'open')])
    rows, summary = build(app)
    assert [r['accession'] for r in rows['in']] == [acc] and not rows['urgent'] and not rows['out']
    r = rows['in'][0]
    assert r['mrn'] == 'MRN1' and r['exam_type'] == 'CT CHEST WITH CONTRAST' and r['unit'] == 'Ward 3'
    assert r['exam_done_at'] == m(-10) and r['arrived_at'] == m(0)
    assert r['open_at'] == m(20) and r['note_at'] == m(50)
    assert r['signed_at'] == m(200) and r['resident'] == 'Res One'     # earliest over the versions
    assert r['open_after_signed_at'] == m(450)
    assert r['approved_at'] == m(900) and r['radiologist'] == 'Rad Two'
    assert r['done_to_open'] == 30 and r['open_to_signed'] == 180 and r['signed_to_approved'] == 700
    assert r['done_to_approved'] == 910
    assert r['open_to_signed_within'] == 'YES' and r['signed_to_approved_within'] == 'YES'
    assert r['done_to_approved_within'] == 'YES'
    figs = summary['categories'][1]
    assert figs['key'] == 'in' and figs['exams'] == 1 and figs['months'][0]['month'] == '2026-10'


def test_each_exam_lands_in_one_type_and_over_the_limit_says_no(app, sql):
    er = exam(sql, 2, 'I', location='ER', signed=60, approved=60 + 25 * 60, opens=[(10, 'res.one@ad', 'open')])
    out = exam(sql, 3, 'O', signed=800, approved=900, opens=[(30, 'rad.two@ad', 'open')])
    exam(sql, 4, 'S')                                           # neither: not classified
    exam(sql, 5, 'O', site_label='1')                            # mapped device decides: RH
    rows, summary = build(app)
    assert [r['accession'] for r in rows['urgent']] == [er]
    u = rows['urgent'][0]
    assert u['open_to_signed'] == 50 and u['open_to_signed_within'] == 'NO'
    assert u['signed_to_approved'] == 1500 and u['signed_to_approved_within'] == 'NO'
    assert 'done_to_approved' not in u
    assert sorted(r['accession'] for r in rows['out']) == sorted([out, f'ACC{BASE + 5}'])
    o = next(r for r in rows['out'] if r['accession'] == out)
    assert o['open_to_signed'] == 770 and o['open_to_signed_within'] == 'NO'     # over 12 h
    assert o['done_to_approved'] == 910 and o['done_to_approved_within'] == 'YES'
    assert summary['unclassified'] == 1
    urgent = summary['categories'][0]
    mz = {x['key']: x for x in urgent['measures']}
    assert mz['open_to_signed']['measured'] == 1 and mz['open_to_signed']['within_pct'] == 0.0


def test_a_study_without_times_has_blank_minutes(app, sql):
    exam(sql, 6, 'I', done=None)
    rows, _ = build(app)
    r = rows['in'][0]
    assert r['exam_done_at'] is None and r['open_at'] is None and r['signed_at'] is None
    assert r['done_to_open'] is None and r['done_to_open_within'] is None
    assert r['open_to_signed_within'] is None


# ── the page and the files ────────────────────────────────────────────────────

def test_the_page_runs_on_generate_and_shows_three_types(client, sql):
    exam(sql, 7, 'I', signed=200, approved=900, opens=[(20, 'res.one@ad', 'open')])
    page = client.get('/report/41', headers=ADMIN).get_data(as_text=True)
    assert 'press <strong class="text-white">Generate</strong>' in page
    for key in ('urgent', 'in', 'out', 'critical'):         # every tab shown before Generate
        assert f'data-tab="{key}"' in page
    r = client.get('/report/41', headers=ADMIN, query_string=PERIOD)
    assert r.status_code == 200
    page = r.get_data(as_text=True)
    assert 'could not be loaded' not in page
    assert 'id="r41-urgent"' in page and 'id="r41-in"' not in page      # the first tab only
    assert f'ACC{BASE + 7}' not in page
    assert 'IN <span class="text-slate-500">(1)</span>' in page          # the other types' counts
    for key in ('urgent', 'in', 'out'):
        assert f"/report/41/export.xlsx?category={key}" in page
    page = client.get('/report/41', headers=ADMIN, query_string={**PERIOD, 'tab': 'in'}).get_data(as_text=True)
    assert 'id="r41-in"' in page and 'id="r41-urgent"' not in page
    assert f'ACC{BASE + 7}' in page and 'MRN7' in page
    assert 'name="tab" id="rfp-hidden-tab" value="in"' in page           # Generate stays on the tab
    assert client.get('/report/41', headers=ADMIN,
                      query_string={**PERIOD, 'tab': 'nope'}).status_code == 400


def test_one_workbook_per_patient_type(client, sql):
    acc = exam(sql, 8, 'O', signed=200, approved=900, opens=[(20, 'res.one@ad', 'open')])
    exam(sql, 9, 'I')
    r = client.post('/report/41/export.xlsx?category=out', data=PERIOD, headers=ADMIN)
    assert r.status_code == 200 and r.mimetype.endswith('spreadsheetml.sheet')
    assert r.headers['Content-Disposition'] == \
        'attachment; filename="report_turnaround_OUT_2026-10-01_2026-10-31.xlsx"'
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(r.data))
    assert wb.sheetnames == ['OUT', 'Summary', 'Definitions']
    ws = wb['OUT']
    headers = [c.value for c in ws[4]]
    assert headers[:2] == ['Patient MRN', 'Accession number'] and headers[-1] == 'Within 48 h'
    assert [ws.cell(row=i, column=2).value for i in range(5, ws.max_row + 1)] == [acc]
    assert ws.cell(row=5, column=6).number_format == 'dd/mm/yyyy hh:mm'


@pytest.mark.parametrize('data', [{**PERIOD, 'start_date': '05/10/2026'},
                                  {**PERIOD, 'end_date': "2026-10-31'; --"},
                                  {'start_date': '2026-10-01', 'end_date': (date.today() + timedelta(days=1)).isoformat()}])
def test_a_bad_period_is_a_400(client, sql, data):
    assert client.post('/report/41/export.xlsx?category=in', data=data, headers=ADMIN).status_code == 400
    assert client.get('/report/41', query_string=data, headers=ADMIN).status_code == 400


@pytest.fixture
def go_live(sql):
    sql("DELETE FROM go_live_config")
    sql("INSERT INTO go_live_config (go_live_date) VALUES ('2019-01-01')")


def test_any_period_from_go_live_and_not_before(client, sql, go_live):
    before = {'start_date': '2018-12-31', 'end_date': '2026-10-31'}
    since = {'start_date': '2019-01-01', 'end_date': date.today().isoformat()}
    assert client.get('/report/41', query_string=before, headers=ADMIN).status_code == 400
    assert client.post('/report/41/export.xlsx?category=in', data=before, headers=ADMIN).status_code == 400
    page = client.get('/report/41', query_string=since, headers=ADMIN)
    assert page.status_code == 200
    assert 'r41SinceGoLive' not in page.get_data(as_text=True)     # the button was removed (operator 2026-12-14)
    assert client.post('/report/41/export.xlsx?category=in', data=since, headers=ADMIN).status_code == 200


def test_the_page_opens_on_the_current_year():
    assert tat.default_period(date(2026, 12, 14), date(2019, 1, 1)) == (date(2026, 1, 1), date(2026, 12, 14))
    assert tat.default_period(date(2026, 12, 14), date(2026, 3, 1)) == (date(2026, 3, 1), date(2026, 12, 14))
    assert tat.default_period(date(2026, 12, 14), None) == (date(2026, 1, 1), date(2026, 12, 14))


def test_first_open_is_known_from_the_copy_never_before_2026(app, client, sql):
    """First opens come from the audit copy, which starts on 1 January 2026 and is not extended
    back: an exam that arrived before the copy holds opens keeps them blank, is not measured, and
    the page and the workbook say from when they are known."""
    covered(sql, date(2025, 6, 1))                     # a copy claiming older data: 2026 still
    with app.app_context():
        assert tat.open_known_from() == datetime(2026, 1, 1)

    covered(sql, date(2026, 10, 6))                    # the copy starts after the first exam
    early = exam(sql, 10, 'I', arrived=0, signed=100, approved=200,
                 opens=[(20, 'res.one@ad', 'open'), (150, 'rad.two@ad', 'open')])
    late = exam(sql, 11, 'I', arrived=24 * 60, signed=24 * 60 + 100, approved=24 * 60 + 200,
                opens=[(24 * 60 + 40, 'res.one@ad', 'open')])
    rows, summary = build(app)
    assert summary['open_known_from'] == datetime(2026, 10, 6)
    got = {r['accession']: r for r in rows['in']}
    assert got[early]['open_at'] is None and got[early]['open_after_signed_at'] is None
    assert got[early]['done_to_open'] is None and got[early]['open_to_signed_within'] is None
    assert got[early]['signed_to_approved'] == 100                     # not from first open: kept
    assert got[late]['open_at'] == m(24 * 60 + 40) and got[late]['open_to_signed'] == 60
    figs = summary['categories'][1]
    assert figs['open_unknown'] == 1
    mz = {x['key']: x for x in figs['measures']}
    assert mz['open_to_signed']['measured'] == 1 and mz['open_to_signed']['within_pct'] == 100.0
    assert mz['signed_to_approved']['measured'] == 2
    note = ('First open and first open after Signed 1 come from the PACS audit trail; the oldest '
            'data is 06-Oct-2026. Before that date these columns are blank.')
    page = client.get('/report/41', query_string=PERIOD, headers=ADMIN).get_data(as_text=True)
    assert page.count(note) == 2                     # the open tab's header, and the definitions
    from openpyxl import load_workbook
    r = client.post('/report/41/export.xlsx?category=in', data=PERIOD, headers=ADMIN)
    definitions = [c.value for c in load_workbook(io.BytesIO(r.data))['Definitions']['B']]
    assert any(note in (v or '') for v in definitions)

    sql("DELETE FROM settings WHERE key LIKE 'pacs_audit_copied_%'")      # no copy at all
    rows, summary = build(app)
    assert summary['open_known_from'] is None and rows['in'][0]['open_at'] is None


def test_an_unknown_patient_type_is_a_400(client, sql):
    assert client.post('/report/41/export.xlsx?category=all', data=PERIOD, headers=ADMIN).status_code == 400


def test_the_export_needs_the_licence_before_any_query(app, client, sql, monkeypatch):
    monkeypatch.setitem(app.config, 'LICENSE', {'export': False})
    monkeypatch.setattr(tat, 'build', lambda *a, **k: pytest.fail('queried without the licence'))
    r = client.post('/report/41/export.xlsx?category=in', data=PERIOD, headers=ADMIN)
    assert r.status_code == 403 and 'license' in r.get_json()['error'].lower()


def test_only_a_user_granted_report_41_opens_it(client, sql):
    grant_report(sql, GRANTED, 41, True)
    grant_report(sql, REFUSED, 41, False)
    for uid, expected in ((GRANTED, 200), (REFUSED, 403)):
        h = {'X-Test-Uid': str(uid)}
        assert client.get('/report/41', headers=h).status_code == expected
        assert client.post('/report/41/export.xlsx?category=in', data=PERIOD, headers=h).status_code == expected


def test_the_migration_registers_the_report(app):
    from db import db
    with app.app_context():
        name = db.session.execute(text("SELECT report_name FROM report_template WHERE report_id = 41")).scalar()
    assert name == 'Report Turnaround by Patient Type'


# ── who: the three name columns ───────────────────────────────────────────────

def test_who_opened_wrote_the_note_and_opened_after_signed_1(app, sql):
    sql("""INSERT INTO physician_alias_map (alias, canonical_name, dismissed)
           VALUES ('rad.two@ad', 'Dr Rad Two', false)""")
    exam(sql, 30, 'I', signed=200, approved=900, note=50,
         opens=[(20, 'res.one@ad', 'open'), (450, 'rad.two@ad', 'open')])
    rows, _ = build(app)
    r = rows['in'][0]
    assert r['open_by'] == 'Res One'                    # the login as First Last
    assert r['note_by'] == 'Res One'
    assert r['open_after_signed_by'] == 'Dr Rad Two'    # the curated name
    headers = [h for h, _, _ in tat.columns('in')]
    for when, who in (('First open', 'First open by'), ('Sticky note', 'Sticky note by'),
                      ('First open after signed 1', 'First open after signed 1 by')):
        assert headers.index(who) == headers.index(when) + 1


def test_someone_who_left_reads_former_staff():
    assert tat._name('res.one@ad', 'Dr Res One', True) == 'Former staff'
    assert tat._name('res.one@ad', None, False) == 'Res One'
    assert tat._name(None, None, True) is None


def test_names_are_blank_with_first_open_before_the_oldest_data(app, sql):
    covered(sql, date(2026, 10, 6))
    exam(sql, 31, 'I', signed=200, approved=900, opens=[(20, 'res.one@ad', 'open'), (450, 'rad.two@ad', 'open')])
    rows, _ = build(app)
    r = rows['in'][0]
    assert r['open_by'] is None and r['open_after_signed_by'] is None


# ── the critical results tab ──────────────────────────────────────────────────

_NOTE = 0


def crit(sql, n, minutes, found=True, reported=False, attributes='120000', author='rad.two@ad',
         deleted='N', when=None):
    """A note on study n as the nightly copy stores it: the classification is the booleans."""
    global _NOTE
    _NOTE += 1
    sql("""INSERT INTO etl_sticky_notes (data_db_uid, study_db_uid, user_name, date_created,
               delete_indication, data_len, attributes, critical_found, critical_reported)
           VALUES (:d, :u, :a, :t, :x, 40, :at, :f, :r)""",
        d=BASE * 10 + _NOTE, u=BASE + n, a=author, t=when or m(minutes), x=deleted, at=attributes,
        f=found, r=reported)


def critical_rows(app):
    rows, summary = build(app)
    return {r['accession']: r for r in rows['critical']}, summary


def test_a_critical_note_is_what_the_copy_classified(app, sql):
    """Critical = the stored booleans (CRITICAL and FOUND / REPORTED, decided in Oracle); a note
    the copy did not classify critical, a deleted one, one outside the period are not."""
    picked = exam(sql, 40, 'I', opens=[(5, 'res.one@ad', 'open')])
    crit(sql, 40, 20, found=True)
    crit(sql, 40, 60, found=False, reported=True, attributes='113000', author='res.one@ad')
    not_critical = exam(sql, 41, 'I', note=30)                               # a plain sticky note
    crit(sql, 41, 40, found=False, reported=False)
    crit(sql, 41, 45, found=None, reported=None)                             # before 2026: unknown
    deleted = exam(sql, 42, 'I')
    crit(sql, 42, 40, deleted='Y')
    later = exam(sql, 43, 'I')
    crit(sql, 43, 0, when=datetime(2026, 11, 2, 9, 0))                      # outside the period
    got, summary = critical_rows(app)
    assert list(got) == [picked]
    r = got[picked]
    assert r['found_at'] == m(20) and r['reported_at'] == m(60) and r['critical_notes'] == 2
    assert r['note_by'] == 'Rad Two' and r['first_note_at'] == m(20)
    assert r['patient_type'] == 'IN' and r['flagged'] == 'N'
    assert r['to_found'] == 15 and r['to_reported'] == 55 and r['within_30'] == 'YES'
    assert summary['critical']['exams'] == 1 and summary['critical']['within_pct'] == 100.0
    # Report 41's own Sticky note column reads sticky notes only (113000), as before
    assert [x['note_at'] for x in build(app)[0]['in'] if x['accession'] == not_critical] == [m(30)]
    assert {not_critical, deleted, later}.isdisjoint(got)


def test_the_clock_starts_at_the_residents_first_open_inside_the_window(app, sql):
    # no resident: the first open by anyone, inside [study date or arrival - 1 h, first note]
    anyone = exam(sql, 50, 'O', opens=[(-570, 'tech.one@ad', 'open'),     # 22:30 the day before: out
                                         (20, 'tech.two@ad', 'open'),
                                         (25, 'tech.two@ad', 'lock'),      # a lock is not an open
                                         (45, 'res.one@ad', 'open')])      # after the note: out
    crit(sql, 50, 30)
    # the PACS prelim signer is the resident when no wet read is in the audit copy
    prelim = exam(sql, 51, 'I', prelim_by='RES.ONE@AD ',
                  opens=[(5, 'tech.one@ad', 'open'), (50, 'res.one@ad', 'open')])
    crit(sql, 51, 70)
    # the first wet read's login wins over the prelim signer
    wet = exam(sql, 52, 'I', prelim_by='res.one@ad',
               opens=[(5, 'res.one@ad', 'open'), (30, 'rad.two@ad', 'wetread'), (40, 'rad.two@ad', 'open')])
    crit(sql, 52, 80)
    got, _ = critical_rows(app)
    a = got[anyone]
    assert a['open_at'] == m(20) and a['open_by'] == 'Tech Two' and a['open_resident_at'] is None
    assert a['clock_from'] == 'First open by anyone' and a['to_found'] == 10 and a['within_30'] == 'YES'
    p = got[prelim]
    assert p['resident'] == 'Res One' and p['open_resident_at'] == m(50) and p['open_at'] == m(5)
    assert p['clock_from'] == 'Resident' and p['to_found'] == 20 and p['within_30'] == 'YES'
    w = got[wet]
    assert w['resident'] == 'Rad Two' and w['open_resident_at'] == m(40)
    assert w['to_found'] == 40 and w['within_30'] == 'NO'


def test_the_residents_open_is_the_same_login_exactly(app, sql):
    """Operator 2026-12-14: as the hospital's query, LOWER(TRIM(login)) = LOWER(TRIM(signer));
    the same name under another @domain is not the resident's open."""
    other = exam(sql, 53, 'I', prelim_by='res.one@ad',
                 opens=[(5, 'res.one@sj', 'open'), (20, 'RES.ONE@AD ', 'open')])
    crit(sql, 53, 40)
    r = critical_rows(app)[0][other]
    assert r['open_at'] == m(5) and r['open_resident_at'] == m(20) and r['to_found'] == 20


def test_ot_and_bmd_are_not_critical_results(app, sql):
    """Operator 2026-12-14: the critical tab leaves out OT and BMD, as the other tabs do."""
    kept = exam(sql, 54, 'I')
    crit(sql, 54, 10)
    for n, modality in ((55, 'OT'), (56, 'BMD')):
        exam(sql, n, 'I')
        sql("UPDATE etl_didb_studies SET storing_ae = 'NOT_MAPPED_41', study_modality = :m "
            "WHERE study_db_uid = :u", m=modality, u=BASE + n)
        crit(sql, n, 10)
    assert list(critical_rows(app)[0]) == [kept]


def test_within_30_states(app, sql):
    flag_only = exam(sql, 60, 'I', location='ER', critical_flag='Y', opens=[(5, 'res.one@ad', 'open')])
    no_open = exam(sql, 61, 'S')
    crit(sql, 61, 30)
    got, summary = critical_rows(app)
    assert got[flag_only]['within_30'] == 'NO NOTE' and got[flag_only]['flagged'] == 'Y'
    assert got[flag_only]['patient_type'] == 'Urgent' and got[flag_only]['critical_flag'] == 'Y'
    assert got[no_open]['within_30'] == 'NO OPEN' and got[no_open]['patient_type'] == 'Other'
    c = summary['critical']
    assert (c['exams'], c['measured'], c['no_open'], c['no_note'], c['flagged']) == (2, 0, 1, 1, 1)
    assert c['within_pct'] is None


def test_within_30_is_blank_before_first_opens_are_known():
    row = {'arrived_at': datetime(2025, 12, 31, 8), 'study_date': date(2025, 12, 31),
           'first_note_at': datetime(2025, 12, 31, 9), 'found_at': datetime(2025, 12, 31, 9),
           'open_at': datetime(2025, 12, 31, 8, 50)}
    r = tat.shape_critical(row, datetime(2026, 1, 1))
    assert r['within_30'] is None and r['open_at'] is None and r['to_found'] is None
    at_limit = dict(row, arrived_at=datetime(2026, 1, 2, 8), study_date=date(2026, 1, 2),
                    open_at=datetime(2026, 1, 2, 8, 30), first_note_at=datetime(2026, 1, 2, 9),
                    found_at=datetime(2026, 1, 2, 9))
    assert tat.shape_critical(at_limit, datetime(2026, 1, 1))['within_30'] == 'YES'     # 30 min
    over = dict(at_limit, first_note_at=datetime(2026, 1, 2, 9, 0, 30))
    assert tat.shape_critical(over, datetime(2026, 1, 1))['within_30'] == 'NO'


# ── the Excel files: readable ─────────────────────────────────────────────────

def _load(r):
    from openpyxl import load_workbook
    assert r.status_code == 200, r.get_data(as_text=True)
    return load_workbook(io.BytesIO(r.data))


def test_the_critical_workbook(client, sql):
    acc = exam(sql, 70, 'I', opens=[(5, 'res.one@ad', 'open')])
    crit(sql, 70, 20)
    crit(sql, 70, 95, found=False, reported=True)
    r = client.post('/report/41/export.xlsx?category=critical', data=PERIOD, headers=ADMIN)
    assert r.headers['Content-Disposition'] == 'attachment; filename="critical_results_2026-10-01_2026-10-31.xlsx"'
    wb = _load(r)
    assert wb.sheetnames == ['Critical results', 'Summary', 'Definitions']
    ws = wb['Critical results']
    assert 'Critical results' in ws['A1'].value and '01/10/2026 to 31/10/2026' in ws['A2'].value
    assert 'oldest data is' in ws['A3'].value
    headers = [c.value for c in ws[4]]
    assert headers == ['Patient MRN', 'Accession number', 'Type of exam', 'Unit', 'Patient type',
                       'Images arrival', 'Flagged critical', 'PACS critical flag', 'Resident', 'Radiologist',
                       'First open by the resident', 'First open', 'First open by', 'Found at', 'Reported at',
                       'Critical notes', 'Note by', 'Clock from', 'Time to found (h:mm)',
                       'Time to reported (h:mm)', 'Within 30 min']
    row = {h: ws.cell(row=5, column=i + 1) for i, h in enumerate(headers)}
    assert row['Accession number'].value == acc
    assert row['Time to found (h:mm)'].number_format == '[h]:mm'
    assert row['Time to found (h:mm)'].value == timedelta(minutes=15)      # a real duration, 0:15
    assert row['Time to reported (h:mm)'].value == timedelta(minutes=90)
    assert row['Found at'].number_format == 'dd/mm/yyyy hh:mm'
    assert row['Within 30 min'].value == 'YES' and row['Within 30 min'].fill.fgColor.rgb.endswith('C6EFCE')
    assert ws.freeze_panes == 'C5' and ws.auto_filter.ref.startswith('A4')
    assert ws.print_title_rows in ('$4:$4', '4:4')
    assert ws.page_setup.orientation == 'landscape' and ws.sheet_properties.pageSetUpPr.fitToPage
    sm = wb['Summary']
    assert [c.value for c in sm[3]][:3] == ['Month', 'Exams', 'Flagged']
    assert sm.cell(row=4, column=7).number_format == '0.0%' and sm.cell(row=4, column=7).value == 1.0
    assert sm.cell(row=4, column=10).number_format == '[h]:mm'
    terms = [c.value for c in wb['Definitions']['A']]
    assert 'Within 30 min' in terms and 'Time to found (h:mm)' in terms


def test_the_patient_type_workbook_reads_hours_and_minutes(client, sql):
    exam(sql, 71, 'I', signed=200, approved=900, note=50,
         opens=[(20, 'res.one@ad', 'open'), (450, 'rad.two@ad', 'open')])
    wb = _load(client.post('/report/41/export.xlsx?category=in', data=PERIOD, headers=ADMIN))
    ws = wb['IN']
    headers = [c.value for c in ws[4]]
    for who in ('First open by', 'Sticky note by', 'First open after signed 1 by'):
        assert who in headers
    assert 'Exam done to approved (h:mm)' in headers and not any(h.startswith('Minutes') for h in headers)
    row = {h: ws.cell(row=5, column=i + 1) for i, h in enumerate(headers)}
    assert row['Signed 1 to approved (h:mm)'].number_format == '[h]:mm'
    assert row['Signed 1 to approved (h:mm)'].value == timedelta(minutes=700)        # 11:40
    assert row['First open after signed 1 by'].value == 'Rad Two'
    assert row['Within 24 h'].value == 'YES'
    assert row['Images arrival'].number_format == 'dd/mm/yyyy hh:mm'
    assert ws.freeze_panes == 'C5'
    pct = wb['Summary'].cell(row=4, column=8)
    assert pct.number_format == '0.0%'
    assert wb['Summary'].cell(row=4, column=6).number_format == '[h]:mm'


def test_each_tab_has_its_own_download_and_the_critical_tab(client, sql):
    acc = exam(sql, 72, 'I', opens=[(5, 'res.one@ad', 'open')])
    crit(sql, 72, 20)
    page = client.get('/report/41', headers=ADMIN, query_string=PERIOD).get_data(as_text=True)
    for key in ('urgent', 'in', 'out', 'critical'):                       # left panel
        assert f"/report/41/export.xlsx?category={key}" in page
    assert page.count('Download Excel') == 1                              # the open tab's
    page = client.get('/report/41', headers=ADMIN,
                      query_string={**PERIOD, 'tab': 'critical'}).get_data(as_text=True)
    assert 'data-tab="critical"' in page and 'id="r41-critical"' in page
    assert page.count("/report/41/export.xlsx?category=critical") == 2    # left panel + the tab
    assert page.count('Download Excel') == 1
    pane = page[page.index('id="r41-critical"'):]
    assert acc in pane and 'class="yes"' in pane


def test_the_exams_table_turns_pages_of_25(client, sql):
    """Every row is in the page, 25 shown at a time (operator 2026-12-16); no pager under 26."""
    for n in range(100, 130):
        exam(sql, n, 'I')
    page = client.get('/report/41', headers=ADMIN, query_string={**PERIOD, 'tab': 'in'}).get_data(as_text=True)
    table = page[page.index('<tbody id="r41-rows">'):]
    table = table[:table.index('</tbody>')]
    assert table.count('<tr') == 30 and table.count('<tr hidden>') == 5
    assert '1–25 of 30' in page and 'Page 1 of 2' in page
    assert page.index('id="r41-next"') < page.index('What each column is')
    exam(sql, 130, 'O')
    page = client.get('/report/41', headers=ADMIN, query_string={**PERIOD, 'tab': 'out'}).get_data(as_text=True)
    assert 'id="r41-rows"' in page and 'id="r41-next"' not in page

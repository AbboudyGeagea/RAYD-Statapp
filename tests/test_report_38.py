"""
tests/test_report_38.py — Report 38, the ER dashboard (until 2026-11-14 the page /er): a
report like every other (CLAUDE.md rule 8, to-do item 25). Per-user report access, the old
address redirects, the shared left panel's filters reach the figures, and migration 0150
adds the catalogue row, the licence entry and access for whoever had the page.
"""
import os
from datetime import date, datetime, timedelta

import pytest
from sqlalchemy import text

from conftest import as_before_0152, grant_report

ADMIN = {'X-Test-Role': 'administrator'}
GRANTED, REFUSED, NO_ROW = 9481, 9482, 9483
VIEWER = {'X-Test-Role': 'user', 'X-Test-Uid': str(GRANTED)}
DAY = date(2026, 10, 15)
PERIOD = {'start_date': '2026-10-01', 'end_date': '2026-10-31'}
MIGRATION = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                         'migrations', '0150_report_38_er_dashboard.sql')


ARRIVED = datetime(DAY.year, DAY.month, DAY.day, 10, 0)


@pytest.fixture
def sql(app):
    from db import db
    with app.app_context():
        def run(statement, **params):
            db.session.execute(text(statement), params)
            db.session.commit()
        run("DELETE FROM etl_pacs_audit_events")
        run("DELETE FROM pacs_user_role_override WHERE login_id IN ('RES.ONE', 'RAD.TWO', 'RAD.THREE')")
        run("""INSERT INTO aetitle_modality_map (aetitle, modality, site_id)
               VALUES ('CT_ER', 'CT', (SELECT id FROM sites WHERE is_default LIMIT 1)),
                      ('MR_ER', 'MR', (SELECT id FROM sites WHERE is_default LIMIT 1))""")
        run("""INSERT INTO pacs_user_role_override (login_id, role)
               VALUES ('RES.ONE', 'residents'), ('RAD.TWO', 'radiologists'), ('RAD.THREE', 'radiologists')""")
        covered(run, date(2026, 10, 1))
        access(run, GRANTED, 'user', True)
        access(run, REFUSED, 'user', False)
        access(run, NO_ROW, 'user', None)
        yield run
        db.session.rollback()
        run("DELETE FROM etl_pacs_audit_events")
        run("DELETE FROM pacs_user_role_override WHERE login_id IN ('RES.ONE', 'RAD.TWO', 'RAD.THREE')")


def covered(sql, since):
    """The PACS audit trail copy holds events from `since` (ETL_JOBS/etl_pacs_audit.coverage)."""
    sql("DELETE FROM settings WHERE key IN ('pacs_audit_copied_from', 'pacs_audit_copied_until')")
    sql("""INSERT INTO settings (key, value) VALUES ('pacs_audit_copied_from', :f), ('pacs_audit_copied_until', :u)""",
        f=since.isoformat(), u=datetime.now().strftime('%Y-%m-%d %H:%M:%S'))


def access(sql, uid, role, enabled):
    """A real user granted RH and, unless None, its report 38 access (conftest.grant_report)."""
    grant_report(sql, uid, 38, enabled, role)


def study(sql, uid, ae, location='ER', minutes=45, accession=None):
    """A reported study: in the PACS at 10:00, report composed and PACS final `minutes` later."""
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_instance_uid, accession_number,
               storing_ae, study_date, patient_location, pacs_site_id_raw, insert_time, rep_study_last_composed_ts,
               rep_final_timestamp)
           VALUES (:u, :u, :x, :a, :ae, :d, :l, (SELECT pacs_site_id FROM sites WHERE is_default LIMIT 1), :t, :r, :r)""",
        u=uid, x=f'1.2.38.{uid}', a=accession or f'38{uid}', ae=ae, d=DAY, l=location, t=ARRIVED,
        r=ARRIVED + timedelta(minutes=minutes))


_ids = iter(range(1, 1_000_000))


def event(sql, uid, minutes, kind, login):
    """A PACS audit trail event on the study, `minutes` after its images arrived."""
    sql("""INSERT INTO etl_pacs_audit_events (log_dbid, event_at, kind, user_name, study_instance_uid)
           VALUES (:i, :t, :k, :l, :x)""", i=next(_ids), t=ARRIVED + timedelta(minutes=minutes), k=kind,
        l=login, x=f'1.2.38.{uid}')


def three_studies(sql):
    """1: resident 30 min (open 5 -> wet read 35), radiologist 40 min (their open at 20 is before
    the wet read; from 50 -> approval 90). 2: no wet read, radiologist 90 min (10 -> 100).
    3: approved by a radiologist who never opened it: not measured."""
    for uid in (1, 2, 3):
        study(sql, uid, 'CT_ER')
    event(sql, 1, 5, 'open', 'res.one@ad')
    event(sql, 1, 20, 'open', 'rad.two@ad')
    event(sql, 1, 35, 'wetread', 'res.one@ad')
    event(sql, 1, 50, 'lock', 'rad.two@ad')
    event(sql, 1, 90, 'approve', 'rad.two@ad')
    event(sql, 2, 10, 'open', 'rad.two@ad')
    event(sql, 2, 100, 'approve', 'rad.two@ad')
    event(sql, 3, 30, 'approve', 'rad.three@ad')


def load(client, **extra):
    r = client.get('/report/38/data', headers=ADMIN, query_string={**PERIOD, **extra})
    assert r.status_code == 200, r.get_data(as_text=True)
    return r.get_json()


# ── who can see it ────────────────────────────────────────────────────────────

@pytest.mark.parametrize('who, expected', [('admin', 200), ('granted', 200), ('refused', 403),
                                           ('no_row', 403)])
def test_report_access_decides_who_opens_it(client, sql, who, expected):
    """As /viewer/38 decides it; the data checks it too, so it cannot be reached around the page."""
    headers = {'admin': ADMIN, 'granted': VIEWER,
               'refused': {'X-Test-Role': 'user', 'X-Test-Uid': str(REFUSED)},
               'no_row': {'X-Test-Role': 'user', 'X-Test-Uid': str(NO_ROW)}}[who]
    assert client.get('/report/38', headers=headers).status_code == expected
    assert client.get('/report/38/data', headers=headers).status_code == expected


def test_the_old_address_leads_to_report_38(client, sql):
    r = client.get('/er', headers=VIEWER)
    assert r.status_code == 302 and r.headers['Location'].endswith('/viewer/38')


# ── what the panel sends reaches the figures ─────────────────────────────────

def test_only_er_studies_count(client, sql):
    study(sql, 1, 'CT_ER')
    study(sql, 2, 'MR_ER')
    study(sql, 3, 'CT_ER', location='OPD')
    assert load(client)['kpi']['studies'] == 2


def test_an_sr_behind_the_gateway_is_left_out(client, sql):
    """A gateway's AE is mapped to 'PACS'; the study's own modality decides (rule 2)."""
    sql("""INSERT INTO aetitle_modality_map (aetitle, modality, site_id)
           VALUES ('GW_ER', 'PACS', (SELECT id FROM sites WHERE is_default LIMIT 1))""")
    study(sql, 1, 'CT_ER')
    study(sql, 2, 'GW_ER')
    sql("UPDATE etl_didb_studies SET study_modality = 'SR' WHERE study_db_uid = 2")
    d = load(client)
    assert d['kpi']['studies'] == 1 and [m['modality'] for m in d['by_modality']] == ['CT']


def test_the_modality_dropdown_filters_while_ticked(client, sql):
    study(sql, 1, 'CT_ER')
    study(sql, 2, 'MR_ER')
    assert load(client, modality='CT', mod_enabled='on')['kpi']['studies'] == 1
    assert load(client, modality='ct ', mod_enabled='on')['kpi']['studies'] == 1   # any case or padding
    assert load(client, modality='CT')['kpi']['studies'] == 2                      # tick off: not applied


def test_arrival_to_approved_and_the_target_is_set_in_hours(client, sql):
    """Images arrival (PACS insert) -> approved: no audit approval here, so the PACS final."""
    study(sql, 1, 'CT_ER', minutes=45)
    study(sql, 2, 'MR_ER', minutes=90)
    study(sql, 3, 'MR_ER', minutes=20)
    sql("UPDATE etl_didb_studies SET rep_final_timestamp = NULL WHERE study_db_uid = 3")     # composed only
    default = load(client)
    assert default['target'] == 60 and default['kpi']['approved'] == 2
    arr = default['kpi']['arrival']
    assert (arr['n'], arr['within'], arr['outside'], arr['median']) == (2, 1, 1, 67.5)
    two_hours = load(client, sla_hours='2')
    assert two_hours['target'] == 120 and two_hours['kpi']['arrival']['within'] == 2
    assert load(client, sla_hours='0')['target'] == 60                 # not positive: 1 h
    assert load(client, sla_hours='nan')['target'] == 60
    assert load(client, sla_hours='500')['target'] == 48 * 60          # at most 48 h


# ── the reading clock: each person's own step (operator, 2026-12-22) ──────────

def test_each_person_is_measured_on_their_own_step(client, sql):
    three_studies(sql)
    d = load(client)
    rads = {r['name']: r for r in d['radiologists']}
    assert list(rads) == ['Rad Two', 'Rad Three']                      # most studies first
    two = rads['Rad Two']
    assert (two['read'], two['n'], two['within'], two['outside'], two['not_measured']) == (2, 2, 1, 1, 0)
    assert (two['median'], two['pct'], two['compliant']) == (65.0, 50.0, False)
    three = rads['Rad Three']
    assert (three['read'], three['n'], three['not_measured'], three['compliant']) == (1, 0, 1, False)
    [res] = d['residents']
    assert (res['name'], res['read'], res['within'], res['median'], res['compliant']) == ('Res One', 1, 1, 30.0, True)

    k = d['kpi']
    assert (k['radiologist']['steps'], k['radiologist']['n'], k['radiologist']['within']) == (3, 2, 1)
    assert (k['resident']['steps'], k['resident']['n'], k['resident']['within']) == (1, 1, 1)
    # compliant = every measured study within; someone with nothing measured is not counted
    assert k['radiologists'] == {'compliant': 0, 'measured': 1}
    assert k['residents'] == {'compliant': 1, 'measured': 1}


def test_first_open_by_anyone_to_approved(client, sql):
    """The study's first open by any resident or radiologist -> approved: the whole reading. The
    audit trail's approval wins over the PACS final (45 min here, operator 2026-12-22).
    1: resident opens at 5, approved at 90 -> 85. 2: radiologist opens at 10, approved at 100 -> 90.
    3: never opened: not measured. Only where first opens are known."""
    three_studies(sql)
    d = load(client)
    opn = d['kpi']['open']
    assert (opn['n'], opn['within'], opn['median']) == (2, 0, 87.5)
    assert d['kpi']['arrival']['median'] == 90.0                                # 90, 100, 30
    assert load(client, sla_hours='1.45')['kpi']['open']['within'] == 1          # 87 min: 85 only
    covered(sql, date(2026, 10, 20))
    assert load(client)['kpi']['open']['n'] == 0


def test_a_longer_target_makes_the_radiologist_compliant(client, sql):
    three_studies(sql)
    d = load(client, sla_hours='1.5')
    assert d['kpi']['radiologists'] == {'compliant': 1, 'measured': 1}
    assert [b['label'] for b in d['distribution']] == ['≤ 30 min', '30 min – 1 h', '1 h – 1.5 h', '1.5 h – 2 h',
                                                       '2 h – 4 h', '> 4 h']          # the target is an edge
    assert [b['within'] for b in d['distribution']] == [True, True, True, False, False, False]
    assert [b['radiologist']['n'] for b in d['distribution']] == [0, 1, 1, 0, 0, 0]


def test_a_wet_read_signed_by_a_radiologist_is_not_a_resident(client, sql):
    """Who wet-reads and approves alone is measured from their own first open to the approval."""
    study(sql, 1, 'CT_ER')
    event(sql, 1, 5, 'open', 'rad.two@ad')
    event(sql, 1, 25, 'wetread', 'rad.two@ad')
    event(sql, 1, 45, 'approve', 'rad.two@ad')
    d = load(client)
    assert d['residents'] == [] and d['kpi']['wet_by_radiologist'] == 1
    assert [(r['name'], r['median']) for r in d['radiologists']] == [('Rad Two', 40.0)]


def test_studies_before_first_opens_are_known_are_not_measured(client, sql):
    covered(sql, date(2026, 10, 20))                    # after the study's arrival
    three_studies(sql)
    d = load(client)
    assert d['kpi']['not_known'] == 3 and d['kpi']['radiologist']['n'] == 0
    assert d['open_known_from'] == '2026-10-20'
    assert [r['read'] for r in d['radiologists']] == [2, 1]          # still read, not measured


def test_the_figures_per_day_modality_and_hour(client, sql):
    three_studies(sql)
    d = load(client)
    [day] = d['by_day']
    assert day['day'] == DAY.isoformat() and day['studies'] == 3 and day['radiologist']['median'] == 65.0
    assert [m['modality'] for m in d['by_modality']] == ['CT']
    assert len(d['by_hour']) == 24 and d['by_hour'][10]['studies'] == 3


# ── CSV, one per chart ────────────────────────────────────────────────────────

def csv_of(client, part, headers=ADMIN, **extra):
    return client.get('/report/38/export.csv', headers=headers, query_string={**PERIOD, 'part': part, **extra})


@pytest.mark.parametrize('part, first', [
    ('studies', 'Accession'), ('people', 'Role'), ('trend', 'Date'), ('modality', 'Modality'),
    ('hour', 'Hour of arrival'), ('distribution', 'Band'), ('critical', 'Group')])
def test_every_chart_has_its_csv(client, sql, part, first):
    three_studies(sql)
    r = csv_of(client, part)
    assert r.status_code == 200, r.get_data(as_text=True)
    assert r.mimetype == 'text/csv'
    assert r.headers['Content-Disposition'] == f'attachment; filename="er_{part}_2026-10-01_2026-10-31.csv"'
    body = r.get_data(as_text=True).lstrip('\ufeff')
    assert body.splitlines()[0].split(',')[0] == first


def test_the_study_list_has_each_step(client, sql):
    three_studies(sql)
    import csv as _csv, io as _io
    rows = list(_csv.DictReader(_io.StringIO(csv_of(client, 'studies').get_data(as_text=True).lstrip('\ufeff'))))
    one = next(r for r in rows if r['Accession'] == '381')
    assert (one['Resident'], one['Resident minutes'], one['Resident within 60 min']) == ('Res One', '30.0', 'YES')
    assert (one['Radiologist'], one['Radiologist minutes']) == ('Rad Two', '40.0')
    assert (one['Arrival → approved minutes'], one['First open → approved minutes'],
            one['First open → approved within 60 min']) == ('90.0', '85.0', 'NO')
    people = list(_csv.DictReader(_io.StringIO(csv_of(client, 'people').get_data(as_text=True).lstrip('\ufeff'))))
    assert [(p['Role'], p['Name'], p['Compliant (100 % within)']) for p in people] == [
        ('Resident', 'Res One', 'YES'), ('Radiologist', 'Rad Two', 'NO'), ('Radiologist', 'Rad Three', '')]


def test_a_formula_in_the_data_reaches_the_csv_as_text(client, sql):
    study(sql, 1, 'CT_ER', accession='=HYPERLINK("x")')
    body = csv_of(client, 'studies').get_data(as_text=True)
    assert '"\'=HYPERLINK(""x"")"' in body


def test_the_csv_needs_the_report_the_licence_and_a_known_chart(app, client, sql, monkeypatch):
    assert csv_of(client, 'people', headers={'X-Test-Role': 'user', 'X-Test-Uid': str(REFUSED)}).status_code == 403
    assert csv_of(client, 'people', headers=VIEWER).status_code == 200
    assert csv_of(client, 'nothing').status_code == 400
    assert csv_of(client, 'people', start_date='yesterday').status_code == 400
    monkeypatch.setitem(app.config, 'LICENSE', {'export': False})
    assert csv_of(client, 'people').status_code == 403


def oru(sql, uid, labels, critical):
    """The study's report, as the NLP worker analysed it."""
    sql("INSERT INTO hl7_oru_reports (id, accession_number, report_text) VALUES (:u, :a, 'x')", u=uid, a=f'38{uid}')
    sql("""INSERT INTO hl7_oru_analysis (report_id, affirmed_labels, is_critical, nlp_version)
           VALUES (:u, :l, :c, 'medspacy-v6')""", u=uid, l=labels, c=critical)


def test_critical_results_in_the_er(client, sql):
    """Report 36's "Critical results" tab, for the ER studies Report 36 leaves out (2026-12-13):
    the first result measured against this page's reporting target."""
    study(sql, 1, 'CT_ER', minutes=45)
    study(sql, 2, 'MR_ER', minutes=90)
    study(sql, 3, 'CT_ER', location='OPD', minutes=30)          # not ER: Report 36's
    oru(sql, 1, ['Pneumothorax'], True)
    oru(sql, 2, [], False)
    oru(sql, 3, ['Pneumothorax'], True)

    c = load(client)['critical']
    assert (c['reported'], c['critical']) == (2, 1)
    assert c['first_within'] == {'limit': 1.0, 'n': 1, 'pct': 100.0}       # 45 min, target 1 h
    assert c['overall']['critical']['final']['median'] == 0.75
    assert c['overall']['other']['final']['median'] == 1.5
    assert [(r['label'], r['n'], r['first_within']['pct']) for r in c['by_label']] == [('Pneumothorax', 1, 100.0)]
    assert load(client, sla_hours='0.5')['critical']['first_within']['pct'] == 0.0
    assert load(client, modality='MR', mod_enabled='on')['critical']['critical'] == 0

    html = client.get('/report/38', headers=ADMIN).get_data(as_text=True)
    assert 'id="critical-section"' in html and 'data-explain="er-critical"' in html


def test_the_page_opens_on_the_last_30_days(client, sql):
    html = client.get('/report/38', headers=ADMIN).get_data(as_text=True)
    first = (date.today() - timedelta(days=30)).isoformat()
    assert f'name="start_date" value="{first}"' in html
    assert f'name="end_date" value="{date.today().isoformat()}"' in html
    assert 'name="sla_hours" value="1"' in html
    assert "url_for" not in html and '/report/38/data' in html


# ── migration 0150 ────────────────────────────────────────────────────────────

def _statements():
    body = '\n'.join(l for l in open(MIGRATION, encoding='utf-8').read().splitlines()
                     if not l.strip().startswith('--'))
    return [s.strip() for s in body.split(';') if s.strip()]


def test_report_38_is_in_the_report_catalogue(app):
    from db import db
    with app.app_context():
        row = db.session.execute(text(
            "SELECT report_name, is_base FROM report_template WHERE report_id = 38")).first()
    assert row == ('ER Analytics Dashboard', True)


@pytest.mark.parametrize('licence, expected', [
    ('{"reports": [22, 37]}', [22, 37, 38]),
    ('{"reports": [22, 37], "er_dashboard": true}', [22, 37, 38]),
    ('{"reports": [22, 37], "er_dashboard": false}', [22, 37]),   # the ER page was switched off
])
def test_the_licence_gains_report_38_once(app, licence, expected):
    from db import db
    update = next(s for s in _statements() if s.startswith('UPDATE settings'))
    with app.app_context():
        db.session.execute(text("""INSERT INTO settings (key, value) VALUES ('license', :v)
                                   ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"""), {'v': licence})
        db.session.execute(text(update))
        db.session.execute(text(update))
        reports = db.session.execute(text("SELECT value::jsonb->'reports' FROM settings WHERE key = 'license'")).scalar()
        db.session.rollback()
    assert reports == expected


def test_access_carries_over_who_had_the_page(app):
    """Every role but tec could open /er; an existing row stays as it is."""
    from db import db
    grant = next(s for s in _statements() if s.startswith('INSERT INTO report_access_control'))
    people = {9491: 'viewer', 9492: 'tec', 9493: 'finance', 9494: 'viewer'}
    with app.app_context():
        as_before_0152(db.session)
        for uid, role in people.items():
            db.session.execute(text("INSERT INTO users (id, username, password_hash, role) VALUES (:u, :n, 'x', :r)"),
                               {'u': uid, 'n': f'r38m-{uid}', 'r': role})
        db.session.execute(text("""INSERT INTO report_access_control (user_id, report_template_id, is_enabled)
                                   VALUES (9494, 38, FALSE)"""))
        db.session.execute(text(grant))
        got = dict(db.session.execute(text("""SELECT user_id, is_enabled FROM report_access_control
                                              WHERE report_template_id = 38 AND user_id BETWEEN 9491 AND 9494""")).fetchall())
        db.session.rollback()
    assert got == {9491: True, 9492: False, 9493: True, 9494: False}


def test_the_home_page_card_opens_report_38():
    src = open(os.path.join(os.path.dirname(MIGRATION), '..', 'templates', 'viewer_dashboard.html'),
               encoding='utf-8').read()
    assert "url_for('er.er_page')" not in src
    assert "url_for('viewer.viewer_report', report_id=38)" in src

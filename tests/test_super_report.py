"""
tests/test_super_report.py — the Super Report's route (routes/super_report.py): its dates, the
ER-delayed count, the comparison window in the narrative, its caches and settings (review of
2026-11-20).
"""
from datetime import date, datetime, timedelta

import pytest
from sqlalchemy import text

from test_roles_access import hdr, people, sites  # noqa: F401

ADMIN = {'X-Test-Role': 'administrator'}
D1 = date(2026, 10, 5)


def sql(statement, **params):
    from db import db
    db.session.execute(text(statement), params)
    db.session.commit()


def device(ae, modality, site):
    sql("""INSERT INTO aetitle_modality_map (aetitle, modality, site_id)
           SELECT :ae, :m, id FROM sites WHERE code = :s""", ae=ae, m=modality, s=site)


_uid = iter(range(70_000, 90_000))


def study(day, ae, modality, patient_class='O', tat_min=10):
    uid = next(_uid)
    arrived = datetime.combine(day, datetime.min.time()) + timedelta(hours=8)
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, storing_ae, study_date, study_modality,
                                         patient_class, insert_time, rep_study_last_composed_ts, study_has_report)
           VALUES (:u, :u, :ae, :d, :m, :pc, :t, :c, TRUE)""",
        u=uid, ae=ae, d=day, m=modality, pc=patient_class, t=arrived, c=arrived + timedelta(minutes=tat_min))
    return uid


def site_id(code):
    from db import db
    return db.session.execute(text("SELECT id FROM sites WHERE code = :c"), {'c': code}).scalar()


# ── 1.3 dates ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('query', [
    'start=banana&end=2026-10-11',
    'start=2026-10-05&end=2026-13-40',
    'start=2026-01-10&end=2026-01-01',                                  # end before start
    'start=2026-10-05&end=2026-10-11&cmp_start=2026-09-30&cmp_end=2026-09-01',
    'start=2026-10-05&end=2026-10-11&cmp_start=nope&cmp_end=2026-09-30',
])
def test_a_date_that_does_not_make_sense_is_refused(client, query):
    r = client.get(f'/viewer/super-report?{query}', headers=ADMIN)
    assert r.status_code == 400 and r.get_json()['error']


# ── 1.5 the narrative names the comparison window ────────────────────────────

def test_the_narrative_names_the_comparison_window_not_the_current_one(client, app):
    with app.app_context():
        device('CTX1', 'CT', 'RH')
        for d in (D1, D1 + timedelta(days=1)):
            study(d, 'CTX1', 'CT')
        study(date(2026, 9, 10), 'CTX1', 'CT')
    r = client.get('/viewer/super-report?start=2026-10-05&end=2026-10-11'
                   '&cmp_start=2026-09-01&cmp_end=2026-09-30', headers=ADMIN).get_json()
    volume = next(s for s in r['narrative'] if s['title'] == 'Volume')['bullets'][0]
    assert volume.startswith('2 studies (+1)'), volume          # 2 against the comparison's 1
    assert (r['delta_days'], r['cmp_days']) == (7, 30)
    # the automatic window: the same length, ending the day before start
    r = client.get('/viewer/super-report?start=2026-10-05&end=2026-10-11', headers=ADMIN).get_json()
    assert (r['cmp_start'], r['cmp_end'], r['cmp_days']) == ('2026-09-28', '2026-10-04', 7)


# ── 1.2 ER-delayed counts only days with ER volume in the page's own selection ─

def test_er_delayed_counts_only_er_days_of_the_selected_site_and_modality(app):
    from routes.super_report import _collect_data
    with app.app_context():
        device('CTX1', 'CT', 'RH')
        device('MRX1', 'MR', 'RH')
        device('CTS1', 'CT', 'SJH')
        d1, d2, d3 = D1, D1 + timedelta(days=1), D1 + timedelta(days=2)
        study(d1, 'CTX1', 'CT', 'E')          # ER CT on RH: a day that counts
        study(d2, 'MRX1', 'MR', 'E')          # ER, but MR
        study(d3, 'CTS1', 'CT', 'E')          # ER, but SJH
        for d in (d1, d2, d3):                # each day: three quick non-ER CT on RH, one slow
            for _ in range(3):
                study(d, 'CTX1', 'CT', 'O', tat_min=10)
            study(d, 'CTX1', 'CT', 'O', tat_min=600)
        data = _collect_data(d1.isoformat(), d3.isoformat(), {'modality': ['CT']}, site_id('RH'))
        assert data['ae_ops']['er_delayed'] == 1        # the slow study of d1 only (was 3)
        assert data['tat']['er_reported_count'] == 1


def test_the_patient_class_lists_are_bound_parameters(app):
    """A class name with a quote in it is matched as data, not spliced into the SQL."""
    from routes.super_report import _collect_data
    with app.app_context():
        device('CTX1', 'CT', 'RH')
        sql("INSERT INTO settings (key, value) VALUES ('pc_emergency', 'E,O''R') "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value")
        study(D1, 'CTX1', 'CT', "O'R")
        study(D1, 'CTX1', 'CT', 'O')
        data = _collect_data(D1.isoformat(), D1.isoformat(), {}, site_id('RH'))
        assert data['tat']['er_reported_count'] == 1 and data['tat']['non_er_reported_count'] == 1
    import inspect
    from routes import super_report
    assert "replace(\"'\"" not in inspect.getsource(super_report) and 'chr(39)' not in inspect.getsource(super_report)


# ── block 2 ───────────────────────────────────────────────────────────────────

class Statements:
    """Every SQL statement the engine runs inside the block."""
    def __enter__(self):
        from sqlalchemy import event
        from db import db
        self.engine, self.seen = db.engine, []
        self._f = lambda conn, cursor, statement, *a: self.seen.append(statement)
        event.listen(self.engine, 'before_cursor_execute', self._f)
        return self

    def __exit__(self, *exc):
        from sqlalchemy import event
        event.remove(self.engine, 'before_cursor_execute', self._f)


def test_the_dead_filters_are_neither_read_nor_offered(client, app):
    """2.1: series modality / body part / protocol were read and never applied; age group was
    offered by nothing (the age filter is the min / max range)."""
    from routes import super_report
    with app.test_request_context('/viewer/super-report?series_modality=CT&age_group=0-18&modality=MR'):
        f = super_report._request_filters()
    assert 'series_modality' not in f and 'age_group' not in f and f['modality'] == ['MR']
    lists = client.get('/viewer/super-report/filters', headers=ADMIN).get_json()
    assert not {'series_modality', 'body_part_series', 'protocol_name', 'age_group'} & set(lists)


def test_migration_0180_takes_the_dead_filters_out_of_the_presets(app):
    import os
    from db import db
    with app.app_context():
        uid = db.session.execute(text("""INSERT INTO users (username, email, password_hash, role, status)
                                         VALUES ('sr_preset', 'sr@x.test', 'x', 'user', 'active') RETURNING id""")).scalar()
        db.session.commit()
        sql("""INSERT INTO saved_reports (name, owner_user_id, base_report_id, filter_json, updated_at)
               VALUES ('old', :u, NULL, CAST(:f AS jsonb), '2026-01-01 10:00')""", u=uid,
            f='{"modality": ["CT"], "series_modality": ["MR"], "protocol_name": "X", "age_group": ["0-18"]}')
        path = os.path.join(os.path.dirname(__file__), '..', 'migrations', '0180_super_report_presets_dead_filters.sql')
        sql(open(path, encoding='utf-8').read())
        row = db.session.execute(text("SELECT filter_json, updated_at FROM saved_reports WHERE name = 'old'")).mappings().one()
        assert row['filter_json'] == {'modality': ['CT']}
        assert row['updated_at'].replace(tzinfo=None) == datetime(2026, 1, 1, 10, 0)   # order kept
        sql("DELETE FROM saved_reports WHERE owner_user_id = :u", u=uid)
        sql("DELETE FROM users WHERE id = :u", u=uid)


def test_a_hidden_block_skips_its_slow_queries(app, capsys):
    """Item 43: only the sections the blocks shown need are computed (utils/super_report_blocks);
    the radiologist tables, lead time, utilization, CRN and wet reads run for their block only."""
    from routes.super_report import _collect_data
    from utils import super_report_blocks as sr_blocks
    with app.app_context():
        with Statements() as full:
            a = _collect_data('2026-03-01', '2026-03-07', {}, site_id('RH'))
        with Statements() as light:
            b = _collect_data('2026-04-01', '2026-04-07', {}, site_id('RH'),
                              sections=sr_blocks.sections(['summary', 'volume']))
    assert b['crn'] == {} and b['resident_wetreads'] is None and b['lead_time'] is None
    assert b['utilization'] == {'available': False} and 'kpis' in b and 'volume' in b
    assert a['resident_wetreads'] is not None and 'total_notifications' in a['crn']
    assert len(light.seen) < len(full.seen)
    assert sr_blocks.sections(['radiologists']) == {'rad_matrix', 'tat'}
    assert sr_blocks.clean(['nope', 'tat', 'tat']) == ['tat'] and sr_blocks.clean([]) == list(sr_blocks.KEYS)
    with capsys.disabled():
        print(f"\n  statements: every block {len(full.seen)}, summary + volume only {len(light.seen)}")


def test_the_studies_are_read_once_per_period(app):
    """11 Dec 2026 (a year took 127 s): the view, joins and filters are worked out once, into a
    temporary table every figure reads (the wet reads keep their own read of the view, here
    skipped: no PACS audit copy). The figures stay those of the view: two CT studies on RH, the
    SJH one and the SR left out."""
    from routes.super_report import _collect_data
    from utils import super_report_blocks as sr_blocks
    with app.app_context():
        device('CTX1', 'CT', 'RH')
        device('CTS1', 'CT', 'SJH')
        device('SRX1', 'SR', 'RH')
        study(D1, 'CTX1', 'CT')
        study(D1, 'CTX1', 'CT', 'E', tat_min=30)
        study(D1, 'CTS1', 'CT')
        study(D1, 'SRX1', 'SR')
        for keys in (['summary', 'volume', 'tat', 'radiologists'], None):
            with Statements() as s:
                data = _collect_data(D1.isoformat(), D1.isoformat(), {}, site_id('RH'),
                                     sections=sr_blocks.sections(keys))
            assert sum('etl_didb_studies s ' in q for q in s.seen) == 1, keys
            assert data['kpis']['total_studies'] == 2
            assert data['modality_series'] == [{'modality': 'CT', 'cnt': 2}]
            assert (data['tat']['reported_count'], data['tat']['er_reported_count']) == (2, 1)
            assert data['tat']['median_tat_min'] == 20.0
        # dropped once read: nothing is left on the connection
        from db import db
        assert db.session.execute(text("SELECT to_regclass('pg_temp.sr_studies')")).scalar() is None


def test_the_comparison_period_gets_the_same_sections_and_the_page_sends_its_blocks(client, monkeypatch):
    """Item 42: the analysis compares every figure, so both periods are computed alike."""
    from routes import super_report
    seen = []
    real = super_report._collect_data
    monkeypatch.setattr(super_report, '_collect_data',
                        lambda *a, **k: seen.append(k.get('sections')) or real(*a, **k))
    r = client.get('/viewer/super-report?start=2026-06-01&end=2026-06-07&blocks=tat&blocks=volume',
                   headers=ADMIN).get_json()
    assert seen == [{'tat'}, {'tat'}] and r['blocks'] == ['tat', 'volume']
    assert {s['title'] for s in r['narrative']} <= {'In three lines', 'Volume', 'Reporting', 'To act on this week'}


def test_the_orders_site_probe_runs_once_per_process_and_database(app):
    """2.3: a yes is kept; a no is asked again (the ETL may fill the column later)."""
    from routes import super_report
    probe = 'FROM etl_orders WHERE site_id IS NOT NULL'
    with app.app_context():
        super_report._ORDERS_SITE_KNOWN.clear()
        with Statements() as s:
            assert super_report._orders_have_site() is False
            assert super_report._orders_have_site() is False
        assert sum(probe in q for q in s.seen) == 2
        sql("INSERT INTO etl_orders (order_dbid, site_id) VALUES (991, :s)", s=site_id('RH'))
        with Statements() as s:
            for _ in range(3):
                assert super_report._orders_have_site() is True
        assert sum(probe in q for q in s.seen) == 1
        super_report._ORDERS_SITE_KNOWN.clear()


def test_the_same_choices_in_another_order_hit_the_same_cache_entry(client, app, monkeypatch):
    """2.5: [CT, MR] and [MR, CT] are one report."""
    from routes import super_report
    calls = []
    real = super_report._collect_data
    monkeypatch.setattr(super_report, '_collect_data', lambda *a, **k: calls.append(a) or real(*a, **k))
    base = '/viewer/super-report?start=2026-05-04&end=2026-05-10'
    client.get(base + '&modality=CT&modality=MR', headers=ADMIN)
    assert len(calls) == 2                                   # current and comparison period
    client.get(base + '&modality=MR&modality=CT', headers=ADMIN)
    assert len(calls) == 2                                   # served from the cache




def _page_js():
    import os
    return open(os.path.join(os.path.dirname(__file__), '..', 'static', 'js', 'super_report.js'), encoding='utf-8').read()


def test_the_filter_banner_and_the_cards_escape_what_they_show():
    """2.4: chip values come from the database."""
    js = _page_js()
    assert 'title="${c.label}' not in js and '${c.label}: ${c.value}</span>' not in js
    assert 'title="${k.cur||' not in js


# ── block 3 ───────────────────────────────────────────────────────────────────

def test_the_page_script_is_a_static_file_loaded_deferred(client):
    """3.1 / 3.2: no inline page script left, no Jinja inside the moved one, dead window._fd gone."""
    html = client.get('/viewer/super-report-page', headers=ADMIN).get_data(as_text=True)
    assert 'js/super_report.js" defer></script>' in html
    assert 'function runSuperReport' not in html
    js = _page_js()
    assert 'function runSuperReport' in js and '{{' not in js and '{%' not in js
    assert 'window._fd' not in js and 'function setPicked' in js        # setPicked loads presets


def test_the_narrative_writes_numbers_as_the_cards_do():
    """4.1: Python's _fmt / _pct / _fp and the page's fmt / pct give the same text (the page's
    side is checked in a browser: '—' for none, en-US separators, an exact half to even)."""
    from routes.super_report import _fp
    from utils.stats import _fmt, _pct
    assert _fp(_pct(109, 80)) == '+36.2%'          # 36.25 exactly: to even, as pct() does now
    assert _fp(_pct(105, 100)) == '+5%' and _fp(_pct(90, 100)) == '-10%'
    assert _fp(0.0) == '+0%' and _fp(-0.0) == '+0%' and _fp(-12.5) == '-12.5%' and _fp(None) is None
    assert _fmt(None) == '—' and _fmt(0) == '0' and _fmt(-1234) == '-1,234' and _fmt(1234.9) == '1,234'
    js = _page_js()
    assert "toLocaleString('en-US')" in js and 'toLocaleString()' not in js


def test_the_page_buttons_and_muted_text_use_css():
    """4.3: hover and keyboard focus in CSS, not onmouseover; muted text readable on the dark page."""
    import os
    page = open(os.path.join(os.path.dirname(__file__), '..', 'templates', 'super_report.html'), encoding='utf-8').read()
    assert 'onmouseover' not in page and 'onmouseout' not in page
    assert '.sr-export-btn:hover, .sr-export-btn:focus-visible' in page
    import re
    assert not re.search(r'style="[^"]*color:\s*#475569', page) and '#475569' not in _page_js()
    assert page.count('data-explain=') == page.count('role="button" tabindex="0"')   # icons take focus


def test_the_super_report_reads_the_utilization_through_the_report_34_wrapper():
    """3.3"""
    import inspect
    from routes import super_report
    src = inspect.getsource(super_report._get_utilization_summary)
    assert 'utilization_data(start, end)' in src and 'get_device_utilization_data' not in src.split('"""')[-1]


# ── patient schedule lead time (operator, 2026-11-21: "add patient lead time to super report") ─

LT = 87000


def lead_order(n, booked, appointment, modality='CT', status='CM'):
    sql("""INSERT INTO etl_orders (order_dbid, order_control, order_status, modality, scheduled_datetime,
                                   order_created_at, accession_number, proc_id, proc_text)
           VALUES (:k, 'SAP_PROD', :s, :m, :a, :b, :acc, 'P1', 'Procedure one')""",
        k=LT + n, s=status, m=modality, a=appointment, b=booked, acc=f'ACC{LT + n}')


def test_the_lead_time_card_has_report_40s_figures_for_both_periods(client, app):
    """Report 40's definitions (utils/schedule_lead_time.py) on the Super Report's period, the
    comparison's headline beside them, the narrative's section and comparison line; of the
    page's filters only Modality applies."""
    with app.app_context():
        lead_order(1, datetime(2026, 11, 2, 9), datetime(2026, 11, 2, 14))                  # same day
        lead_order(2, datetime(2026, 10, 23, 9), datetime(2026, 11, 3, 9), 'MR')            # 11 days
        lead_order(3, datetime(2026, 10, 29, 9), datetime(2026, 11, 4, 9), status='CA')     # 6 days, cancelled
        lead_order(4, datetime(2026, 10, 18, 9), datetime(2026, 10, 28, 9))                 # comparison: 10 days
    q = '/viewer/super-report?start=2026-11-02&end=2026-11-08&cmp_start=2026-10-26&cmp_end=2026-11-01'
    r = client.get(q, headers=ADMIN).get_json()
    lt, plt = r['current']['lead_time'], r['previous']['lead_time']
    assert lt['kpi']['exams'] == 3 and lt['kpi']['median_days'] == 6
    assert lt['kpi']['same_day_pct'] == 33.3 and lt['kpi']['cancelled_pct'] == 33.3
    assert {row['value']: row['exams'] for row in lt['by_modality']} == {'CT': 2, 'MR': 1}
    assert sum(b['exams'] for b in lt['buckets']) == 3 and lt['modality_filter'] is False
    assert (plt['kpi']['exams'], plt['kpi']['median_days']) == (1, 10) and 'by_modality' in plt   # full (item 42)
    section = next(s for s in r['narrative'] if s['title'] == 'Scheduling')['bullets']
    assert section[0].startswith('3 RIS appointments (+2)'), section
    assert 'Median lead time 6 days, from 10.' in section
    r = client.get(q + '&modality=MR', headers=ADMIN).get_json()
    assert r['current']['lead_time']['kpi']['exams'] == 1 and r['current']['lead_time']['modality_filter']


def test_the_lead_time_never_takes_the_page_down(app, monkeypatch):
    from routes import super_report
    from utils import schedule_lead_time
    monkeypatch.setattr(schedule_lead_time, 'build', lambda *a, **k: 1 / 0)
    with app.app_context():
        data = super_report._collect_data('2026-11-02', '2026-11-08', {}, site_id('RH'))
    assert data['lead_time'] is None and 'kpis' in data


def test_the_lead_time_card_on_the_page(client):
    import os
    page = client.get('/viewer/super-report-page', headers=ADMIN).get_data(as_text=True)
    assert 'id="super-leadtime-card"' in page and 'Patient Schedule Lead Time' in page
    assert 'href="/viewer/40"' in page                              # the administrator may open Report 40
    explain = open(os.path.join(os.path.dirname(__file__), '..', 'static', 'js', 'chart-explanations.js'), encoding='utf-8').read()
    for key in ('sr-leadtime', 'sr-leadtime-buckets', 'sr-leadtime-table'):
        assert f'data-explain="{key}"' in page and f"'{key}': {{" in explain, key
    assert 'srLeadTime(cur.lead_time, prev.lead_time, d)' in _page_js()


# ── the blocks shown (item 43, migration 0183) ────────────────────────────────

def test_the_page_tags_every_block_and_offers_the_choice(client):
    import re
    from utils import super_report_blocks as sr_blocks
    html = client.get('/viewer/super-report-page', headers=ADMIN).get_data(as_text=True)
    keys = re.findall(r'data-block="(\w+)"', html)
    assert sorted(set(keys)) == sorted(set(sr_blocks.KEYS) - {'sites'})   # sites: accounts with 2 sites
    assert len(keys) == len(set(keys))
    assert 'id="sr-blocks"' in html and 'id="sr-blocks-dialog"' in html and 'data-explain="sr-blocks"' in html
    js = _page_js()
    assert "srBlocksShown().forEach(k => p.append('blocks', k))" in js and 'blocks:     srBlocksShown()' in js
    assert 'function srApplyBlocks' in js and 'srLoadLayout();' in js


def test_a_layout_is_saved_for_me_and_for_everyone_by_the_settings_capability(client, app, people, sites):  # noqa: F811
    from db import db
    url = '/viewer/super-report/layout'
    # a User with the Super Report ticked (a page tick since 2026-12-18, migration 0200)
    uid = people('sr_layout', 'user')
    with app.app_context():
        db.session.execute(text("""INSERT INTO user_page_permissions (user_id, site_id, page_key, is_enabled)
                                   VALUES (:u, :s, 'super_report', TRUE)"""), {'u': uid, 's': sites['RH']})
        db.session.commit()
    try:
        first = client.get(url, headers=ADMIN).get_json()
        assert first['mine'] is None and first['everyone'] is None and first['can_everyone'] is True
        assert [b['key'] for b in first['blocks']][:3] == ['briefing', 'conflicts', 'summary']

        r = client.post(url, headers=ADMIN, json={'scope': 'me', 'blocks': ['tat', 'nope', 'summary', 'tat']})
        assert r.get_json() == {'success': True, 'scope': 'me', 'blocks': ['tat', 'summary']}
        assert client.get(url, headers=ADMIN).get_json()['mine'] == ['tat', 'summary']

        assert client.post(url, headers=ADMIN, json={'scope': 'me', 'blocks': ['nope']}).status_code == 400
        assert client.get(url, headers={'X-Test-Role': 'user'}).status_code == 403   # no tick
        user = hdr(uid)
        assert client.post(url, headers=user, json={'scope': 'everyone', 'blocks': ['tat']}).status_code == 403
        assert client.post(url, headers=ADMIN, json={'scope': 'everyone', 'blocks': ['volume']}).status_code == 200
        assert client.get(url, headers=user).get_json()['everyone'] == ['volume']

        assert client.delete(url + '?scope=me', headers=ADMIN).get_json()['success']
        assert client.get(url, headers=ADMIN).get_json()['mine'] is None
    finally:
        with app.app_context():
            with db.engine.begin() as c:
                c.execute(text("DELETE FROM super_report_layouts"))


# ── critical results turnaround (Report 36's tab, 2026-12-13) ────────────────

def critical_study(day, labels, critical, final_h, location='ICU'):
    """A study at 08:00 whose report, composed final_h later, the NLP analysed."""
    uid = next(_uid)
    arrived = datetime.combine(day, datetime.min.time()) + timedelta(hours=8)
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, accession_number, storing_ae, study_date,
                                         study_modality, patient_class, patient_location, insert_time,
                                         rep_study_last_composed_ts, study_has_report)
           VALUES (:u, :u, :a, 'CTX1', :d, 'CT', 'I', :l, :t, :c, TRUE)""",
        u=uid, a=f'SRC{uid}', d=day, l=location, t=arrived, c=arrived + timedelta(hours=final_h))
    sql("INSERT INTO hl7_oru_reports (id, accession_number, report_text) VALUES (:u, :a, 'x')", u=uid, a=f'SRC{uid}')
    sql("""INSERT INTO hl7_oru_analysis (report_id, affirmed_labels, is_critical, nlp_version)
           VALUES (:u, :l, :c, 'medspacy-v6')""", u=uid, l=labels, c=critical)


def test_the_critical_results_turnaround_for_both_periods(client, app):
    """Report 36's "Critical results" tab on the page's studies, ER included (the Super Report is
    the whole department), both periods, read from the studies read once; the analysis and the
    email's figures follow; a hidden block is not computed."""
    from routes.super_report import _collect_data
    from utils import super_report_email
    with app.app_context():
        device('CTX1', 'CT', 'RH')
        critical_study(D1, ['Pneumothorax'], True, 1)
        critical_study(D1, ['Pneumothorax', 'Fracture'], True, 3)
        critical_study(D1, ['Pneumothorax'], True, 0.5, location='ER')
        critical_study(D1, [], False, 5)
        critical_study(D1 - timedelta(days=7), ['Pneumothorax'], True, 4)        # the comparison week
        with Statements() as s:
            data = _collect_data(D1.isoformat(), D1.isoformat(), {}, site_id('RH'), sections={'critical_tat'})
        assert sum('etl_didb_studies s ' in q for q in s.seen) == 1               # the studies read once
        assert data['critical_tat']['critical'] == 3
        assert _collect_data(D1.isoformat(), D1.isoformat(), {}, site_id('RH'), sections={'tat'})['critical_tat'] is None

    q = '/viewer/super-report?start=2026-10-05&end=2026-10-11&cmp_start=2026-09-28&cmp_end=2026-10-04&blocks=critical_tat'
    r = client.get(q, headers=ADMIN).get_json()
    c, pc = r['current']['critical_tat'], r['previous']['critical_tat']
    assert (c['reported'], c['critical'], pc['critical']) == (4, 3, 1)
    assert c['overall']['critical']['first']['median'] == 1.0                 # 0.5, 1 and 3 h
    assert c['overall']['other']['final']['median'] == 5.0
    assert [(x['label'], x['n']) for x in c['by_label']] == [('Pneumothorax', 3), ('Fracture', 1)]
    section = next(s for s in r['narrative'] if s['title'] == 'Critical results turnaround')['bullets']
    assert section[0].startswith('3 studies (+2) with a finding ticked critical'), section
    figures = super_report_email.key_figures({'cur': r['current'], 'prev': r['previous'], 'blocks': ['critical_tat']})
    assert ('Critical studies', '3', '1', '+2') in figures
    assert ('Critical, first result median', '60 min', '4.0 h', '') in figures

    page = client.get('/viewer/super-report-page', headers=ADMIN).get_data(as_text=True)
    assert 'data-block="critical_tat"' in page and 'data-explain="sr-critical-tat"' in page
    assert 'srCriticalTat(cur.critical_tat, prev.critical_tat)' in _page_js()


def test_the_findings_in_reports_for_both_periods(client, app, monkeypatch):
    """How many studies had each finding the NLP affirmed, both periods, read from the studies read
    once; a study counts once under each finding; the analysis and the email's sheet follow; a
    failing block (here the critical turnaround) leaves the studies for the next one."""
    import io

    import openpyxl

    from db import db
    from routes.super_report import _collect_data
    from utils import critical_tat, super_report_email
    with app.app_context():
        device('CTX1', 'CT', 'RH')
        for labels in (['Pneumothorax'], ['Pneumothorax', 'Fracture'], ['Fracture'], ['Fracture'], []):
            critical_study(D1, labels, bool(labels), 1)
        critical_study(D1 - timedelta(days=7), ['Fracture'], True, 1)              # the comparison week

        def broken(*a, **k):
            db.session.execute(text('SELECT 1/0'))
        monkeypatch.setattr(critical_tat, 'build', broken)
        with Statements() as s:
            data = _collect_data(D1.isoformat(), D1.isoformat(), {}, site_id('RH'),
                                 sections={'critical_tat', 'findings'})
        assert sum('etl_didb_studies s ' in q for q in s.seen) == 1               # the studies read once
        assert data['critical_tat'] is None and data['findings']['reported'] == 5
        monkeypatch.undo()
        assert _collect_data(D1.isoformat(), D1.isoformat(), {}, site_id('RH'), sections={'tat'})['findings'] is None

    q = '/viewer/super-report?start=2026-10-05&end=2026-10-11&cmp_start=2026-09-28&cmp_end=2026-10-04&blocks=findings'
    r = client.get(q, headers=ADMIN).get_json()
    f, pf = r['current']['findings'], r['previous']['findings']
    assert [(x['label'], x['n'], x['pct']) for x in f['labels']] == [('Fracture', 3, 60.0), ('Pneumothorax', 2, 40.0)]
    assert next(x for x in f['labels'] if x['label'] == 'Pneumothorax')['critical'] is True
    assert (pf['reported'], pf['labels'][0]['n']) == (1, 1)
    section = next(s for s in r['narrative'] if s['title'] == 'Findings in reports')['bullets']
    assert section[0].startswith('5 studies (+4) with a report read by the NLP'), section
    assert section[1] == 'Most often: Fracture 3 (60.0 %), Pneumothorax 2 (40.0 %).'
    assert not any('Findings' in a or 'finding' in a for a in
                   next((s['bullets'] for s in r['narrative'] if s['title'] == 'To act on this week'), []))

    book = openpyxl.load_workbook(io.BytesIO(super_report_email.workbook({
        'cur': r['current'], 'prev': r['previous'], 'blocks': ['findings'], 'narrative': r['narrative'],
        'name': 'Weekly', 'brand': {'alt': 'RH'}, 'start': date(2026, 10, 5), 'end': date(2026, 10, 11),
        'cmp_start': date(2026, 9, 28), 'cmp_end': date(2026, 10, 4)})))
    rows = list(book['Findings'].iter_rows(min_row=4, values_only=True))
    assert rows[0][:4] == ('Fracture', 3, 60, 1)

    page = client.get('/viewer/super-report-page', headers=ADMIN).get_data(as_text=True)
    assert 'data-block="findings"' in page and 'data-explain="sr-findings"' in page
    assert 'srFindings(cur.findings, prev.findings)' in _page_js()

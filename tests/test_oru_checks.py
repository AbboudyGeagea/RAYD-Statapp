"""
tests/test_oru_checks.py
────────────────────────────────────────────────────────────────
Migration 0193 (2026-12-13): "Check the Findings" on the ORU page, a radiologist's sample check of
the NLP's findings (utils/oru_checks.py). Pinned here: every finding the NLP stored is listed,
critical ones first, with its checks and the share right; a report to check is one labelled with
the finding that nobody checked for it, never one skipped this time; a verdict is stored once per
report and finding (a second replaces the first, and says who), a wrong one with its reason; a
check never changes what the NLP found; whoever may not open the ORU page may do none of it.
"""
import os
from datetime import datetime

import pytest
from sqlalchemy import text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUPER = {'X-Test-Role': 'superuser', 'X-Test-Uid': '7001'}


def sql(app, statement, **params):
    from db import db
    with app.app_context():
        res = db.session.execute(text(statement), params)
        out = res.fetchall() if res.returns_rows else None
        db.session.commit()
        return out


@pytest.fixture(autouse=True)
def fresh_vocabulary_cache():
    from routes import oru_analytics
    oru_analytics._invalidate_diagnoses_cache()
    yield
    oru_analytics._invalidate_diagnoses_cache()


@pytest.fixture
def reports(app):
    rows = ((1, ['Pneumothorax'], 'Small left pneumothorax.'),
            (2, ['Pneumothorax', 'Tendon / Ligament Rupture'], 'Pneumothorax. Rupture of the ACL.'),
            (3, ['Pneumothorax'], 'No pneumothorax.'),
            (4, ['Tendon / Ligament Rupture'], 'Complete rupture of the ACL.'),
            (5, [], 'Normal study.'))
    for rid, labels, body in rows:
        sql(app, """INSERT INTO hl7_oru_reports (id, accession_number, report_text, impression_text, result_datetime)
                    VALUES (:i, :a, :t, :t, :d)""", i=rid, a=f'ACC{rid}', t=body, d=datetime(2026, 12, 1, 9))
        sql(app, """INSERT INTO hl7_oru_analysis (report_id, affirmed_labels, is_critical, nlp_version)
                    VALUES (:i, :l, :c, 'medspacy-v6')""", i=rid, l=labels, c='Pneumothorax' in labels)


def check(client, rid, label, verdict, reason=None, headers=SUPER):
    return client.post('/oru/checks', headers=headers,
                       json={'report_id': rid, 'label': label, 'verdict': verdict, 'reason': reason})


def test_every_finding_is_listed_critical_first_with_its_checks(client, reports):
    d = client.get('/oru/checks', headers=SUPER).get_json()
    assert d['target'] == 50
    assert [(r['label'], r['reports'], r['critical'], r['checked'], r['precision']) for r in d['labels']] == [
        ('Pneumothorax', 3, True, 0, None), ('Tendon / Ligament Rupture', 2, False, 0, None)]

    assert check(client, 1, 'Pneumothorax', 'right').status_code == 200
    assert check(client, 2, 'Pneumothorax', 'unsure').status_code == 200
    assert check(client, 3, 'Pneumothorax', 'wrong', 'negated').status_code == 200
    p = client.get('/oru/checks', headers=SUPER).get_json()['labels'][0]
    assert (p['right'], p['wrong'], p['unsure'], p['checked'], p['people']) == (1, 1, 1, 3, 1)
    assert p['precision'] == 50.0                     # "not sure" is left out
    assert p['reasons'] == {'negated': 1}


def test_a_report_to_check_is_labelled_unchecked_and_not_skipped(client, reports):
    seen = set()
    for _ in range(20):
        r = client.get('/oru/checks/next?label=Pneumothorax', headers=SUPER).get_json()['report']
        seen.add(r['report_id'])
        assert 'Pneumothorax' in r['labels'] and r['accession'] == f"ACC{r['report_id']}"
        assert 'pneumothorax' in r['phrases']                       # what the page marks in the text
    assert seen <= {1, 2, 3}
    r = client.get('/oru/checks/next?label=Pneumothorax&skip=1,2', headers=SUPER).get_json()['report']
    assert r['report_id'] == 3
    check(client, 3, 'Pneumothorax', 'right')
    assert client.get('/oru/checks/next?label=Pneumothorax&skip=1,2', headers=SUPER).get_json()['report'] is None
    # checked for one finding, still to check for the other
    check(client, 2, 'Pneumothorax', 'right')
    assert client.get('/oru/checks/next?label=Tendon / Ligament Rupture&skip=4',
                      headers=SUPER).get_json()['report']['report_id'] == 2
    assert client.get('/oru/checks/next', headers=SUPER).status_code == 400


def test_a_verdict_is_stored_once_and_never_changes_the_nlp(client, app, reports):
    assert check(client, 4, 'Tendon / Ligament Rupture', 'wrong', 'history').status_code == 200
    assert check(client, 4, 'Tendon / Ligament Rupture', 'right',
                 headers={'X-Test-Role': 'superuser', 'X-Test-Uid': '7002'}).status_code == 200
    assert sql(app, "SELECT report_id, label, verdict, reason, nlp_version, checked_by FROM oru_label_checks") == [
        (4, 'Tendon / Ligament Rupture', 'right', None, 'medspacy-v6', 7002)]
    assert sql(app, "SELECT affirmed_labels FROM hl7_oru_analysis WHERE report_id = 4") == [(['Tendon / Ligament Rupture'],)]

    assert check(client, 4, 'Tendon / Ligament Rupture', 'maybe').status_code == 400
    assert check(client, 4, 'Tendon / Ligament Rupture', 'right', 'negated').status_code == 400   # a reason only when wrong
    assert check(client, 4, 'Tendon / Ligament Rupture', 'wrong', 'because').status_code == 400
    assert check(client, 5, 'Pneumothorax', 'right').status_code == 404       # the NLP did not find it there
    assert check(client, 999, 'Pneumothorax', 'right').status_code == 404
    assert client.post('/oru/checks', headers=SUPER, json={'label': 'Pneumothorax'}).status_code == 400


def test_a_check_goes_with_its_report(app, client, reports):
    check(client, 1, 'Pneumothorax', 'right')
    sql(app, "DELETE FROM hl7_oru_analysis WHERE report_id = 1")
    sql(app, "DELETE FROM hl7_oru_reports WHERE id = 1")
    assert sql(app, "SELECT COUNT(*) FROM oru_label_checks") == [(0,)]


def test_only_who_may_open_the_oru_page(client, reports):
    user = {'X-Test-Role': 'user'}
    assert client.get('/oru/checks', headers=user).status_code == 403
    assert client.get('/oru/checks/next?label=Pneumothorax', headers=user).status_code == 403
    assert check(client, 1, 'Pneumothorax', 'right', headers=user).status_code == 403


def test_the_page_has_the_card_and_its_script(client):
    page = client.get('/oru/', headers=SUPER).get_data(as_text=True)
    assert 'id="checks-card"' in page and 'data-explain="oru-checks"' in page
    assert 'js/oru_checks.js' in page
    with open(os.path.join(ROOT, 'static', 'js', 'oru_checks.js'), encoding='utf-8') as f:
        js = f.read()
    assert "fetch('/oru/checks'" in js and "'/oru/checks/next?'" in js
    with open(os.path.join(ROOT, 'static', 'js', 'chart-explanations.js'), encoding='utf-8') as f:
        assert "'oru-checks':" in f.read()

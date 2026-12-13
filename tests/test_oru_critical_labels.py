"""
tests/test_oru_critical_labels.py
────────────────────────────────────────────────────────────────
Migration 0191 (2026-12-13): the ORU vocabulary's v5 phrases and its "critical" tick per label.
Until then every label that is not benign made a report critical (34.7 % of LAUMC's 353K
reports); the radiologists now untick the findings that are not critical results. Pinned here:
every label starts ticked (nothing changes until they act); the tick reaches the analysed
reports through the NLP worker without any NLP; the ORU page's critical findings log follows it,
and no longer lists a report for a built-in keyword ("fracture") its unticked label stands for;
only the settings capability may tick.
"""
import os
import sys
from datetime import datetime
from urllib.parse import urlparse

import pytest
from sqlalchemy import text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUPER = {'X-Test-Role': 'superuser'}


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
def worker(app, database_url, monkeypatch):
    u = urlparse(database_url)
    for k, v in (('POSTGRES_HOST', u.hostname), ('POSTGRES_PORT', str(u.port or 5432)),
                 ('POSTGRES_DB', u.path.lstrip('/')), ('POSTGRES_USER', u.username),
                 ('POSTGRES_PASSWORD', u.password or '')):
        monkeypatch.setenv(k, v)
    sys.path.insert(0, os.path.join(ROOT, 'nlp_worker'))
    try:
        import worker as w
    finally:
        sys.path.pop(0)
    monkeypatch.setattr(w, '_CRITICAL_LABELS', set())
    monkeypatch.setitem(w._APPLIED_CRITICAL, 'labels', None)
    return w


def reports(app, *rows):
    """(id, labels, text): a report received now, analysed with those labels and the old
    is_critical (any label)."""
    for rid, labels, body in rows:
        sql(app, """INSERT INTO hl7_oru_reports (id, accession_number, report_text, result_datetime)
                    VALUES (:i, :a, :t, :d)""", i=rid, a=f'ACC{rid}', t=body, d=datetime.now())
        sql(app, """INSERT INTO hl7_oru_analysis (report_id, affirmed_labels, is_critical, nlp_version)
                    VALUES (:i, :l, :c, 'medspacy-v5')""", i=rid, l=labels, c=bool(labels))


def tick(client, label, critical, headers=SUPER):
    return client.post('/oru/diagnosis-vocabulary/critical', headers=headers,
                       json={'canonical_label': label, 'is_critical': critical})


# Migration 0192 (v6): ruptures that are not emergencies start unticked.
V6_UNTICKED = {'Tendon / Ligament Rupture', 'Cyst Rupture', 'Implant Rupture', 'Rupture of Membranes'}


def test_v5_phrases_are_seeded_and_every_label_starts_critical(app):
    rows = dict((p, (l, b)) for p, l, b in sql(app, """
        SELECT phrase, canonical_label, is_benign FROM oru_diagnosis_vocabulary
        WHERE phrase IN ('mass effect', 'neck dissection', 'subcutaneous emphysema', 'body mass', 'rupture')"""))
    assert rows == {'mass effect': ('Mass Effect', False), 'neck dissection': ('Surgical Dissection', True),
                    'subcutaneous emphysema': ('Subcutaneous Emphysema', False),
                    'body mass': ('Body Measurement', True), 'rupture': ('Rupture', False)}
    unticked = {l for (l,) in sql(app, "SELECT DISTINCT canonical_label FROM oru_diagnosis_vocabulary "
                                       "WHERE NOT is_critical")}
    assert unticked == V6_UNTICKED                                   # every other label ticked


def test_v6_rupture_labels_every_pattern_has_its_label_and_only_vessels_stay_rupture(app, worker):
    labels = dict(sql(app, """SELECT canonical_label, bool_and(is_critical) FROM oru_diagnosis_vocabulary
                              WHERE active GROUP BY 1"""))
    for label, _ in worker._PATTERN_RULES:                           # else its patterns are off
        assert label in labels, label
    assert labels['Gynaecological / Renal Rupture'] is True          # the radiologists decide
    assert labels['Rupture'] is True
    assert all(labels[l] is False for l in V6_UNTICKED)
    assert sql(app, "SELECT canonical_label, is_benign FROM oru_diagnosis_vocabulary "
                    "WHERE phrase = 'nodes dissection'") == [('Surgical Dissection', True)]

    class Rule:                                                      # medspaCy's TargetRule, stubbed
        def __init__(self, literal, category, pattern=None):
            self.literal, self.pattern = literal, pattern
    diagnoses = [('rupture', 'Rupture'), ('tendon rupture', 'Tendon / Ligament Rupture'),
                 ('ligament rupture', 'Tendon / Ligament Rupture')]
    rules = worker._pattern_target_rules(Rule, diagnoses)
    assert rules and {r.literal for r in rules} == {'tendon rupture'}   # the label's first phrase;
    #                                         labels without an active phrase have no patterns


def test_only_the_settings_capability_ticks_and_a_label_is_ticked_as_a_whole(app, client):
    assert tick(client, 'Fracture', False, headers={'X-Test-Role': 'user'}).status_code == 403
    assert tick(client, 'Fracture', 'no').status_code == 400
    assert tick(client, 'Not A Finding', False).status_code == 404

    r = tick(client, 'Tumor / Mass', False)
    assert r.status_code == 200 and r.get_json()['phrases'] == 4     # tumor, tumour, tumeur, mass
    vocab = client.get('/oru/diagnosis-vocabulary', headers=SUPER).get_json()['vocabulary']
    assert {v['phrase'] for v in vocab if v['canonical_label'] == 'Tumor / Mass' and not v['is_critical']} \
        == {'tumor', 'tumour', 'tumeur', 'mass'}
    assert all(v['is_critical'] for v in vocab
               if v['canonical_label'] != 'Tumor / Mass' and v['canonical_label'] not in V6_UNTICKED)


def test_the_tick_reaches_analysed_reports_without_any_nlp(app, client, worker):
    reports(app, (1, ['Fracture'], ''), (2, ['Pneumothorax', 'Fracture'], ''), (3, [], ''))
    assert worker.run_critical() == 0                                # all ticked: as before
    assert 'Fracture' in worker._CRITICAL_LABELS and 'Surgical Dissection' not in worker._CRITICAL_LABELS

    tick(client, 'Fracture', False)
    assert worker.run_critical() == 1
    assert sql(app, "SELECT report_id, is_critical FROM hl7_oru_analysis ORDER BY report_id") \
        == [(1, False), (2, True), (3, False)]
    assert sql(app, "SELECT affirmed_labels FROM hl7_oru_analysis WHERE report_id = 1") == [(['Fracture'],)]
    assert worker.run_critical() == 0                                # applied once

    tick(client, 'Fracture', True)
    assert worker.run_critical() == 1
    assert sql(app, "SELECT is_critical FROM hl7_oru_analysis WHERE report_id = 1") == [(True,)]


def test_the_critical_findings_log_follows_the_tick(app, client):
    reports(app, (1, ['Fracture'], 'Displaced fracture of the radius.'),
                 (2, ['Pneumothorax'], 'Large right pneumothorax.'))

    def logged():
        r = client.get('/oru/data?days=30', headers=SUPER)
        assert r.status_code == 200
        return {row['accession_number'] for row in r.get_json()['critical_log']}

    assert logged() == {'ACC1', 'ACC2'}
    tick(client, 'Fracture', False)
    assert logged() == {'ACC2'}            # the built-in keyword "fracture" no longer lists it

    # a word an administrator added still does
    sql(app, "INSERT INTO settings (key, value) VALUES ('oru_crit:fracture', '1')")
    assert logged() == {'ACC1', 'ACC2'}

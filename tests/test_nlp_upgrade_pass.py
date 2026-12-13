"""
tests/test_nlp_upgrade_pass.py
────────────────────────────────────────────────────────────────
The NLP worker's pass that brings old hl7_oru_analysis rows to the current model
(nlp_worker/worker.py run_upgrade, 10 Dec 2026). On 10 Dec LAUMC had 329,473 rows from
medspacy-v1 next to 23,503 from v4. These pin down the pass: rows are analysed again IN
PLACE (no report ever leaves the critical findings log), each once, walking down the ids
from where it stopped; current rows are left alone; nothing is written while medspaCy is
down, so a rule-based result is never stamped with the medspaCy version. medspaCy is
stubbed: a report's words are its affirmed phrases.
"""
import os
import sys
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest
from sqlalchemy import text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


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
    monkeypatch.setattr(w, '_CHUNK', 7)
    monkeypatch.setattr(w, '_SCORE_PAUSE_SECONDS', 0)
    monkeypatch.setattr(w, '_NLP', object())                       # medspaCy "loaded"
    monkeypatch.setattr(w, 'DIAGNOSES', [('pneumothorax', 'Pneumothorax'), ('cyst', 'Cyst')])
    monkeypatch.setattr(w, '_BENIGN_LABELS', {'Cyst'})
    monkeypatch.setattr(w, '_CRITICAL_LABELS', {'Pneumothorax'})
    w.analysed = []

    def fake_batch(texts, strict=False):
        assert strict, "the upgrade pass must not fall back to the rule-based matcher"
        w.analysed.extend(texts)
        return [set(t.split()) for t in texts]
    monkeypatch.setattr(w, '_affirmed_phrases_batch', fake_batch)
    w._UPGRADE.update(below=None, done=False)
    yield w
    w._UPGRADE.update(below=None, done=False)


def sql(app, statement, **params):
    from db import db
    with app.app_context():
        res = db.session.execute(text(statement), params)
        out = res.fetchall() if res.returns_rows else None
        db.session.commit()
        return out


def old_rows(app, first, last, version='medspacy-v1'):
    """Reports first..last, each analysed by `version` with a wrong result; the even
    ones mention a pneumothorax, the odd ones a (benign) cyst."""
    sql(app, """INSERT INTO hl7_oru_reports (id, accession_number, report_text)
                SELECT g, 'A' || g,
                       CASE WHEN g % 2 = 0 THEN 'small pneumothorax' ELSE 'simple cyst' END
                FROM generate_series(:a, :b) g""", a=first, b=last)
    sql(app, """INSERT INTO hl7_oru_analysis (report_id, affirmed_labels, is_critical, nlp_version)
                SELECT g, '{Wrong}', FALSE, :v FROM generate_series(:a, :b) g""",
        a=first, b=last, v=version)


def test_old_rows_are_analysed_again_in_place_and_current_rows_left_alone(app, worker, monkeypatch):
    old_rows(app, 1, 20)
    old_rows(app, 21, 25, version=worker._NLP_MODEL_VERSION)      # already current
    monkeypatch.setattr(worker, '_UPGRADE_BUDGET_SECONDS', 3600)
    assert worker.run_upgrade() is False and worker._UPGRADE['done']

    rows = sql(app, """SELECT report_id, affirmed_labels, is_critical, nlp_version
                       FROM hl7_oru_analysis ORDER BY report_id""")
    assert len(rows) == 25                                         # updated, never deleted
    for report_id, labels, critical, version in rows[:20]:
        assert version == worker._NLP_MODEL_VERSION
        if report_id % 2 == 0:
            assert labels == ['Pneumothorax'] and critical
        else:
            assert labels == [] and not critical                  # benign label left out
    assert all(r[1] == ['Wrong'] for r in rows[20:])               # current rows untouched
    assert len(worker.analysed) == 20


def test_a_label_unticked_critical_is_kept_but_does_not_make_the_report_critical(app, worker, monkeypatch):
    old_rows(app, 1, 2)
    monkeypatch.setattr(worker, '_CRITICAL_LABELS', set())         # migration 0191: Pneumothorax unticked
    monkeypatch.setattr(worker, '_UPGRADE_BUDGET_SECONDS', 3600)
    worker.run_upgrade()
    assert sql(app, "SELECT affirmed_labels, is_critical FROM hl7_oru_analysis WHERE report_id = 2") \
        == [(['Pneumothorax'], False)]


def test_the_pass_resumes_below_where_it_stopped_and_reads_each_report_once(app, worker, monkeypatch):
    old_rows(app, 1, 30)
    clock = iter(range(0, 10 ** 6, 10))                            # every check of the time moves 10 s on
    monkeypatch.setattr(worker, 'time', SimpleNamespace(monotonic=lambda: next(clock), sleep=lambda s: None))
    monkeypatch.setattr(worker, '_UPGRADE_BUDGET_SECONDS', 15)
    assert worker.run_upgrade() is True                            # stopped on the budget, more to do
    done = sql(app, "SELECT COUNT(*) FROM hl7_oru_analysis WHERE nlp_version = :v",
               v=worker._NLP_MODEL_VERSION)[0][0]
    assert 0 < done < 30
    assert sql(app, "SELECT MIN(report_id) FROM hl7_oru_analysis WHERE nlp_version = :v",
               v=worker._NLP_MODEL_VERSION)[0][0] == worker._UPGRADE['below']
    while worker.run_upgrade():
        pass
    assert sql(app, "SELECT COUNT(*) FROM hl7_oru_analysis WHERE nlp_version = :v",
               v=worker._NLP_MODEL_VERSION)[0][0] == 30
    assert len(worker.analysed) == 30                              # each report once


def test_nothing_is_written_while_medspacy_is_down(app, worker, monkeypatch):
    old_rows(app, 1, 10)
    monkeypatch.setattr(worker, '_NLP', None)
    assert worker.run_upgrade() is False
    assert worker.analysed == []

    monkeypatch.setattr(worker, '_NLP', object())                  # loaded, but fails mid-pass

    def broken(texts, strict=False):
        raise RuntimeError("medspaCy failed")
    monkeypatch.setattr(worker, '_affirmed_phrases_batch', broken)
    with pytest.raises(RuntimeError):
        worker.run_upgrade()
    assert sql(app, "SELECT DISTINCT nlp_version FROM hl7_oru_analysis") == [('medspacy-v1',)]

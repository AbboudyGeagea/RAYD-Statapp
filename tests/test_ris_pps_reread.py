"""
tests/test_ris_pps_reread.py — the RIS steps copy re-reads recent steps (item 2B, 2026-12-07).

With the key watermark alone a step was copied once, the night after the exam, and its report
(attached when the radiologist reports), status and end time never reached RAYD. Every night now
re-reads the steps of the last REREAD_DAYS days, once back to CATCHUP_FROM, and updates the rows
already here; it never inserts one, so a step the site route moved to its hospital stays there.
"""
from datetime import date, datetime
from types import SimpleNamespace

import pytest
from sqlalchemy import text

KEYS = (930001, 930002, 930003, 930004)


@pytest.fixture(autouse=True)
def ctx(app):
    from db import db
    with app.app_context():
        clean()
        yield
        db.session.rollback()
        clean()


def sql(statement, **params):
    from db import db
    db.session.execute(text(statement), params)
    db.session.commit()


def scalar(statement, **params):
    from db import db
    out = db.session.execute(text(statement), params).scalar()
    db.session.commit()
    return out


def clean():
    sql("DELETE FROM std_pps WHERE pps_key BETWEEN 930001 AND 930004")
    sql("DELETE FROM settings WHERE key = 'ris_pps_catchup_done'")


def row(key, report_key=None, status_key=100):
    """A RIS PPS row as etl_ris_pps.py selects it (36 columns)."""
    r = [None] * 36
    r[0], r[9], r[13], r[15], r[17] = key, datetime(2026, 11, 10, 9), 'CTHD', report_key, status_key
    return tuple(r)


class Ris:
    def __init__(self, rows):
        self.rows, self.asked = rows, []

    def cursor(self):
        return self

    def execute(self, query, params=None):
        self.asked.append((query, dict(params or {})))
        self._left = list(self.rows)

    def fetchmany(self, n):
        out, self._left = self._left[:n], self._left[n:]
        return out

    def close(self):
        pass


def run(monkeypatch, rows):
    from db import db
    from ETL_JOBS import etl_ris_pps
    ris = Ris(rows)
    monkeypatch.setattr(etl_ris_pps, 'OracleConnector', SimpleNamespace(get_connection=lambda source: ris))
    etl_ris_pps.run_ris_pps_etl(db.engine, 'RIS', '2021-01-01')
    return ris


def test_a_step_already_copied_gets_its_report_and_status(monkeypatch):
    # 930001 copied the night after the exam, before the report; 930002 is the watermark
    sql("INSERT INTO std_pps (pps_key, status_key, study_db_uid) VALUES (930001, 100, NULL), (930002, 100, NULL)")
    if scalar("SELECT MAX(pps_key) FROM std_pps") != 930002:
        pytest.skip('another test left a higher step key')

    ris = run(monkeypatch, [row(930001, report_key=555, status_key=130),   # reported since
                            row(930003),                                   # moved to SJH: not back
                            row(930004)])                                   # new tonight

    query, params = ris.asked[0]
    assert 'p.PPS_KEY > :watermark OR p.START_DATETIME >= TO_DATE(:reread' in query
    assert params['watermark'] == 930002 and params['reread'] == '2026-07-01'   # the one-time catch-up
    assert scalar("SELECT report_key FROM std_pps WHERE pps_key = 930001") == 555
    assert scalar("SELECT status_key FROM std_pps WHERE pps_key = 930001") == 130
    assert scalar("SELECT COUNT(*) FROM std_pps WHERE pps_key = 930004") == 1
    assert scalar("SELECT value FROM settings WHERE key = 'ris_pps_catchup_done'") is not None


def test_a_step_below_the_watermark_that_is_not_here_is_not_inserted(monkeypatch):
    sql("INSERT INTO std_pps (pps_key) VALUES (930004)")
    if scalar("SELECT MAX(pps_key) FROM std_pps") != 930004:
        pytest.skip('another test left a higher step key')

    run(monkeypatch, [row(930003, report_key=7)])                          # the site route moved it

    assert scalar("SELECT COUNT(*) FROM std_pps WHERE pps_key = 930003") == 0


def test_a_step_moved_to_its_hospitals_database_is_updated_there(monkeypatch):
    from utils.site_db import site_engines
    engines = list(site_engines().values())
    assert engines, 'the test SJH database is set up by conftest'
    sjh = engines[0]
    sql("INSERT INTO std_pps (pps_key) VALUES (930004)")
    if scalar("SELECT MAX(pps_key) FROM std_pps") != 930004:
        pytest.skip('another test left a higher step key')
    with sjh.begin() as conn:
        conn.execute(text("DELETE FROM std_pps WHERE pps_key = 930003"))
        conn.execute(text("INSERT INTO std_pps (pps_key, status_key) VALUES (930003, 100)"))
    try:
        run(monkeypatch, [row(930003, report_key=8, status_key=130)])

        with sjh.connect() as conn:
            assert conn.execute(text("SELECT report_key, status_key FROM std_pps WHERE pps_key = 930003")
                                ).one() == (8, 130)
        assert scalar("SELECT COUNT(*) FROM std_pps WHERE pps_key = 930003") == 0     # not back on RH
    finally:
        with sjh.begin() as conn:
            conn.execute(text("DELETE FROM std_pps WHERE pps_key = 930003"))


def test_after_the_catchup_only_the_last_30_days_are_re_read():
    from db import db
    from ETL_JOBS.etl_ris_pps import reread_from
    with db.engine.connect() as conn:
        assert reread_from(conn, today=date(2026, 12, 7)) == date(2026, 7, 1)
    sql("INSERT INTO settings (key, value) VALUES ('ris_pps_catchup_done', '2026-12-08 05:00:00')")
    with db.engine.connect() as conn:
        assert reread_from(conn, today=date(2026, 12, 7)) == date(2026, 11, 7)

"""
tests/test_sticky_notes_etl.py
────────────────────────────────────────────────────────────────
The JCI urgent read measure needs note times and lock times in Postgres, copied by the
nightly ETL (migration 0143). Nothing else may keep reading the PACS server, so the lock
fields come along with the studies pull that already runs, and the note query is one
read a night.

Oracle is replaced by stand-ins that return rows in the order of each job's SELECT.
"""
import re
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from ETL_JOBS import etl_didb_studies, etl_sticky_notes

GO_LIVE = date(2018, 1, 1)
NIGHT = datetime(2026, 11, 6, 5, 0, 0)
TODAY = NIGHT.date()


class FakeOracle:
    def __init__(self, rows=()):
        self.rows, self.sql, self.params, self.pending = list(rows), None, None, []
        self.statements = []

    def cursor(self):
        return self

    def close(self):
        pass

    def execute(self, sql, params=None):
        self.sql, self.params = sql, params
        self.statements.append(sql)
        self.pending = list(self.rows)

    def fetchmany(self, size):
        batch, self.pending = self.pending[:size], self.pending[size:]
        return batch

    def fetchall(self):
        batch, self.pending = self.pending, []
        return batch


@pytest.fixture
def engine(app):
    from db import db
    with app.app_context():
        with db.engine.begin() as conn:
            conn.execute(text('DELETE FROM etl_sticky_notes'))
            conn.execute(text('DELETE FROM study_access_history'))
        yield db.engine
        with db.engine.begin() as conn:
            conn.execute(text('DELETE FROM etl_sticky_notes'))
            conn.execute(text('DELETE FROM study_access_history'))


def study(engine, uid, study_date=TODAY, locked=None, lock_time=None, login=None, access=None, composed=None):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_date, study_locked, study_lock_time,
                                          rep_last_accessed_by, last_accessed_time, rep_study_last_composed_ts)
            VALUES (:u, :u, :d, :l, :t, :b, :a, :c)
        """), {'u': uid, 'd': study_date, 'l': locked, 't': lock_time, 'b': login, 'a': access, 'c': composed})


def note_row(data_uid, study_uid, created=NIGHT, author='res.one@ad', deleted='N', data_len=40,
             attributes='113000', found=0, reported=0):
    """In the order of the note query's SELECT: the critical flags are Oracle's 1 / 0 / NULL."""
    return (data_uid, study_uid, author, created, author, created, deleted, data_len, attributes,
            found, reported)


def run_notes(engine, monkeypatch, rows):
    pacs = FakeOracle(rows)
    monkeypatch.setattr(etl_sticky_notes, 'OracleConnector',
                        SimpleNamespace(get_connection=lambda source: pacs))
    return pacs, etl_sticky_notes.run_sticky_notes_etl(engine, 'PROD_ORACLE', GO_LIVE)


def notes(engine):
    with engine.connect() as conn:
        return conn.execute(text(
            'SELECT data_db_uid, study_db_uid, user_name, delete_indication FROM etl_sticky_notes '
            'ORDER BY data_db_uid')).fetchall()


# ── the note copy ─────────────────────────────────────────────────────────────

def test_first_run_takes_every_note_since_go_live(engine, monkeypatch):
    study(engine, 100)
    pacs, total = run_notes(engine, monkeypatch, [note_row(1, 100), note_row(2, 100, author='res.two@ad')])

    assert total == 2
    assert [tuple(r) for r in notes(engine)] == [(1, 100, 'res.one@ad', 'N'), (2, 100, 'res.two@ad', 'N')]
    assert pacs.params == {'cutoff': '2018-01-01', 'critical_since': '2026-01-01'}


def test_later_runs_only_read_recent_notes(engine, monkeypatch):
    study(engine, 100)
    run_notes(engine, monkeypatch, [note_row(1, 100)])

    pacs, _total = run_notes(engine, monkeypatch, [])

    assert 'lookback' in pacs.params
    assert ':lookback' in pacs.sql


def test_note_text_and_display_name_are_never_read(engine, monkeypatch):
    study(engine, 100)
    pacs, _total = run_notes(engine, monkeypatch, [note_row(1, 100)])

    columns = pacs.sql.upper().split('FROM')[0]
    assert not re.search(r'\bD\.DATA\b', columns)
    assert 'DISPLAY_NAME' not in columns


def test_critical_notes_are_classified_in_oracle_and_stored_as_flags(engine, monkeypatch):
    """Migration 0195: CRITICAL and FOUND / REPORTED in the note's text, decided in Oracle (the
    text is never fetched); a PACS critical results message (another ATTRIBUTES) is copied too."""
    study(engine, 100)
    pacs, _total = run_notes(engine, monkeypatch, [
        note_row(1, 100),                                               # a sticky note
        note_row(2, 100, attributes=120000, found=1, reported=0),       # a critical message
        note_row(3, 100, found=0, reported=1),                          # a critical sticky note
        note_row(4, 100, created=datetime(2025, 12, 1), found=None, reported=None)])
    assert "INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'CRITICAL')" in pacs.sql
    assert "x.ATTRIBUTES = '113000'" in pacs.sql
    with engine.connect() as conn:
        got = conn.execute(text('SELECT data_db_uid, attributes, critical_found, critical_reported '
                                'FROM etl_sticky_notes ORDER BY data_db_uid')).fetchall()
        classified = conn.execute(text("SELECT value FROM settings WHERE key = 'critical_notes_classified'")).scalar()
    assert [tuple(r) for r in got] == [(1, '113000', False, False), (2, '120000', True, False),
                                       (3, '113000', False, True), (4, '113000', None, None)]
    assert classified == 'true'


def test_notes_copied_before_0195_are_read_again_once_from_2026(engine, monkeypatch):
    study(engine, 100)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM settings WHERE key = 'critical_notes_classified'"))
        conn.execute(text("""INSERT INTO etl_sticky_notes (data_db_uid, study_db_uid, user_name, date_created,
                                 delete_indication, data_len) VALUES (1, 100, 'res.one@ad', :t, 'N', 40)"""),
                     {'t': NIGHT})
    pacs, _total = run_notes(engine, monkeypatch, [note_row(1, 100, found=1)])
    assert pacs.params == {'cutoff': '2026-01-01', 'critical_since': '2026-01-01'}   # no lookback
    pacs, _total = run_notes(engine, monkeypatch, [])
    assert 'lookback' in pacs.params                                                 # then nightly


def test_the_pacs_critical_flag_of_2026_studies_is_filled_once(engine, monkeypatch):
    """Migration 0195: the studies already copied get their PACS critical flag once; the nightly
    copy reads it from then on."""
    study(engine, 100)
    study(engine, 101)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM settings WHERE key = 'critical_flags_filled'"))
    pacs = FakeOracle([(100, 'Y', NIGHT)])
    monkeypatch.setattr(etl_didb_studies, 'OracleConnector', SimpleNamespace(get_connection=lambda source: pacs))
    assert etl_didb_studies.fill_critical_flags(engine, 'PROD_ORACLE') == 1
    assert pacs.params == {'since': '2026-01-01'} and pacs.sql.lstrip().upper().startswith('SELECT')
    with engine.connect() as conn:
        got = conn.execute(text('SELECT study_db_uid, critical_results_status, critical_results_update_date '
                                'FROM etl_didb_studies WHERE study_db_uid IN (100, 101) ORDER BY 1')).fetchall()
    assert [tuple(r) for r in got] == [(100, 'Y', NIGHT), (101, None, None)]
    monkeypatch.setattr(etl_didb_studies, 'OracleConnector',
                        SimpleNamespace(get_connection=lambda source: pytest.fail('read PACS twice')))
    assert etl_didb_studies.fill_critical_flags(engine, 'PROD_ORACLE') == 0
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM etl_didb_studies WHERE study_db_uid IN (100, 101)"))


def test_a_later_deletion_in_pacs_reaches_the_row_already_copied(engine, monkeypatch):
    study(engine, 100)
    run_notes(engine, monkeypatch, [note_row(1, 100)])
    run_notes(engine, monkeypatch, [note_row(1, 100, deleted='Y', data_len=1)])

    assert notes(engine)[0].delete_indication == 'Y'


def test_notes_on_studies_rayd_does_not_hold_are_removed(engine, monkeypatch):
    # A device the studies ETL leaves out.
    study(engine, 100)
    run_notes(engine, monkeypatch, [note_row(1, 100), note_row(2, 999)])

    assert [r.data_db_uid for r in notes(engine)] == [1]


def test_every_statement_sent_to_pacs_is_a_select(engine, monkeypatch):
    study(engine, 100)
    pacs, _total = run_notes(engine, monkeypatch, [note_row(1, 100)])

    assert pacs.statements
    assert all(s.lstrip().upper().startswith('SELECT') for s in pacs.statements)


# ── the access history ────────────────────────────────────────────────────────

def history(engine):
    with engine.connect() as conn:
        return conn.execute(text(
            'SELECT study_db_uid, captured_at, study_locked FROM study_access_history '
            'ORDER BY captured_at, study_db_uid')).fetchall()


def test_each_night_keeps_a_copy_of_recent_studies(engine):
    study(engine, 100, locked='UNLOCKED', lock_time=NIGHT - timedelta(hours=8), login='res.one@ad')

    assert etl_sticky_notes.record_access_history(engine, NIGHT) == 1
    assert etl_sticky_notes.record_access_history(engine, NIGHT + timedelta(days=1)) == 1
    assert len(history(engine)) == 2


def test_running_twice_at_the_same_moment_adds_nothing(engine):
    study(engine, 100)
    etl_sticky_notes.record_access_history(engine, NIGHT)

    assert etl_sticky_notes.record_access_history(engine, NIGHT) == 0


def test_studies_older_than_the_nightly_window_are_not_copied(engine):
    study(engine, 100, study_date=TODAY - timedelta(days=30))

    assert etl_sticky_notes.record_access_history(engine, NIGHT) == 0


def test_history_of_a_study_rayd_no_longer_holds_is_removed(engine):
    # A study removed from Postgres, as a device exclusion does.
    study(engine, 100)
    study(engine, 200)
    etl_sticky_notes.record_access_history(engine, NIGHT)
    with engine.begin() as conn:
        conn.execute(text('DELETE FROM etl_didb_studies WHERE study_db_uid = 200'))

    etl_sticky_notes.record_access_history(engine, NIGHT + timedelta(days=1))

    assert {r.study_db_uid for r in history(engine)} == {100}


# ── the studies pull ──────────────────────────────────────────────────────────

def _select_columns(sql):
    """How many expressions the SELECT list has, ignoring commas inside brackets."""
    body = sql[sql.upper().index('SELECT') + 6:sql.upper().index('FROM MEDISTORE')]
    depth, count = 0, 1
    for ch in body:
        depth += ch == '('
        depth -= ch == ')'
        count += ch == ',' and depth == 0
    return count


def pacs_study_row(sql, locked, lock_time, login):
    """A row as long as the SELECT list, with the columns Postgres requires filled. A
    SELECT that left out the lock columns would misplace these values and fail the test."""
    row = [None] * _select_columns(sql)
    row[0], row[1], row[6] = 100, 100, TODAY            # study, patient, study date
    row[30], row[39], row[40] = 'false', 'false', 'false'   # the three required flags
    row[-5:] = [locked, lock_time, login, 'MSU7', None]     # ..., patient_location_full, original_storing_ae
    return tuple(row)


@pytest.mark.parametrize('join_fails', [False, True])
def test_the_studies_pull_stores_the_lock_fields(engine, monkeypatch, join_fails):
    from db import chunked_upsert

    class Pacs(FakeOracle):
        def execute(self, sql, params=None):
            if join_fails and 'didb_patients_view' in sql:
                raise RuntimeError('ORA-00942: table or view does not exist')
            self.rows = [pacs_study_row(sql, 'LOCKED', NIGHT, 'res.one@ad')]
            super().execute(sql, params)

    pacs = Pacs()
    monkeypatch.setattr(etl_didb_studies, 'OracleConnector',
                        SimpleNamespace(get_connection=lambda source: pacs))

    total, uids = etl_didb_studies.run_studies_etl(engine, 'PROD_ORACLE', 'etl_didb_studies',
                                                   chunked_upsert, GO_LIVE)

    assert (total, uids) == (1, [100])
    with engine.connect() as conn:
        row = conn.execute(text('SELECT study_locked, study_lock_time, rep_last_accessed_by, '
                                'patient_location_full '
                                'FROM etl_didb_studies WHERE study_db_uid = 100')).one()
    assert tuple(row) == ('LOCKED', NIGHT, 'res.one@ad', 'MSU7')


def test_the_next_night_updates_the_lock_fields(engine, monkeypatch):
    from db import chunked_upsert
    study(engine, 100, locked='LOCKED', lock_time=NIGHT, login='res.one@ad')

    class Pacs(FakeOracle):
        def execute(self, sql, params=None):
            self.rows = [pacs_study_row(sql, 'UNLOCKED', NIGHT + timedelta(hours=1), 'res.one@ad')]
            super().execute(sql, params)

    pacs = Pacs()
    monkeypatch.setattr(etl_didb_studies, 'OracleConnector',
                        SimpleNamespace(get_connection=lambda source: pacs))

    etl_didb_studies.run_studies_etl(engine, 'PROD_ORACLE', 'etl_didb_studies', chunked_upsert, GO_LIVE)

    with engine.connect() as conn:
        row = conn.execute(text('SELECT study_locked, study_lock_time FROM etl_didb_studies '
                                'WHERE study_db_uid = 100')).one()
    assert tuple(row) == ('UNLOCKED', NIGHT + timedelta(hours=1))


# ── the orders pull ───────────────────────────────────────────────────────────

def test_the_orders_pull_stores_the_ordering_organization(engine, monkeypatch):
    from db import chunked_upsert
    from ETL_JOBS import etl_orders

    pacs = FakeOracle([(5001, 77, 88, '100500001', 'CT01', 'CT Chest', NIGHT, 100, 'CT',
                        'SAP_PROD', None, NIGHT, 4242, 'HIS-778899', NIGHT - timedelta(days=3), 'Urgent')])
    monkeypatch.setattr(etl_orders, 'OracleConnector',
                        SimpleNamespace(get_connection=lambda source: pacs))

    etl_orders.run_orders_etl(engine, 'ris', 'etl_orders', chunked_upsert, GO_LIVE)

    assert 'ORDERING_ORGANIZATION_KEY' in pacs.sql
    assert 'o.PLACER_ORDER_NUMBER' in pacs.sql and 'o.CREATED_ON_DATE' in pacs.sql
    assert 'w.ORDER_PRIORITY' in pacs.sql
    with engine.connect() as conn:
        row = conn.execute(text('SELECT ordering_organization_key, placer_order_number, order_created_at, '
                                'order_priority FROM etl_orders WHERE order_dbid = 5001')).one()
    # the HIS order number (ORC-2) and the booking time, migration 0160; the priority, 0201
    assert tuple(row) == (4242, 'HIS-778899', NIGHT - timedelta(days=3), 'Urgent')
    with engine.connect() as conn:
        site = conn.execute(text("SELECT o.site_id = s.id FROM etl_orders o JOIN sites s ON s.code = 'RH' "
                                 "WHERE o.order_dbid = 5001")).scalar()
    assert site is True                                  # from its RIS issuer, SAP_PROD (0163)


def test_orders_loaded_before_0160_get_their_his_number_and_booking_time_once(engine, monkeypatch):
    from ETL_JOBS import etl_orders
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM settings WHERE key = 'orders_header_filled'"))
        conn.execute(text("INSERT INTO etl_orders (order_dbid, accession_number) VALUES (6001, 'A1'), (6002, 'A2')"))
    ris = FakeOracle([(6001, 'HIS-1', NIGHT), (6002, None, NIGHT - timedelta(days=1)), (9999, 'HIS-X', NIGHT)])
    monkeypatch.setattr(etl_orders, 'OracleConnector', SimpleNamespace(get_connection=lambda source: ris))

    assert etl_orders.fill_order_header(engine, 'ris', GO_LIVE) == 2
    assert 'SITE_WORKLIST_KEY' in ris.sql and 'PATIENT' not in ris.sql.upper()
    assert etl_orders.fill_order_header(engine, 'ris', GO_LIVE) == 0 and len(ris.statements) == 1

    with engine.begin() as conn:
        got = conn.execute(text("SELECT order_dbid, placer_order_number, order_created_at FROM etl_orders "
                                "WHERE order_dbid IN (6001, 6002) ORDER BY 1")).all()
        conn.execute(text("DELETE FROM settings WHERE key = 'orders_header_filled'"))
    assert [tuple(r) for r in got] == [(6001, 'HIS-1', NIGHT), (6002, None, NIGHT - timedelta(days=1))]


def test_orders_loaded_before_0201_get_their_priority_once(engine, monkeypatch):
    """The ER rule's order priority (SITE_WORKLIST.ORDER_PRIORITY): filled once on the rows
    loaded before, a priority already there kept, then a setting says it is done."""
    from ETL_JOBS import etl_orders
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM settings WHERE key = 'orders_priority_filled'"))
        conn.execute(text("INSERT INTO etl_orders (order_dbid, accession_number, order_priority) "
                          "VALUES (6101, 'P1', NULL), (6102, 'P2', NULL), (6103, 'P3', 'Routine')"))
    ris = FakeOracle([(6101, 'Urgent'), (6102, 'Routine'), (6103, 'Urgent'), (9999, 'Urgent')])
    monkeypatch.setattr(etl_orders, 'OracleConnector', SimpleNamespace(get_connection=lambda source: ris))
    try:
        assert etl_orders.fill_order_priority(engine, 'ris', GO_LIVE) == 2
        assert 'ORDER_PRIORITY' in ris.sql and 'PATIENT' not in ris.sql.upper()
        assert etl_orders.fill_order_priority(engine, 'ris', GO_LIVE) == 0 and len(ris.statements) == 1
        with engine.connect() as conn:
            got = conn.execute(text("SELECT order_dbid, order_priority FROM etl_orders "
                                    "WHERE order_dbid IN (6101, 6102, 6103) ORDER BY 1")).all()
        assert [tuple(r) for r in got] == [(6101, 'Urgent'), (6102, 'Routine'), (6103, 'Routine')]
    finally:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM etl_orders WHERE order_dbid IN (6101, 6102, 6103)"))
            conn.execute(text("DELETE FROM settings WHERE key = 'orders_priority_filled'"))


def test_the_booked_room_is_refreshed_every_night_from_the_bookings(engine, monkeypatch):
    """Item 1, migration 0172: SPS.MODALITY_KEY -> MODALITY.AE_TITLE onto the worklist row, by
    booking date (SPS has no change date), a rebooking or a cleared device included."""
    from ETL_JOBS import etl_orders
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO etl_orders (order_dbid, accession_number, booked_ae_title) "
                          "VALUES (7001, 'B1', NULL), (7002, 'B2', 'GEHCGEHC'), (7003, 'B3', 'MR45W')"))
    ris = FakeOracle([(7001, 'CTHD'), (7002, None), (7003, 'MR45W '), (9999, 'BAY87CT')])
    monkeypatch.setattr(etl_orders, 'OracleConnector', SimpleNamespace(get_connection=lambda source: ris))
    try:
        assert etl_orders.refresh_booked_rooms(engine, 'ris') == 2      # 7001 booked, 7002 cleared
        assert 'SPS' in ris.sql and 'START_DATETIME' in ris.sql and 'PATIENT' not in ris.sql.upper()
        assert "'SAP_PROD','SAP_SJH'" in ris.sql and ris.params == {'days': 30}
        assert etl_orders.refresh_booked_rooms(engine, 'ris') == 0      # nothing changed since
        with engine.connect() as conn:
            got = conn.execute(text("SELECT order_dbid, booked_ae_title FROM etl_orders "
                                    "WHERE order_dbid BETWEEN 7001 AND 7003 ORDER BY 1")).all()
        assert [tuple(r) for r in got] == [(7001, 'CTHD'), (7002, None), (7003, 'MR45W')]
    finally:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM etl_orders WHERE order_dbid BETWEEN 7001 AND 7003"))

"""
tests/test_report_25_journey.py — Report 25's patient journey labels a resident and a radiologist
from the PACS groups and the overrides (utils/pacs_roles.py), never from the RIS roles, which are
over-granted: the RIS gives most residents a RAD key and some radiologists a RES key (operator,
2026-12-15, after "some radiologists appear as residents and some residents as radiologists").
"""
from datetime import date, datetime

import pytest
from sqlalchemy import text

ADMIN = {'X-Test-Role': 'administrator'}
UID = 25901
ACC = f'ACC{UID}'


@pytest.fixture
def sql(app):
    from db import db

    def run(statement, **params):
        with app.app_context():
            db.session.execute(text(statement), params)
            db.session.commit()

    def clean():
        run("DELETE FROM std_pps_person_reference WHERE pps_key = :k", k=UID)
        run("DELETE FROM std_pps WHERE pps_key = :k", k=UID)
        run("DELETE FROM std_resources_ris WHERE resource_id_key BETWEEN 2590 AND 2599")
        run("DELETE FROM std_pacs_user_groups WHERE membership_dbid BETWEEN 2590 AND 2599")
        run("DELETE FROM etl_didb_studies WHERE study_db_uid = :u", u=UID)
    clean()
    yield run
    clean()


def journey(sql, client, prelim_by='rayane.maroun@ad', signer='sahar.semaan@ad.umcrh.com_77'):
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, accession_number, study_date,
               insert_time, rep_prelim_timestamp, rep_prelim_signed_by, rep_final_timestamp,
               signing_physician_id, study_modality)
           VALUES (:u, :u, :a, :d, :t1, :t2, :p, :t3, :s, 'CT')""",
        u=UID, a=ACC, d=date(2026, 10, 5), t1=datetime(2026, 10, 5, 8), t2=datetime(2026, 10, 5, 9),
        p=prelim_by, t3=datetime(2026, 10, 5, 10), s=signer)
    # PACS: Rayane Maroun is a resident, Sahar Semaan and Nina Saliba are radiologists
    sql("""INSERT INTO std_pacs_user_groups (membership_dbid, login_id, group_name) VALUES
           (2590, 'RAYANE.MAROUN', 'residents'), (2591, 'SAHAR.SEMAAN', 'radiologists'),
           (2592, 'NINA.SALIBA', 'radiologists')""")
    # RIS: the resident on the study's step with a RAD key, the radiologist with a RES key
    sql("""INSERT INTO std_resources_ris (resource_id_key, resource_id, first_name, last_name,
               role_code, role_description) VALUES
           (2590, 'rayane.maroun@ad.umcrh.com_1', 'Rayane', 'Maroun', 'RAD', 'Radiologist'),
           (2591, 'nina.saliba@ad.umcrh.com_2', 'Nina', 'Saliba', 'RES', 'Resident'),
           (2592, 'tech.one@ad.umcrh.com_3', 'Tech', 'One', 'TEC', 'Technologist'),
           (2593, 'sahar.semaan@ad.umcrh.com_4', 'Sahar', 'Semaan', 'RAD', 'Radiologist')""")
    sql("INSERT INTO std_pps (pps_key, study_db_uid) VALUES (:k, :u)", k=UID, u=UID)
    sql("""INSERT INTO std_pps_person_reference (pps_person_reference_key, pps_key, resource_id_key)
           VALUES (25901, :k, 2590), (25902, :k, 2591), (25903, :k, 2592)""", k=UID)
    r = client.get('/report/25/patient-journey', headers=ADMIN, query_string={'accession': ACC})
    assert r.status_code == 200
    studies = r.get_json()['studies']
    assert len(studies) == 1
    return studies[0]


def test_the_care_team_reads_the_pacs_roles(sql, client):
    s = journey(sql, client)
    team = {t['role']: t for t in s['care_team']}
    assert team['RES']['names'] == 'Rayane Maroun' and team['RES']['role_desc'] == 'Resident'
    assert team['RAD']['names'] == 'Nina Saliba' and team['RAD']['role_desc'] == 'Radiologist'
    assert team['TEC']['names'] == 'Tech One'          # not a reader: the RIS role stays


def test_the_report_steps_read_the_pacs_roles(sql, client):
    s = journey(sql, client)
    ev = {e['type']: e for e in s['events']}
    assert ev['prelim']['by'] == 'Rayane Maroun' and ev['prelim']['role'] == 'RES'
    assert ev['final']['role'] == 'RAD'


def test_a_radiologist_who_signs_the_preliminary_report_reads_radiologist(sql, client):
    s = journey(sql, client, prelim_by='nina.saliba@ad')
    prelim = next(e for e in s['events'] if e['type'] == 'prelim')
    assert prelim['by'] == 'Nina Saliba' and prelim['role'] == 'RAD'


def test_the_override_wins_over_the_pacs_group(sql, client):
    sql("DELETE FROM pacs_user_role_override WHERE login_id = 'RAYANE.MAROUN'")
    sql("INSERT INTO pacs_user_role_override (login_id, role) VALUES ('RAYANE.MAROUN', 'radiologists')")
    try:
        s = journey(sql, client)
        prelim = next(e for e in s['events'] if e['type'] == 'prelim')
        assert prelim['role'] == 'RAD'
    finally:
        sql("DELETE FROM pacs_user_role_override WHERE login_id = 'RAYANE.MAROUN'")


# ── A resident's wet read is not a final report (production, 16 Dec 2026) ─────

def resident_last(sql, *events, ris_approved=None):
    """A study whose report a resident wrote last, as PACS keeps it until the approval."""
    sql("""INSERT INTO etl_didb_studies (study_db_uid, patient_db_uid, study_instance_uid, accession_number,
               study_date, insert_time, rep_study_last_composed_ts, rep_study_last_composed_by, study_modality)
           VALUES (:u, :u, '1.2.25901', :a, '2026-10-05', '2026-10-05 08:00', '2026-10-05 09:00',
                   'rayane.maroun@ad', 'CT')""", u=UID, a=ACC)
    sql("""INSERT INTO std_pacs_user_groups (membership_dbid, login_id, group_name) VALUES
           (2590, 'RAYANE.MAROUN', 'residents'), (2591, 'SAHAR.SEMAAN', 'radiologists')""")
    for i, (kind, at, login) in enumerate(events):
        sql("""INSERT INTO etl_pacs_audit_events (log_dbid, event_at, kind, user_name, study_instance_uid)
               VALUES (:i, :t, :k, :l, '1.2.25901')""", i=2590100 + i, t=at, k=kind, l=login)
    if ris_approved:
        sql("""INSERT INTO std_resources_ris (resource_id_key, resource_id, first_name, last_name, role_code)
               VALUES (2593, 'sahar.semaan@ad.umcrh.com_4', 'Sahar', 'Semaan', 'RAD')""")
        sql("""INSERT INTO std_reports (report_key, version, is_max_version, reported_acc_number, approved_date,
                   approved_by_resource_id_key) VALUES (25901, 1, true, :a, :t, 2593)""", a=ACC, t=ris_approved)


def steps(client):
    r = client.get('/report/25/patient-journey', headers=ADMIN, query_string={'accession': ACC})
    assert r.status_code == 200
    return {e['type']: e for e in r.get_json()['studies'][0]['events']}


@pytest.fixture
def clean_signs(sql):
    def clean():
        sql("DELETE FROM etl_pacs_audit_events WHERE log_dbid BETWEEN 2590100 AND 2590199")
        sql("DELETE FROM std_reports WHERE report_key = 25901")
    clean()
    yield
    clean()


def test_a_residents_wet_read_is_a_preliminary_report_until_approved(sql, client, clean_signs):
    resident_last(sql)
    ev = steps(client)
    assert 'final' not in ev
    assert ev['prelim']['by'] == 'Rayane Maroun' and ev['prelim']['role'] == 'RES'     # a name, not the login
    assert ev['prelim']['ts'].startswith('2026-10-05 09:00') and 'Not approved yet' in ev['prelim']['detail']


def test_the_signatures_give_the_wet_read_and_the_approval(sql, client, clean_signs):
    resident_last(sql, ('wetread', '2026-10-05 08:50', 'rayane.maroun@ad'),
                  ('approve', '2026-10-05 11:00', 'sahar.semaan@ad'))
    ev = steps(client)
    assert ev['prelim']['ts'].startswith('2026-10-05 08:50') and ev['prelim']['detail'] == ''
    assert ev['final']['ts'].startswith('2026-10-05 11:00')
    assert ev['final']['by'] == 'Sahar Semaan' and ev['final']['role'] == 'RAD'


def test_the_ris_approval_counts_when_the_pacs_copy_has_none(sql, client, clean_signs):
    resident_last(sql, ris_approved='2026-10-05 12:00')
    ev = steps(client)
    assert ev['final']['ts'].startswith('2026-10-05 12:00') and ev['final']['by'] == 'Sahar Semaan'


def test_a_signer_who_left_reads_former_staff(sql, client, clean_signs):
    """No rh view on the PACS copy: the name is masked in the query."""
    resident_last(sql, ('approve', '2026-10-05 11:00', 'sahar.semaan@ad'))
    sql("UPDATE std_pacs_user_groups SET user_dbid = 2591, user_status = 'SUSPENDED' WHERE membership_dbid = 2591")
    sql("""INSERT INTO std_resources_ris (resource_id_key, person_key, resource_id, first_name, last_name, role_code, active)
           VALUES (2594, 2594, 'sahar.semaan@ad.umcrh.com_4', 'Sahar', 'Semaan', 'RAD', false)""")
    sql("REFRESH MATERIALIZED VIEW staff_status")
    sql("UPDATE settings SET value = 'true' WHERE key = 'staff_left_hidden'")
    try:
        assert steps(client)['final']['by'] == 'Former staff'
    finally:
        sql("UPDATE settings SET value = 'false' WHERE key = 'staff_left_hidden'")
        sql("DELETE FROM std_resources_ris WHERE resource_id_key = 2594")
        sql("DELETE FROM std_pacs_user_groups WHERE membership_dbid = 2591")
        sql("REFRESH MATERIALIZED VIEW staff_status")

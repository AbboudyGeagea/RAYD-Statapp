"""
utils/report_41.py — Report 41, report turnaround by patient type (Urgent / IN / OUT).

THE REQUEST (quality, 14 Dec 2026): monitor the turnaround of radiology reports for IN, OUT and
Urgent patients, RH only, "similar to the data collection used for critical results", as three
separate Excel files, one per patient type, each exam with: patient MRN, accession number, type of
exam, unit, exam done, images arrival, first open, sticky note, signed 1 and the resident, first
open after signed 1, approved and the radiologist, and the minutes between them against the
hospital's limits:

    Urgent   exam done -> first open;  first open -> signed 1 (30 min);  signed 1 -> approved (24 h)
    IN       the same three, 6 h and 18 h;  exam done -> approved (24 h)
    OUT      the same three, 12 h and 36 h; exam done -> approved (48 h)

The limits are LIMITS below, one place. The same exams, buckets and targets as the hospital's
"KPI Detailed reading" spreadsheet (Report 33: IN / Urg / Out), exam by exam.

WHAT EACH COLUMN IS
  Exams        RH studies (the served site, utils/report_filters.study_site_sql, read through the
               site's views like every request) dated in the period, with an accession; structured
               reports, OT and BMD left out (utils/tat_bands._NOT_STUDIES), and the device that
               stores reports without images (REPORTS_WITHOUT_IMAGES_AES).
  Patient type one of three, in this order:
                 Urgent  Report 38's ER rule (utils/report_filters.er_study_sql): PACS location ER
                         or an emergency class, or the HIS order came from EM / ER / ED, or
                         a RIS order of urgent or emergency priority (etl_orders.order_priority,
                         2026-12-22)
                 IN      PACS patient class I
                 OUT     PACS patient class O
               any other exam is in none of the three, and the page counts it ("not classified").
  MRN          etl_patient_view.fallback_id (FALLBACK_PID, the hospital's MRN)
  Type of exam the RIS procedure of the study's order (etl_orders.proc_text), else the PACS
               study description
  Unit         as Report 37: the RIS ordering organization unless it is the Generic one, else the
               PACS location, else "Department unknown"
  Exam done    RIS exam done, the first (std_worklist_exam_done through the study's RIS orders)
  Images arrival  the images reach PACS (etl_didb_studies.insert_time)
  First open   the first time a resident or radiologist (utils/pacs_roles) displayed the images or
               locked the study for reading: the PACS audit trail copy, etl_pacs_audit_events,
               as Report 37. Known only from the later of where the copy starts and 1 January 2026
               (OPEN_DATA_FLOOR: the copy is not extended back, operator 2026-12-14, for the
               volume); an exam that arrived before keeps first open, first open after Signed 1
               and the minutes from them blank, and is not counted as measured for those
  Period       any dates from go-live (go_live_config) to today; the page opens on this year
  Sticky note  the first sticky note on the study (etl_sticky_notes, not deleted, not blank)
  Signed 1     the RIS report's first signature: the earliest VERIFIED1_DATE over the versions of
               the accession's report (std_reports), and who signed it (the resident)
  First open after signed 1   the first open or lock by a RADIOLOGIST at or after signed 1
  Approved     the earliest APPROVED_DATE over the report's versions, and who approved it
               (the radiologist)
  Minutes      whole minutes between the two times; blank when either is missing or the end is
               before the start. "Within" is YES / NO against the limit, blank when not measured.

Names: the resident and the radiologist are the RIS's, read through the site's views; who opened
first, who wrote the sticky note and who opened after Signed 1 are PACS logins, shown by name
(physician_alias_map, else first.last@ad as First Last). Someone who left reads "Former staff"
while that switch is on (utils/staff_status). The audit copy is the station's clock, the RIS the
RIS server's: a few seconds between them is normal.

CRITICAL RESULTS (the fourth tab, operator 2026-12-14): the list the hospital made with
scripts/sql/critical_results_simple_oracle.sql, from RAYD's copies instead of the PACS database,
with that query's definitions:
  Exams        RH studies with a critical note created in the period, or the PACS critical flag
               (critical_results_status) set on a study dated in the period; any patient type
  Critical note  a note (sticky note or PACS critical-result message, etl_sticky_notes, not
               deleted, not blank) whose text holds CRITICAL and FOUND / REPORTED: decided in
               Oracle by the nightly copy (migration 0195), from 1 January 2026. Found at /
               reported at = the first note of each kind; note by = the first note's author
  Resident     the login of the study's first wet read (audit copy), else the PACS prelim signer
  Clock start  the first open (images displayed) by that resident, else the first open by anyone,
               between the study date or images arrival (the earlier) less one hour and the first
               note (or arrival plus a day): clock_from says which
  Within 30    YES / NO: the first critical note within 30 minutes of the clock start; NO OPEN:
               nobody opened before the note; NO NOTE: flag only; blank before first opens are
               known (OPEN_DATA_FLOOR)

EXCEL (operator 2026-12-14: "very clear and readable"): times are real Excel dates (dd/mm/yyyy
hh:mm), durations real Excel durations shown as hours:minutes ([h]:mm, so 25 h reads 25:00 and
still sorts and averages); the page keeps minutes. Title, period and the first-open notice above a
coloured header that repeats on every printed page, frozen with the first two columns, filters,
YES green / NO red / the critical states grey, banded rows, landscape one page wide; a Summary
sheet (% as percentages) and a Definitions sheet, one line per column.

Speed: a year of RH studies is about 150,000, the history since 2019 several hundred thousand
per patient type. Every source is read once, set-based, into materialized CTEs joined to the
period's studies (the Super Report's method), never a lookup per study. The page reads one tab
at a time (build(..., tab)): the period's studies and their patient type first, into a
temporary table, then the heavy query for that one type (_period_studies). The query fills a
temporary table and the rows stream from it through a server-side cursor (_run): the page keeps
the minutes (for the figures) and the first 500 rows of each type; the Excel file writes each
row as it comes (xlsxwriter constant_memory).
"""
import io
import itertools
import logging
import statistics
import time
from datetime import date, datetime, timedelta

import xlsxwriter
from sqlalchemy import text

from db import db
from ETL_JOBS.etl_pacs_audit import coverage as audit_coverage
from utils import staff_status
from utils.pacs_roles import role_lookup_cte
from utils.report_filters import REPORTS_WITHOUT_IMAGES_AES, er_study_sql, study_site_sql
from utils.safe_export import XLSX_TEXT_SAFE
from utils.site_db import served_site_id
from utils.sticky_notes import person_name
from utils.tat_bands import _NOT_STUDIES

logger = logging.getLogger(__name__)

TITLE = 'Report turnaround by patient type'
UNKNOWN_UNIT = 'Department unknown'
ROWS_ON_PAGE = 500

CATEGORIES = (('urgent', 'Urgent'), ('in', 'IN'), ('out', 'OUT'))
CATEGORY_LABEL = dict(CATEGORIES)
CRITICAL = 'critical'
CRITICAL_LABEL = 'Critical results'
# Every Excel file the page offers: one per patient type, and the critical results.
EXPORTS = CATEGORIES + ((CRITICAL, CRITICAL_LABEL),)
EXPORT_LABEL = dict(EXPORTS)
# The tabs on the page. "Critical notes" there, because the same page holds Report 36's critical
# findings (read from the report text); the Excel file keeps the name the hospital gave it.
PAGE_TABS = CATEGORIES + ((CRITICAL, 'Critical notes'),)
STICKY = '113000'          # DIDB_STUDY_DATA.ATTRIBUTES of a sticky note (etl_sticky_notes)
CRITICAL_WINDOW_MIN = 30

# (key, label, start field, end field)
MEASURES = (
    ('done_to_open', 'Exam done to first open', 'exam_done_at', 'open_at'),
    ('open_to_signed', 'First open to signed 1', 'open_at', 'signed_at'),
    ('signed_to_approved', 'Signed 1 to approved', 'signed_at', 'approved_at'),
    ('done_to_approved', 'Exam done to approved', 'exam_done_at', 'approved_at'),
)
MEASURE_LABEL = {k: label for k, label, _, _ in MEASURES}

# The hospital's limits, in minutes, per patient type and measure. A measure a type does not list
# is not shown for it; listed with None, it is shown without a limit.
LIMITS = {
    'urgent': {'done_to_open': None, 'open_to_signed': 30, 'signed_to_approved': 24 * 60},
    'in': {'done_to_open': None, 'open_to_signed': 6 * 60, 'signed_to_approved': 18 * 60,
           'done_to_approved': 24 * 60},
    'out': {'done_to_open': None, 'open_to_signed': 12 * 60, 'signed_to_approved': 36 * 60,
            'done_to_approved': 48 * 60},
}

# The exam's columns, in the hospital's order: (header, field, kind). Kinds: text, time (a date
# and time), duration (minutes on the page, hours:minutes in Excel), within (YES / NO and the
# critical states), count.
BASE_COLUMNS = (
    ('Patient MRN', 'mrn', 'text'),
    ('Accession number', 'accession', 'text'),
    ('Type of exam', 'exam_type', 'text'),
    ('Unit', 'unit', 'text'),
    ('Exam done', 'exam_done_at', 'time'),
    ('Images arrival', 'arrived_at', 'time'),
    ('First open', 'open_at', 'time'),
    ('First open by', 'open_by', 'text'),
    ('Sticky note', 'note_at', 'time'),
    ('Sticky note by', 'note_by', 'text'),
    ('Signed 1', 'signed_at', 'time'),
    ('Resident', 'resident', 'text'),
    ('First open after signed 1', 'open_after_signed_at', 'time'),
    ('First open after signed 1 by', 'open_after_signed_by', 'text'),
    ('Approved', 'approved_at', 'time'),
    ('Radiologist', 'radiologist', 'text'),
)

# The critical results tab, in the order of the hospital's query
# (scripts/sql/critical_results_simple_oracle.sql). Durations: (page header, Excel header).
CRITICAL_COLUMNS = (
    ('Patient MRN', 'mrn', 'text'),
    ('Accession number', 'accession', 'text'),
    ('Type of exam', 'exam_type', 'text'),
    ('Unit', 'unit', 'text'),
    ('Patient type', 'patient_type', 'text'),
    ('Images arrival', 'arrived_at', 'time'),
    ('Flagged critical', 'flagged', 'text'),
    ('PACS critical flag', 'critical_flag', 'text'),
    ('Resident', 'resident', 'text'),
    ('Radiologist', 'radiologist', 'text'),
    ('First open by the resident', 'open_resident_at', 'time'),
    ('First open', 'open_at', 'time'),
    ('First open by', 'open_by', 'text'),
    ('Found at', 'found_at', 'time'),
    ('Reported at', 'reported_at', 'time'),
    ('Critical notes', 'critical_notes', 'count'),
    ('Note by', 'note_by', 'text'),
    ('Clock from', 'clock_from', 'text'),
    (('Minutes to found', 'Time to found (h:mm)'), 'to_found', 'duration'),
    (('Minutes to reported', 'Time to reported (h:mm)'), 'to_reported', 'duration'),
    ('Within 30 min', 'within_30', 'within'),
)
CRITICAL_STATES = ('NO OPEN', 'NO NOTE')       # grey, like the patient types' blanks


def limit_label(minutes):
    if minutes is None:
        return ''
    if minutes < 60:
        return f'{minutes} min'
    hours = minutes / 60
    return f'{hours:g} h'


def measures_of(category):
    """[(key, label, limit minutes or None)] of the measures shown for a patient type."""
    limits = LIMITS[category]
    return [(k, label, limits[k]) for k, label, _, _ in MEASURES if k in limits]


def columns(category, excel=False):
    """(header, field, kind) of every column of a tab's table (excel: its Excel file's headers,
    durations in hours:minutes; the page shows minutes)."""
    if category == CRITICAL:
        return [((h[1] if excel else h[0]) if isinstance(h, tuple) else h, f, k)
                for h, f, k in CRITICAL_COLUMNS]
    out = list(BASE_COLUMNS)
    for key, label, limit in measures_of(category):
        out.append((f'{label} (h:mm)' if excel else f'Minutes {label.lower()}', key, 'duration'))
        if limit is not None:
            out.append((f'Within {limit_label(limit)}', f'{key}_within', 'within'))
    return out


def minutes_between(start, end):
    """Whole minutes from start to end; None when either is missing or end is before start."""
    if start is None or end is None or end < start:
        return None
    return int(round((end - start).total_seconds() / 60))


def within(minutes, limit):
    """'YES' / 'NO' against the limit; None when not measured or no limit."""
    if minutes is None or limit is None:
        return None
    return 'YES' if minutes <= limit else 'NO'


def classify(is_er, patient_class):
    """The patient type, in the order Urgent, IN, OUT; None for any other exam."""
    if is_er:
        return 'urgent'
    cls = (patient_class or '').strip().upper()
    if cls == 'I':
        return 'in'
    if cls == 'O':
        return 'out'
    return None


def default_period(today=None, go_live=None):
    """From 1 January of this year (or go-live, when later) to today: what opening the page
    shows, so it stays fast."""
    today = today or date.today()
    first = date(today.year, 1, 1)
    if go_live is not None and go_live > first:
        first = min(go_live, today)
    return first, today


# The oldest first open RAYD holds: the PACS audit copy starts on 1 January 2026 (settings
# pacs_audit_since, migration 0185) and is not extended back (operator, 2026-12-14: the volume).
OPEN_DATA_FLOOR = datetime(2026, 1, 1)


def open_known_from():
    """The first moment from which first opens are known: the later of where the audit copy
    starts (ETL_JOBS/etl_pacs_audit.coverage) and OPEN_DATA_FLOOR, so the page can never claim
    older data. None when nothing is copied yet."""
    start, _end = audit_coverage(db.session)
    if start is None:
        return None
    return max(start, OPEN_DATA_FLOOR)


# A PACS login's curated name and whether its owner left (masked while the switch is on): the
# audit copy and the notes have no rh view, so this is done here (as utils/tat_bands).
def _person_sql(expr, prefix):
    return (f"(SELECT pam.canonical_name FROM physician_alias_map pam "
            f"WHERE pam.dismissed = false AND pam.alias = {expr} LIMIT 1) AS {prefix}_alias, "
            f"COALESCE({staff_status.login_sql(expr)} IN {staff_status.left_logins_sql()}, FALSE) "
            f"AS {prefix}_left")


def _name(login, alias=None, left=False):
    """What a PACS login reads as: Former staff for someone who left (while hidden), else the
    curated name, else the login as First Last."""
    if not login:
        return None
    if left:
        return staff_status.FORMER
    return person_name(alias, login)


_ORD_CTE = """
ord AS MATERIALIZED (
    SELECT o.study_db_uid,
           (ARRAY_AGG(BTRIM(o.proc_text) ORDER BY o.order_dbid)
                FILTER (WHERE NULLIF(BTRIM(o.proc_text), '') IS NOT NULL))[1] AS proc_text,
           (ARRAY_AGG(org.name ORDER BY o.order_dbid)
                FILTER (WHERE org.name IS NOT NULL AND org.name NOT ILIKE 'generic%'))[1] AS org_name,
           MIN(x.exam_done_at) AS exam_done_at
    FROM etl_orders o
    JOIN studies st ON st.study_db_uid = o.study_db_uid
    LEFT JOIN std_ordering_organizations org ON org.ordering_organization_key = o.ordering_organization_key
    LEFT JOIN std_worklist_exam_done x ON x.site_worklist_key = o.order_dbid
    GROUP BY o.study_db_uid
),
sig AS MATERIALIZED (
    SELECT cur.reported_acc_number AS acc,
           MIN(r.verified1_date) AS signed_at,
           (ARRAY_AGG(r.verified1_by_resource_id_key ORDER BY r.verified1_date)
                FILTER (WHERE r.verified1_date IS NOT NULL))[1] AS signed_by_key,
           MIN(r.approved_date) AS approved_at,
           (ARRAY_AGG(r.approved_by_resource_id_key ORDER BY r.approved_date)
                FILTER (WHERE r.approved_date IS NOT NULL))[1] AS approved_by_key
    FROM std_reports cur
    JOIN std_reports r ON r.report_key = cur.report_key
    WHERE cur.is_max_version
      AND cur.reported_acc_number IN (SELECT acc FROM studies)
    GROUP BY cur.reported_acc_number
)"""

_STUDY_COLS = """s.study_db_uid, s.patient_db_uid, BTRIM(s.accession_number) AS acc,
           BTRIM(s.study_instance_uid) AS uid, s.insert_time AS arrived_at, s.study_date,
           NULLIF(BTRIM(s.study_description), '') AS study_description,
           COALESCE(NULLIF(m.modality, 'PACS'), s.study_modality, 'Unknown') AS modality,
           COALESCE(NULLIF(NULLIF(BTRIM(s.patient_location_full), ''), 'DEFLOC'),
                    NULLIF(NULLIF(BTRIM(s.patient_location), ''), 'DEF')) AS pacs_unit,
           {er} AS is_er, s.patient_class"""

_MODALITY_JOIN = """LEFT JOIN LATERAL (
        SELECT mm.* FROM aetitle_modality_map mm
        WHERE UPPER(TRIM(mm.aetitle)) = UPPER(TRIM(s.storing_ae))
        ORDER BY mm.id LIMIT 1) m ON TRUE"""

_RIS_NAME = """COALESCE(NULLIF(BTRIM(CONCAT({r}.first_name, ' ', {r}.last_name)), ''),
                NULLIF(BTRIM({r}.common_name), ''))"""

# The period's studies with their patient type (classify() in SQL), read once into a temporary
# table and ANALYZEd before the heavy query reads one type of them (_period_studies). Asked for
# one type inside the query itself, Postgres expected one study (it cannot guess how many the ER
# rule leaves) and read the orders and reports once per study: 210 s for a year's OUT.
_PERIOD_STUDIES = """
SELECT x.*,
       CASE WHEN x.is_er THEN 'urgent'
            WHEN UPPER(BTRIM(x.patient_class)) = 'I' THEN 'in'
            WHEN UPPER(BTRIM(x.patient_class)) = 'O' THEN 'out' END AS category
FROM (
    SELECT """ + _STUDY_COLS + """
    FROM etl_didb_studies s
    """ + _MODALITY_JOIN + """
    WHERE s.study_date BETWEEN :start AND :end
      AND {site}
      AND """ + _NOT_STUDIES + """
      AND UPPER(TRIM(COALESCE(s.storing_ae, ''))) <> ALL(CAST(:no_image_aes AS text[]))
      AND NULLIF(BTRIM(s.accession_number), '') IS NOT NULL
) x"""

_SQL = """
WITH studies AS MATERIALIZED (
    SELECT * FROM {studies} WHERE category = :category
),""" + _ORD_CTE + """,
notes AS MATERIALIZED (
    SELECT t.study_db_uid, MIN(t.date_created) AS note_at,
           (ARRAY_AGG(t.user_name ORDER BY t.date_created, t.data_db_uid))[1] AS note_by
    FROM etl_sticky_notes t
    WHERE t.study_db_uid IN (SELECT study_db_uid FROM studies)
      AND COALESCE(t.attributes, :sticky) = :sticky
      AND t.delete_indication = 'N'
      AND t.data_len > 1
    GROUP BY t.study_db_uid
)
SELECT st.study_db_uid, st.acc AS accession, st.study_date, st.modality, st.is_er, st.patient_class,
       st.arrived_at, p.fallback_id AS mrn,
       COALESCE(od.proc_text, st.study_description) AS exam_type,
       COALESCE(od.org_name, st.pacs_unit, :unknown) AS unit,
       od.exam_done_at, fo.open_at, fo.open_by, n.note_at, n.note_by, sg.signed_at,
       fa.open_after_signed_at, fa.open_after_signed_by, sg.approved_at,
       {open_by}, {note_by}, {after_by},
       """ + _RIS_NAME.format(r='rs') + """ AS resident,
       """ + _RIS_NAME.format(r='ra') + """ AS radiologist
FROM studies st
LEFT JOIN etl_patient_view p ON p.patient_db_uid = st.patient_db_uid
LEFT JOIN ord od ON od.study_db_uid = st.study_db_uid
LEFT JOIN sig sg ON sg.acc = st.acc
LEFT JOIN notes n ON n.study_db_uid = st.study_db_uid
-- Each study's first open by a resident or radiologist, and its first open by a radiologist at
-- or after Signed 1: read through the (study_instance_uid, event_at) index, stopping at the first
-- match. Reading the period's 1.2 M opens and sorting them took 11 of 14 s on a year (bench of
-- 2026-12-14); this reads a few rows a study. Who reads is a list read once (_readers): checked
-- against a subquery, each event re-read the list (2.4 of the 3.1 s left).
LEFT JOIN LATERAL (
    SELECT e.event_at AS open_at, e.user_name AS open_by
    FROM etl_pacs_audit_events e
    WHERE e.study_instance_uid = st.uid
      AND e.event_at >= :events_from
      AND e.kind IN ('open', 'lock')
      AND UPPER(SPLIT_PART(e.user_name, '@', 1)) = ANY(CAST(:readers AS text[]))
    ORDER BY e.event_at, e.log_dbid
    LIMIT 1
) fo ON TRUE
LEFT JOIN LATERAL (
    SELECT e.event_at AS open_after_signed_at, e.user_name AS open_after_signed_by
    FROM etl_pacs_audit_events e
    WHERE sg.signed_at IS NOT NULL
      AND e.study_instance_uid = st.uid
      AND e.event_at >= GREATEST(sg.signed_at, :events_from)
      AND e.kind IN ('open', 'lock')
      AND UPPER(SPLIT_PART(e.user_name, '@', 1)) = ANY(CAST(:radiologists AS text[]))
    ORDER BY e.event_at, e.log_dbid
    LIMIT 1
) fa ON TRUE
LEFT JOIN std_resources_ris rs ON rs.resource_id_key = sg.signed_by_key
LEFT JOIN std_resources_ris ra ON ra.resource_id_key = sg.approved_by_key
ORDER BY st.study_date, st.arrived_at, st.study_db_uid
"""

# The critical results: the hospital's query (scripts/sql/critical_results_simple_oracle.sql)
# on RAYD's copies. A note is critical when the nightly copy found CRITICAL and FOUND / REPORTED
# in its text, in Oracle (etl_sticky_notes.critical_found / _reported, migration 0195).
_CRITICAL_SQL = """
WITH crit AS MATERIALIZED (
    SELECT t.study_db_uid,
           MIN(t.date_created) FILTER (WHERE t.critical_found) AS found_at,
           MIN(t.date_created) FILTER (WHERE t.critical_reported) AS reported_at,
           MIN(t.date_created) AS first_note_at,
           COUNT(*) AS critical_notes,
           (ARRAY_AGG(t.user_name ORDER BY t.date_created, t.data_db_uid))[1] AS note_by
    FROM etl_sticky_notes t
    WHERE (t.critical_found OR t.critical_reported)
      AND t.delete_indication = 'N'
      AND t.data_len > 1
      AND t.date_created >= :start_at AND t.date_created < :end_at
    GROUP BY t.study_db_uid
),
picked AS MATERIALIZED (
    SELECT study_db_uid FROM crit
    UNION
    SELECT s.study_db_uid FROM etl_didb_studies s
    WHERE s.critical_results_status IS NOT NULL
      AND s.study_date BETWEEN :start AND :end
),
studies AS MATERIALIZED (
    SELECT """ + _STUDY_COLS + """,
           NULLIF(BTRIM(s.critical_results_status), '') AS critical_flag,
           NULLIF(BTRIM(s.rep_prelim_signed_by), '') AS prelim_by
    FROM picked k
    JOIN etl_didb_studies s ON s.study_db_uid = k.study_db_uid
    """ + _MODALITY_JOIN + """
    WHERE {site}
      AND """ + _NOT_STUDIES + """
),""" + _ORD_CTE + """,
wet AS MATERIALIZED (
    SELECT DISTINCT ON (e.study_instance_uid) e.study_instance_uid AS uid, e.user_name
    FROM etl_pacs_audit_events e
    WHERE e.kind = 'wetread'
      AND e.study_instance_uid IN (SELECT uid FROM studies)
    ORDER BY e.study_instance_uid, e.event_at, e.log_dbid
),
clock AS MATERIALIZED (
    SELECT st.study_db_uid, st.uid,
           LOWER(BTRIM(COALESCE(w.user_name, st.prelim_by))) AS resident_login,
           LEAST(st.study_date::timestamp, st.arrived_at) - INTERVAL '1 hour' AS win_from,
           COALESCE(c.first_note_at, st.arrived_at + INTERVAL '1 day') AS win_to
    FROM studies st
    LEFT JOIN wet w ON w.uid = st.uid
    LEFT JOIN crit c ON c.study_db_uid = st.study_db_uid
),
opened AS MATERIALIZED (
    SELECT cl.study_db_uid,
           MIN(e.event_at) FILTER (WHERE {open_login} = {resident_login}) AS open_resident_at,
           MIN(e.event_at) AS open_at,
           (ARRAY_AGG(e.user_name ORDER BY e.event_at, e.log_dbid))[1] AS open_by
    FROM clock cl
    JOIN etl_pacs_audit_events e
      ON e.study_instance_uid = cl.uid
     AND e.kind = 'open'
     AND e.event_at >= cl.win_from AND e.event_at <= cl.win_to
     AND NULLIF(BTRIM(e.user_name), '') IS NOT NULL
    GROUP BY cl.study_db_uid
)
SELECT st.study_db_uid, st.acc AS accession, st.study_date, st.modality, st.is_er, st.patient_class,
       st.arrived_at, p.fallback_id AS mrn,
       COALESCE(od.proc_text, st.study_description) AS exam_type,
       COALESCE(od.org_name, st.pacs_unit, :unknown) AS unit,
       st.critical_flag, c.found_at, c.reported_at, c.first_note_at, c.critical_notes, c.note_by,
       cl.resident_login AS resident, op.open_resident_at, op.open_at, op.open_by,
       {resident_by}, {open_by}, {note_by},
       """ + _RIS_NAME.format(r='ra') + """ AS radiologist
FROM studies st
JOIN clock cl ON cl.study_db_uid = st.study_db_uid
LEFT JOIN crit c ON c.study_db_uid = st.study_db_uid
LEFT JOIN opened op ON op.study_db_uid = st.study_db_uid
LEFT JOIN etl_patient_view p ON p.patient_db_uid = st.patient_db_uid
LEFT JOIN ord od ON od.study_db_uid = st.study_db_uid
LEFT JOIN sig sg ON sg.acc = st.acc
LEFT JOIN std_resources_ris ra ON ra.resource_id_key = sg.approved_by_key
ORDER BY COALESCE(c.first_note_at, st.arrived_at), st.study_db_uid
"""


def _site_scope():
    """RH only: the served site. The SQL condition and its parameter."""
    site = served_site_id()
    return (study_site_sql('site'), {'site': site}) if site is not None else ('TRUE', {})


_ROWS_TABLES = itertools.count(1)


def _run(sql, params):
    """The query's rows, in its order, without holding them all in memory.

    Not the query itself behind a server-side cursor: Postgres plans a cursor's query without
    parallel workers, and on production that plan took 288 s for a year where the same query run
    whole took 5.8 s (2026-12-14). The query fills a temporary table (it may run in parallel; the
    table lives in the transaction, ON COMMIT DROP, as the Super Report's), then the cursor reads
    that table, which is only a scan, in the query's order (rn)."""
    # JIT off for this query only (SET LOCAL: until the end of the transaction). Postgres compiled
    # Report 41's query for 4.4 of its 9.4 s over a year, more than the compiled code saved.
    db.session.execute(text("SET LOCAL jit = off"))
    table = f"pg_temp.r41_rows_{next(_ROWS_TABLES)}"
    db.session.execute(text(f"DROP TABLE IF EXISTS {table}"))
    db.session.execute(text(f"CREATE TEMP TABLE {table.split('.')[1]} ON COMMIT DROP AS "
                            f"SELECT ROW_NUMBER() OVER () AS r41_rn, q.* FROM ({sql}) q"), params)
    result = db.session.execute(text(f"SELECT * FROM {table} ORDER BY r41_rn")
                                .execution_options(stream_results=True, yield_per=2000))
    for row in result.mappings():
        row = dict(row)
        del row['r41_rn']
        yield row
    db.session.execute(text(f"DROP TABLE IF EXISTS {table}"))


def _readers():
    """(resident and radiologist logins, radiologist logins): utils.pacs_roles' role lookup, read
    once per query, logins upper case without @domain as the lookup keeps them."""
    rows = db.session.execute(text(f"WITH {role_lookup_cte('role_lookup')} SELECT login_id, role FROM role_lookup")).all()
    return [r[0] for r in rows], [r[0] for r in rows if r[1] == 'radiologists']


_STUDIES_TABLE = 'r41_studies'


def _period_studies(start, end):
    """The period's studies with their patient type into a temporary table (ON COMMIT DROP), with
    its statistics. Returns {patient type key or None: exams}."""
    site_clause, site_params = _site_scope()
    db.session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{_STUDIES_TABLE}"))
    db.session.execute(text(f"CREATE TEMP TABLE {_STUDIES_TABLE} ON COMMIT DROP AS "
                            + _PERIOD_STUDIES.format(site=site_clause, er=er_study_sql('s.'))),
                       {'start': start, 'end': end,
                        'no_image_aes': list(REPORTS_WITHOUT_IMAGES_AES), **site_params})
    db.session.execute(text(f"ANALYZE pg_temp.{_STUDIES_TABLE}"))
    return dict(db.session.execute(text(
        f"SELECT category, COUNT(*) FROM pg_temp.{_STUDIES_TABLE} GROUP BY category")).all())


def _stream(start, end, category):
    """(one patient type's exams of the period, row by row, {patient type or None: exams}). The
    rows come through a server-side cursor (_run): a whole history is several hundred thousand
    rows, never held in memory at once."""
    db.session.execute(text("SET LOCAL jit = off"))
    started = time.perf_counter()
    counts = _period_studies(start, end)
    logger.info('Report 41: the period\'s studies %s..%s in %.1f s: %s', start, end,
                time.perf_counter() - started, counts)
    readers, radiologists = _readers()
    sql = _SQL.format(studies=f'pg_temp.{_STUDIES_TABLE}',
                      open_by=_person_sql('fo.open_by', 'open_by'),
                      note_by=_person_sql('n.note_by', 'note_by'),
                      after_by=_person_sql('fa.open_after_signed_by', 'open_after_signed_by'))
    params = {'category': category, 'unknown': UNKNOWN_UNIT, 'sticky': STICKY,
              'events_from': datetime.combine(start - timedelta(days=2), datetime.min.time()),
              'readers': readers, 'radiologists': radiologists}
    return _run(sql, params), counts


def _stream_critical(start, end):
    """The period's critical results, the hospital's query's rows (a few hundred a year)."""
    site_clause, site_params = _site_scope()
    sql = _CRITICAL_SQL.format(site=site_clause, er=er_study_sql('s.'),
                               # the same login exactly, as the hospital's query compares them
                               # (operator 2026-12-14), not staff_status's login without @domain
                               open_login='LOWER(BTRIM(e.user_name))',
                               resident_login='cl.resident_login',
                               resident_by=_person_sql('cl.resident_login', 'resident'),
                               open_by=_person_sql('op.open_by', 'open_by'),
                               note_by=_person_sql('c.note_by', 'note_by'))
    params = {'start': start, 'end': end, 'unknown': UNKNOWN_UNIT,
              'start_at': datetime.combine(start, datetime.min.time()),
              'end_at': datetime.combine(end + timedelta(days=1), datetime.min.time()),
              **site_params}
    return _run(sql, params)


def _known(row, known_from):
    """Whether first opens are known for this study: its images arrived (else its date) on or
    after the oldest audit data."""
    ref = row.get('arrived_at')
    if ref is None and row.get('study_date') is not None:
        ref = datetime.combine(row['study_date'], datetime.min.time())
    return known_from is not None and ref is not None and ref >= known_from


def shape(row, known_from=None):
    """The row with its patient type, names, minutes and YES / NO; None when it is in no type. A
    study whose images arrived before first opens are known (known_from) keeps its first open and
    its open after Signed 1 blank (and who), and so the minutes from them: the audit copy holds
    nothing for it, so a later open would look first. Blank minutes are not counted as measured."""
    category = classify(row.get('is_er'), row.get('patient_class'))
    if category is None:
        return None
    out = dict(row, category=category)
    out['open_known'] = _known(row, known_from)
    if not out['open_known']:
        out['open_at'] = out['open_after_signed_at'] = None
        out['open_by'] = out['open_after_signed_by'] = None
    for field in ('open_by', 'note_by', 'open_after_signed_by'):
        out[field] = _name(out.get(field), row.get(f'{field}_alias'), row.get(f'{field}_left'))
    study_date = row.get('study_date')
    out['month'] = study_date.strftime('%Y-%m') if study_date else None
    limits = LIMITS[category]
    for key, _, start_field, end_field in MEASURES:
        if key not in limits:
            continue
        minutes = minutes_between(out.get(start_field), out.get(end_field))
        out[key] = minutes
        out[f'{key}_within'] = within(minutes, limits[key])
    return out


def shape_critical(row, known_from=None):
    """A critical result as the hospital's query has it: the clock starts at the resident's first
    open, else the first open by anyone (clock_from); within_30 is YES / NO (the first critical
    note within 30 minutes of the clock), NO OPEN (nobody opened before the note), NO NOTE (the
    PACS flag only), blank when first opens are not known for the study."""
    out = dict(row)
    category = classify(row.get('is_er'), row.get('patient_class'))
    out['category'] = category
    out['patient_type'] = CATEGORY_LABEL.get(category, 'Other')
    out['flagged'] = 'Y' if row.get('critical_flag') else 'N'
    out['open_known'] = _known(row, known_from)
    if not out['open_known']:
        out['open_resident_at'] = out['open_at'] = out['open_by'] = None
    clock = out.get('open_resident_at') or out.get('open_at')
    out['clock_from'] = ('Resident' if out.get('open_resident_at') else
                         'First open by anyone' if out.get('open_at') else None)
    out['to_found'] = minutes_between(clock, row.get('found_at'))
    out['to_reported'] = minutes_between(clock, row.get('reported_at'))
    first_note = row.get('first_note_at')
    out['to_first_note'] = minutes_between(clock, first_note)
    if first_note is None:
        out['within_30'] = 'NO NOTE'
    elif not out['open_known']:
        out['within_30'] = None
    elif clock is None:
        out['within_30'] = 'NO OPEN'
    else:
        out['within_30'] = 'YES' if (first_note - clock).total_seconds() / 60 <= CRITICAL_WINDOW_MIN else 'NO'
    for field in ('resident', 'open_by', 'note_by'):
        out[field] = _name(out.get(field), row.get(f'{field}_alias'), row.get(f'{field}_left'))
    month_of = first_note or row.get('study_date')
    out['month'] = month_of.strftime('%Y-%m') if month_of else None
    return out


def _median(values):
    return round(statistics.median(values), 1) if values else None


def _figures(exams, values, category):
    """{'exams', 'measures': [{key, label, limit, limit_label, measured, median, within, within_pct}]}
    values: {measure key: [minutes]}."""
    out = {'exams': exams, 'measures': []}
    for key, label, limit in measures_of(category):
        vals = values.get(key) or []
        n_within = sum(1 for v in vals if limit is not None and v <= limit)
        out['measures'].append({
            'key': key, 'label': label, 'limit': limit, 'limit_label': limit_label(limit),
            'measured': len(vals), 'median': _median(vals),
            'within': n_within if limit is not None else None,
            'within_pct': round(100.0 * n_within / len(vals), 1) if vals and limit is not None else None})
    return out


class Tally:
    """One patient type's figures, whole period and per month, gathered row by row: only the
    minutes are kept, not the rows."""

    def __init__(self, category):
        self.category, self.exams, self.open_unknown = category, 0, 0
        self.values, self.month_exams, self.month_values = {}, {}, {}

    def add(self, r):
        self.exams += 1
        self.open_unknown += 0 if r.get('open_known') else 1
        month = r.get('month')
        self.month_exams[month] = self.month_exams.get(month, 0) + 1
        for key, _, _ in measures_of(self.category):
            v = r.get(key)
            if v is not None:
                self.values.setdefault(key, []).append(v)
                self.month_values.setdefault(month, {}).setdefault(key, []).append(v)

    def figures(self):
        return _figures(self.exams, self.values, self.category)

    def months(self):
        return [{'month': mo, **_figures(n, self.month_values.get(mo, {}), self.category)}
                for mo, n in sorted(self.month_exams.items(), key=lambda kv: kv[0] or '')]


class CriticalTally:
    """The critical results' figures, whole period and per month: exams, measured (YES or NO),
    within 30 minutes, NO OPEN, NO NOTE, flagged, median minutes to the first critical note."""

    _ZERO = ('exams', 'flagged', 'noted', 'measured', 'within', 'no_open', 'no_note', 'open_unknown')

    def __init__(self):
        self.all = self._new()
        self.by_month = {}

    def _new(self):
        return {**{k: 0 for k in self._ZERO}, 'values': []}

    def add(self, r):
        for bucket in (self.all, self.by_month.setdefault(r.get('month'), self._new())):
            bucket['exams'] += 1
            bucket['flagged'] += r.get('flagged') == 'Y'
            bucket['noted'] += r.get('first_note_at') is not None
            bucket['open_unknown'] += not r.get('open_known')
            state = r.get('within_30')
            if state in ('YES', 'NO'):
                bucket['measured'] += 1
                bucket['within'] += state == 'YES'
                if r.get('to_first_note') is not None:
                    bucket['values'].append(r['to_first_note'])
            bucket['no_open'] += state == 'NO OPEN'
            bucket['no_note'] += state == 'NO NOTE'

    @staticmethod
    def _out(b):
        out = {k: b[k] for k in CriticalTally._ZERO}
        out['within_pct'] = round(100.0 * b['within'] / b['measured'], 1) if b['measured'] else None
        out['median'] = _median(b['values'])
        return out

    def figures(self):
        return self._out(self.all)

    def months(self):
        return [{'month': mo, **self._out(b)}
                for mo, b in sorted(self.by_month.items(), key=lambda kv: kv[0] or '')]


FILTERS = (('modality', 'modality', 'mod_enabled', 'Modality'),
           ('unit', 'unit', 'unit_enabled', 'Unit'))


# Unit as the shared panel draws it (report_filters.panel_filters specs); Modality is the panel's own
UNIT_FILTER = {'unit': ('unit_enabled', 'Unit', None)}


def _norm(value):
    """A picked value or a row's, compared as Report 36 compares them (UPPER, TRIM): the panel
    offers the device map's modalities trimmed."""
    return str(value).strip().upper()


def _wanted(chosen):
    return {k: {_norm(x) for x in v} for k, v in (chosen or {}).items() if v}


def _kept(r, wanted):
    return all(_norm(r.get(f)) in v for f, v in wanted.items())


def build(start, end, tab, chosen=None):
    """(the first ROWS_ON_PAGE exams of the tab, the figures) for ONE tab: a patient type
    (urgent, in, out) or the critical results. Each tab is its own query (operator 2026-12-15:
    the page ran all four on every Generate). chosen: {'modality' | 'unit': set of values}.

    summary: {'tab': the tab's figures, 'counts': {type: exams of the period} (patient-type tabs,
    before the filters), 'unclassified', 'open_known_from', 'options'}."""
    wanted = _wanted(chosen)
    started = time.perf_counter()
    known_from = open_known_from()
    shown = []
    options = {field: set() for field, *_ in FILTERS}
    if tab == CRITICAL:
        tally, counts = CriticalTally(), {}
        rows, shape_row = _stream_critical(start, end), shape_critical
    else:
        tally = Tally(tab)
        rows, counts = _stream(start, end, tab)
        shape_row = shape
    for row in rows:
        r = shape_row(row, known_from)
        if r is None:
            continue
        for field in options:
            if r.get(field):
                options[field].add(str(r[field]))
        if not _kept(r, wanted):
            continue
        tally.add(r)
        if len(shown) < ROWS_ON_PAGE:
            shown.append(r)
    if tab == CRITICAL:
        figures = {'key': CRITICAL, 'label': CRITICAL_LABEL, **tally.figures(),
                   'months': tally.months(), 'columns': columns(CRITICAL),
                   'window': CRITICAL_WINDOW_MIN}
    else:
        figures = {'key': tab, 'label': CATEGORY_LABEL[tab], **tally.figures(),
                   'open_unknown': tally.open_unknown, 'months': tally.months(),
                   'columns': columns(tab)}
    logger.info('Report 41 %s %s..%s: %d exams in %.1f s', tab, start, end, figures['exams'],
                time.perf_counter() - started)
    summary = {'tab': figures, 'counts': {k: counts.get(k, 0) for k, _ in CATEGORIES},
               'unclassified': counts.get(None, 0), 'open_known_from': known_from,
               'options': {f: sorted(v) for f, v in options.items()}}
    return shown, summary


# ── the page's and the workbook's cells ─────────────────────────────────────────

def cell(row, field, kind):
    """A value as the page shows it: dates dd/mm/yyyy hh:mm, durations in whole minutes."""
    value = row.get(field)
    if kind == 'time':
        return value.strftime('%d/%m/%Y %H:%M') if value else ''
    return '' if value is None else value


def open_note(known_from):
    """What the page says in each tab's header and the workbook under its title."""
    if known_from is None:
        return ('First open and first open after Signed 1 come from the PACS audit trail, which has '
                'not been copied yet: these columns are blank.')
    day = known_from.strftime('%d-%b-%Y')
    return (f'First open and first open after Signed 1 come from the PACS audit trail; the oldest '
            f'data is {day}. Before that date these columns are blank.')


def critical_note(known_from):
    """The same notice for the critical results tab, whose clock starts at a first open."""
    if known_from is None:
        return ('First opens come from the PACS audit trail, which has not been copied yet: the '
                'clock cannot start and Within 30 min is blank.')
    day = known_from.strftime('%d-%b-%Y')
    return (f'First opens come from the PACS audit trail; the oldest data is {day}. Before that date '
            f'first opens and Within 30 min are blank. Critical notes are known from 01-Jan-2026.')


# One line per column, for the Definitions sheet (and the page's list of terms).
_MEANING = {
    'mrn': 'The hospital MRN (PACS fallback patient ID).',
    'accession': 'The accession number of the study.',
    'exam_type': 'The RIS procedure of the order, else the PACS study description.',
    'unit': 'The RIS ordering department (not the Generic one), else the PACS location, else "Department unknown".',
    'exam_done_at': 'The first "exam done" status on the RIS.',
    'arrived_at': 'When the images reached PACS.',
    'open_at': 'The first time a resident or radiologist displayed the images or locked the study for reading (PACS audit trail).',
    'open_by': 'Who opened first (PACS login shown as a name).',
    'note_at': 'The first sticky note on the study in PACS (not deleted, not blank).',
    'note_by': 'Who wrote that sticky note.',
    'signed_at': 'The first signature of the RIS report (Signed 1).',
    'resident': 'Who signed Signed 1 on the RIS.',
    'open_after_signed_at': 'The first open or lock by a radiologist at or after Signed 1.',
    'open_after_signed_by': 'Which radiologist opened it then.',
    'approved_at': 'The first approval of the RIS report.',
    'radiologist': 'Who approved the RIS report.',
}

_CRITICAL_MEANING = {
    'mrn': _MEANING['mrn'],
    'accession': _MEANING['accession'],
    'exam_type': _MEANING['exam_type'],
    'unit': _MEANING['unit'],
    'patient_type': 'Urgent (ER, Report 38\'s rule), IN (class I), OUT (class O), else Other.',
    'arrived_at': _MEANING['arrived_at'],
    'flagged': 'Y when the PACS critical flag is set on the study, else N.',
    'critical_flag': 'The PACS critical results status, as PACS holds it.',
    'resident': 'Who signed the wet read (PACS audit trail), else the PACS preliminary signer.',
    'radiologist': 'Who approved the RIS report.',
    'open_resident_at': 'The resident\'s first open of the images, from one hour before the study date or images arrival (the earlier) to the first critical note (or arrival plus one day).',
    'open_at': 'The first open of the images by anyone, in the same window.',
    'open_by': 'Who opened first.',
    'found_at': 'The first note (sticky note or critical results message) whose text holds CRITICAL and FOUND. The text itself is never copied.',
    'reported_at': 'The first note whose text holds CRITICAL and REPORTED.',
    'critical_notes': 'How many critical notes the study has in the period.',
    'note_by': 'Who wrote the first critical note.',
    'clock_from': 'Where the clock starts: the resident\'s first open, else the first open by anyone.',
    'to_found': 'From the clock start to Found at.',
    'to_reported': 'From the clock start to Reported at.',
    'within_30': 'YES when the first critical note is within 30 minutes of the clock start, NO otherwise; NO OPEN: nobody opened the images before the note; NO NOTE: the PACS flag only; blank before the oldest first-open data.',
}


def _column_lines(category, known_from):
    """(header, meaning) of every column of the tab's Excel file."""
    meaning = _CRITICAL_MEANING if category == CRITICAL else _MEANING
    lines = []
    for header, field, kind in columns(category, excel=True):
        if field in meaning:
            text_ = meaning[field]
        elif kind == 'duration':
            text_ = 'Hours:minutes between the two times; blank when a time is missing or the second is before the first.'
        else:
            text_ = 'YES when the time is at most the limit, NO otherwise; blank when not measured.'
        lines.append((header, text_))
    return lines


def definitions(known_from=None, category=None):
    """[(term, meaning)] for the workbook's Definitions sheet and the page."""
    if category == CRITICAL:
        return [
            ('Exams', 'RH studies with a critical note created in the period, or with the PACS critical flag and dated in the period; any patient type; structured reports, OT and BMD left out.'),
            ('Resident\'s first open', 'The first open by the very login that signed the wet read (the same login exactly, as in the hospital\'s query).'),
            ('Critical note', 'A sticky note or critical results message, not deleted, whose text holds CRITICAL and FOUND or REPORTED: decided in PACS by the nightly copy, the text is never copied. Known from 01-Jan-2026.'),
            ('First open: oldest data', critical_note(known_from)),
            ('Clocks', 'First opens are the reading station\'s clock, the notes the PACS server\'s.'),
        ] + _column_lines(CRITICAL, known_from)
    general = [
        ('Exams', 'RH studies dated in the period with an accession number; structured reports, OT and BMD left out.'),
        ('Urgent', 'ER exams: PACS location ER or an emergency patient class, or the HIS order came from the emergency department (Report 38\'s rule).'),
        ('IN', 'PACS patient class I (inpatient), not ER.'),
        ('OUT', 'PACS patient class O (outpatient), not ER.'),
        ('First open: oldest data', open_note(known_from) + ' The times from them are blank too, and '
                                   'those exams are not counted as measured for those measures.'),
        ('Names', 'PACS logins are shown as names; someone who left reads "Former staff" while the hospital hides them.'),
        ('Limits', 'Urgent: first open to signed 1 30 min, signed 1 to approved 24 h. '
                   'IN: 6 h, 18 h, exam done to approved 24 h. OUT: 12 h, 36 h, exam done to approved 48 h.'),
        ('Clocks', 'First open is the reading station\'s clock, the RIS times the RIS server\'s.'),
    ]
    if category is None:
        return general + [
            ('Critical results', 'Studies with a critical note (CRITICAL and FOUND / REPORTED) or the PACS critical flag; '
                                 'the clock starts at the resident\'s first open, else the first open by anyone; '
                                 'within 30 min of the first critical note.'),
            ('Minutes', 'On this page, whole minutes between two times; the Excel files show hours:minutes.'),
        ] + [(h, m) for h, m in _column_lines('in', known_from)
             if not h.endswith('(h:mm)') and not h.startswith('Within')]
    return general + _column_lines(category, known_from)


# ── the Excel files ─────────────────────────────────────────────────────────────

_WIDTH = {'mrn': 12, 'accession': 17, 'exam_type': 34, 'unit': 26, 'patient_type': 10,
          'flagged': 9, 'critical_flag': 12, 'critical_notes': 9, 'clock_from': 19}
_KIND_WIDTH = {'time': 16.5, 'duration': 12, 'within': 11, 'count': 9, 'text': 22}
_BAND = '#f2f6fb'
_GRID = '#d9dee5'
_STATE = {'YES': {'font_color': '#006100', 'bg_color': '#c6efce'},
          'NO': {'font_color': '#9c0006', 'bg_color': '#ffc7ce'},
          'NO OPEN': {'font_color': '#404040', 'bg_color': '#d9d9d9'},
          'NO NOTE': {'font_color': '#404040', 'bg_color': '#d9d9d9'}}
_NUM = {'time': 'dd/mm/yyyy hh:mm', 'duration': '[h]:mm', 'count': '0'}


class _Formats:
    """The workbook's formats, made once each (xlsxwriter keeps every format it is given)."""

    def __init__(self, wb):
        self.wb, self.cache = wb, {}
        self.title = wb.add_format({'bold': True, 'font_size': 14, 'font_color': '#1e3a5f'})
        self.sub = wb.add_format({'font_size': 10, 'font_color': '#404040'})
        self.notice = wb.add_format({'italic': True, 'font_size': 10, 'font_color': '#9c5700'})
        self.head = wb.add_format({'bold': True, 'bg_color': '#1e3a5f', 'font_color': '#ffffff',
                                   'text_wrap': True, 'valign': 'vcenter', 'align': 'center',
                                   'border': 1, 'border_color': '#ffffff'})
        self.term = wb.add_format({'bold': True, 'text_wrap': True, 'valign': 'top', 'border': 1,
                                   'border_color': _GRID})
        self.meaning = wb.add_format({'text_wrap': True, 'valign': 'top', 'border': 1,
                                      'border_color': _GRID})
        self.pct = wb.add_format({'num_format': '0.0%', 'border': 1, 'border_color': _GRID})
        self.hmm = wb.add_format({'num_format': '[h]:mm', 'border': 1, 'border_color': _GRID})
        self.int = wb.add_format({'num_format': '#,##0', 'border': 1, 'border_color': _GRID})
        self.plain = wb.add_format({'border': 1, 'border_color': _GRID})

    def cell(self, kind, band, state=None):
        key = (kind, band, state if kind == 'within' else None)
        if key not in self.cache:
            props = {'border': 1, 'border_color': _GRID, 'valign': 'top'}
            if band:
                props['bg_color'] = _BAND
            if kind in _NUM:
                props['num_format'] = _NUM[kind]
            if kind in ('within', 'count', 'duration'):
                props['align'] = 'center'
            if kind == 'within':
                props['bold'] = True
                props.update(_STATE.get(state, {}))
            self.cache[key] = self.wb.add_format(props)
        return self.cache[key]


def _page_setup(ws, header_row):
    ws.set_landscape()
    ws.set_paper(9)                      # A4
    ws.fit_to_pages(1, 0)                # one page wide, as many down as needed
    ws.set_margins(left=0.3, right=0.3, top=0.5, bottom=0.5)
    ws.repeat_rows(header_row)
    ws.set_footer('&L&8RAYD&C&8Page &P of &N&R&8&D')


def _write_table(ws, fm, cols, rows, title, subtitle, notice):
    """The exams sheet: title, period and site, the notice, then a header row that repeats on every
    printed page and stays in view with the first two columns, filters, banded rows. Rows are
    written as they come (constant_memory). Returns the rows written."""
    for c, (_, field, kind) in enumerate(cols):
        ws.set_column(c, c, _WIDTH.get(field, _KIND_WIDTH[kind]))
    ws.write_string(0, 0, title, fm.title)
    ws.write_string(1, 0, subtitle, fm.sub)
    ws.write_string(2, 0, notice, fm.notice)
    ws.set_row(3, 36)
    for c, (header, _, _) in enumerate(cols):
        ws.write_string(3, c, header, fm.head)
    _page_setup(ws, 3)
    ws.freeze_panes(4, 2)
    i = 4
    for r in rows:
        band = (i - 4) % 2
        for c, (_, field, kind) in enumerate(cols):
            value = r.get(field)
            fmt = fm.cell(kind, band, value)
            if value is None or value == '':
                ws.write_blank(i, c, None, fmt)
            elif kind == 'time':
                ws.write_datetime(i, c, value, fmt)
            elif kind == 'duration':
                ws.write_number(i, c, value / 1440.0, fmt)
            elif kind == 'count':
                ws.write_number(i, c, value, fmt)
            else:
                ws.write_string(i, c, str(value), fmt)
        i += 1
    ws.autofilter(3, 0, max(i - 1, 3), len(cols) - 1)
    return i - 4


def _num(ws, row, col, value, fmt, scale=1.0):
    if value is None:
        ws.write_blank(row, col, None, fmt)
    else:
        ws.write_number(row, col, value / scale, fmt)


def _summary_sheet(wb, fm, label, tally):
    sm = wb.add_worksheet('Summary')
    sm.write_string(0, 0, f'{label} patients: turnaround against the limits, {tally.exams:,} exams', fm.title)
    heads = ['Month', 'Measure', 'Limit', 'Exams', 'Measured', 'Median (h:mm)', 'Within limit', '% within']
    sm.set_row(2, 30)
    sm.write_row(2, 0, heads, fm.head)
    line = 3
    for name, fig in [('All', tally.figures())] + [(_month(mo['month']), mo) for mo in tally.months()]:
        for mz in fig['measures']:
            sm.write_string(line, 0, name or '', fm.plain)
            sm.write_string(line, 1, mz['label'], fm.plain)
            sm.write_string(line, 2, mz['limit_label'] or 'none', fm.plain)
            sm.write_number(line, 3, fig['exams'], fm.int)
            sm.write_number(line, 4, mz['measured'], fm.int)
            _num(sm, line, 5, mz['median'], fm.hmm, 1440.0)
            _num(sm, line, 6, mz['within'], fm.int)
            _num(sm, line, 7, mz['within_pct'], fm.pct, 100.0)
            line += 1
    sm.set_column(0, 0, 10)
    sm.set_column(1, 1, 28)
    sm.set_column(2, 7, 13)
    sm.freeze_panes(3, 0)
    _page_setup(sm, 2)


def _critical_summary_sheet(wb, fm, tally):
    sm = wb.add_worksheet('Summary')
    fig = tally.figures()
    sm.write_string(0, 0, f'Critical results: {fig["exams"]:,} exams, first critical note within '
                          f'{CRITICAL_WINDOW_MIN} minutes of the clock start', fm.title)
    heads = ['Month', 'Exams', 'Flagged', 'With a critical note', 'Measured', f'Within {CRITICAL_WINDOW_MIN} min',
             '% within', 'NO OPEN', 'NO NOTE', 'Median to first note (h:mm)']
    sm.set_row(2, 30)
    sm.write_row(2, 0, heads, fm.head)
    line = 3
    for name, f in [('All', fig)] + [(_month(mo['month']), mo) for mo in tally.months()]:
        sm.write_string(line, 0, name or '', fm.plain)
        for col, key in enumerate(('exams', 'flagged', 'noted', 'measured', 'within', 'no_open', 'no_note')):
            sm.write_number(line, col + 1 if col < 5 else col + 2, f[key], fm.int)
        _num(sm, line, 6, f['within_pct'], fm.pct, 100.0)
        _num(sm, line, 9, f['median'], fm.hmm, 1440.0)
        line += 1
    sm.set_column(0, 0, 10)
    sm.set_column(1, 9, 13)
    sm.freeze_panes(3, 0)
    _page_setup(sm, 2)


def _definitions_sheet(wb, fm, lines):
    df = wb.add_worksheet('Definitions')
    df.set_column(0, 0, 30)
    df.set_column(1, 1, 100)
    df.write_row(0, 0, ['Column or term', 'What it is'], fm.head)
    for n, (term, meaning) in enumerate(lines, start=1):
        df.write_string(n, 0, term, fm.term)
        df.write_string(n, 1, meaning, fm.meaning)
    df.set_portrait()
    df.set_paper(9)
    df.fit_to_pages(1, 0)
    df.repeat_rows(0)


def _month(key):
    return f'{key[5:7]}/{key[:4]}' if key else ''


def workbook(category, start, end, chosen, site_label):
    """(one tab's Excel file, its number of exams): a patient type's exams, or the critical
    results; a summary per month; the definitions. The exams stream from the database into the
    file (xlsxwriter's constant_memory mode writes each row to a temporary file as it goes), so a
    whole history fits."""
    chosen = {k: set(v) for k, v in (chosen or {}).items() if v}
    wanted = _wanted(chosen)
    known_from = open_known_from()
    out = io.BytesIO()
    wb = xlsxwriter.Workbook(out, {'constant_memory': True, **XLSX_TEXT_SAFE})
    fm = _Formats(wb)
    period = f'{start.strftime("%d/%m/%Y")} to {end.strftime("%d/%m/%Y")}'
    picked = '; '.join(f'{f}: {", ".join(sorted(v))}' for f, v in chosen.items())
    filters = f' · filters: {picked}' if picked else ''

    if category == CRITICAL:
        tally = CriticalTally()

        def rows():
            for row in _stream_critical(start, end):
                r = shape_critical(row, known_from)
                if _kept(r, wanted):
                    tally.add(r)
                    yield r

        ws = wb.add_worksheet(CRITICAL_LABEL)
        count = _write_table(
            ws, fm, columns(CRITICAL, excel=True), rows(), f'Critical results, {site_label}',
            f'{site_label} · critical notes created {period}, or the PACS critical flag on studies dated '
            f'{period}{filters}', critical_note(known_from))
        _critical_summary_sheet(wb, fm, tally)
    else:
        label = CATEGORY_LABEL[category]
        tally = Tally(category)

        def rows():
            for row in _stream(start, end, category)[0]:
                r = shape(row, known_from)
                if r is None or r['category'] != category or not _kept(r, wanted):
                    continue
                tally.add(r)
                yield r

        ws = wb.add_worksheet(label)
        count = _write_table(
            ws, fm, columns(category, excel=True), rows(), f'{TITLE}: {label} patients',
            f'{site_label} · exams dated {period}{filters}', open_note(known_from))
        _summary_sheet(wb, fm, label, tally)
    _definitions_sheet(wb, fm, definitions(known_from, category))
    wb.close()
    return out.getvalue(), count

"""
utils/report_tat.py — Report 41, report turnaround by patient type (Urgent / IN / OUT).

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
                         or an emergency class, or the HIS order came from EM / ER / ED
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

Names: the RIS's, read through the site's views, so someone who left reads "Former staff" while
that switch is on (utils/staff_status). The audit copy is the station's clock, the RIS the RIS
server's: a few seconds between them is normal.

Speed: a year of RH studies is about 150,000, the history since 2019 several hundred thousand
per patient type. Every source is read once, set-based, into materialized CTEs joined to the
period's studies (the Super Report's method), never a lookup per study, and the rows stream
through a server-side cursor: the page keeps the minutes (for the figures) and the first 500
rows of each type; the Excel file writes each row as it comes (xlsxwriter constant_memory).
"""
import io
import statistics
from datetime import date, datetime, timedelta

import xlsxwriter
from sqlalchemy import text

from db import db
from ETL_JOBS.etl_pacs_audit import coverage as audit_coverage
from utils.pacs_roles import role_lookup_cte
from utils.report_filters import REPORTS_WITHOUT_IMAGES_AES, er_study_sql, study_site_sql
from utils.safe_export import XLSX_TEXT_SAFE
from utils.site_db import served_site_id
from utils.tat_bands import _NOT_STUDIES

TITLE = 'Report turnaround by patient type'
UNKNOWN_UNIT = 'Department unknown'
ROWS_ON_PAGE = 500

CATEGORIES = (('urgent', 'Urgent'), ('in', 'IN'), ('out', 'OUT'))
CATEGORY_LABEL = dict(CATEGORIES)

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

# The exam's columns, in the hospital's order: (header, field, kind)
BASE_COLUMNS = (
    ('Patient MRN', 'mrn', 'text'),
    ('Accession number', 'accession', 'text'),
    ('Type of exam', 'exam_type', 'text'),
    ('Unit', 'unit', 'text'),
    ('Exam done', 'exam_done_at', 'time'),
    ('Images arrival', 'arrived_at', 'time'),
    ('First open', 'open_at', 'time'),
    ('Sticky note', 'note_at', 'time'),
    ('Signed 1', 'signed_at', 'time'),
    ('Resident', 'resident', 'text'),
    ('First open after signed 1', 'open_after_signed_at', 'time'),
    ('Approved', 'approved_at', 'time'),
    ('Radiologist', 'radiologist', 'text'),
)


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


def columns(category):
    """(header, field, kind) of every column of a patient type's table and Excel."""
    out = list(BASE_COLUMNS)
    for key, label, limit in measures_of(category):
        out.append((f'Minutes {label.lower()}', key, 'number'))
        if limit is not None:
            out.append((f'Within {limit_label(limit)}', f'{key}_within', 'text'))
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
    shows, so it stays fast; "Since go-live" asks for the whole history."""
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


_SQL = """
WITH {roles},
studies AS MATERIALIZED (
    SELECT s.study_db_uid, s.patient_db_uid, BTRIM(s.accession_number) AS acc,
           BTRIM(s.study_instance_uid) AS uid, s.insert_time AS arrived_at, s.study_date,
           NULLIF(BTRIM(s.study_description), '') AS study_description,
           COALESCE(NULLIF(m.modality, 'PACS'), s.study_modality, 'Unknown') AS modality,
           COALESCE(NULLIF(NULLIF(BTRIM(s.patient_location_full), ''), 'DEFLOC'),
                    NULLIF(NULLIF(BTRIM(s.patient_location), ''), 'DEF')) AS pacs_unit,
           {er} AS is_er, s.patient_class
    FROM etl_didb_studies s
    LEFT JOIN LATERAL (
        SELECT mm.* FROM aetitle_modality_map mm
        WHERE UPPER(TRIM(mm.aetitle)) = UPPER(TRIM(s.storing_ae))
        ORDER BY mm.id LIMIT 1) m ON TRUE
    WHERE s.study_date BETWEEN :start AND :end
      AND {site}
      AND """ + _NOT_STUDIES + """
      AND UPPER(TRIM(COALESCE(s.storing_ae, ''))) <> ALL(CAST(:no_image_aes AS text[]))
      AND NULLIF(BTRIM(s.accession_number), '') IS NOT NULL
      AND {only}
),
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
),
notes AS MATERIALIZED (
    SELECT t.study_db_uid, MIN(t.date_created) AS note_at
    FROM etl_sticky_notes t
    WHERE t.study_db_uid IN (SELECT study_db_uid FROM studies)
      AND t.delete_indication = 'N'
      AND t.data_len > 1
    GROUP BY t.study_db_uid
),
opens AS MATERIALIZED (
    SELECT e.study_instance_uid AS uid, e.event_at, rl.role
    FROM etl_pacs_audit_events e
    JOIN role_lookup rl ON rl.login_id = UPPER(SPLIT_PART(e.user_name, '@', 1))
    WHERE e.kind IN ('open', 'lock')
      AND e.event_at >= :events_from
      AND e.study_instance_uid IN (SELECT uid FROM studies)
),
first_open AS MATERIALIZED (
    SELECT st.study_db_uid,
           MIN(op.event_at) AS open_at,
           MIN(op.event_at) FILTER (WHERE op.role = 'radiologists' AND op.event_at >= sg.signed_at)
               AS open_after_signed_at
    FROM studies st
    JOIN opens op ON op.uid = st.uid
    LEFT JOIN sig sg ON sg.acc = st.acc
    GROUP BY st.study_db_uid
)
SELECT st.study_db_uid, st.acc AS accession, st.study_date, st.modality, st.is_er, st.patient_class,
       st.arrived_at, p.fallback_id AS mrn,
       COALESCE(od.proc_text, st.study_description) AS exam_type,
       COALESCE(od.org_name, st.pacs_unit, :unknown) AS unit,
       od.exam_done_at, fo.open_at, n.note_at, sg.signed_at, fo.open_after_signed_at, sg.approved_at,
       COALESCE(NULLIF(BTRIM(CONCAT(rs.first_name, ' ', rs.last_name)), ''),
                NULLIF(BTRIM(rs.common_name), '')) AS resident,
       COALESCE(NULLIF(BTRIM(CONCAT(ra.first_name, ' ', ra.last_name)), ''),
                NULLIF(BTRIM(ra.common_name), '')) AS radiologist
FROM studies st
LEFT JOIN etl_patient_view p ON p.patient_db_uid = st.patient_db_uid
LEFT JOIN ord od ON od.study_db_uid = st.study_db_uid
LEFT JOIN sig sg ON sg.acc = st.acc
LEFT JOIN notes n ON n.study_db_uid = st.study_db_uid
LEFT JOIN first_open fo ON fo.study_db_uid = st.study_db_uid
LEFT JOIN std_resources_ris rs ON rs.resource_id_key = sg.signed_by_key
LEFT JOIN std_resources_ris ra ON ra.resource_id_key = sg.approved_by_key
ORDER BY st.study_date, st.arrived_at, st.study_db_uid
"""



def _site_scope():
    """RH only: the served site. The SQL condition and its parameter."""
    site = served_site_id()
    return (study_site_sql('site'), {'site': site}) if site is not None else ('TRUE', {})


def _only(category):
    """The studies CTE's condition for one patient type (an export reads only its own)."""
    er = er_study_sql('s.')
    cls = "UPPER(BTRIM(COALESCE(s.patient_class, '')))"
    return {None: 'TRUE', 'urgent': er,
            'in': f"NOT {er} AND {cls} = 'I'", 'out': f"NOT {er} AND {cls} = 'O'"}[category]


def _stream(start, end, category=None):
    """The period's exams, row by row through a server-side cursor: a whole history is several
    hundred thousand rows, never held in memory at once."""
    site_clause, site_params = _site_scope()
    sql = _SQL.format(roles=role_lookup_cte('role_lookup'), site=site_clause, er=er_study_sql('s.'),
                      only=_only(category))
    params = {'start': start, 'end': end, 'unknown': UNKNOWN_UNIT,
              'events_from': datetime.combine(start - timedelta(days=2), datetime.min.time()),
              'no_image_aes': list(REPORTS_WITHOUT_IMAGES_AES), **site_params}
    result = db.session.execute(text(sql).execution_options(stream_results=True, yield_per=2000), params)
    for row in result.mappings():
        yield dict(row)


def shape(row, known_from=None):
    """The row with its patient type, minutes and YES / NO; None when it is in no type. A study
    whose images arrived before first opens are known (known_from) keeps its first open and its
    open after Signed 1 blank, and so the minutes from them: the audit copy holds nothing for it,
    so a later open would look first. Blank minutes are not counted as measured."""
    category = classify(row.get('is_er'), row.get('patient_class'))
    if category is None:
        return None
    out = dict(row, category=category)
    arrived = row.get('arrived_at')
    out['open_known'] = known_from is not None and arrived is not None and arrived >= known_from
    if not out['open_known']:
        out['open_at'] = out['open_after_signed_at'] = None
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


FILTERS = (('modality', 'modality', 'mod_enabled', 'Modality'),
           ('unit', 'unit', 'unit_enabled', 'Unit'))


def _kept(r, chosen):
    return all(str(r.get(f)) in v for f, v in chosen.items())


def build(start, end, chosen=None):
    """(the first ROWS_ON_PAGE exams of each patient type, the figures). One pass over the
    period's exams. chosen: {'modality' | 'unit': set of values}."""
    chosen = {k: set(v) for k, v in (chosen or {}).items() if v}
    known_from = open_known_from()
    tallies = {key: Tally(key) for key, _ in CATEGORIES}
    shown = {key: [] for key, _ in CATEGORIES}
    options = {field: set() for field, *_ in FILTERS}
    unclassified = 0
    for row in _stream(start, end):
        r = shape(row, known_from)
        if r is None:
            unclassified += 1
            continue
        for field in options:
            if r.get(field):
                options[field].add(str(r[field]))
        if not _kept(r, chosen):
            continue
        tallies[r['category']].add(r)
        if len(shown[r['category']]) < ROWS_ON_PAGE:
            shown[r['category']].append(r)
    summary = {'unclassified': unclassified, 'open_known_from': known_from,
               'options': {f: sorted(v) for f, v in options.items()}, 'categories': []}
    for key, label in CATEGORIES:
        t = tallies[key]
        summary['categories'].append({'key': key, 'label': label, **t.figures(),
                                      'open_unknown': t.open_unknown, 'months': t.months(),
                                      'columns': columns(key)})
    return shown, summary


# ── the page's and the workbook's cells ─────────────────────────────────────────

def cell(row, field, kind):
    value = row.get(field)
    if kind == 'time':
        return value.strftime('%d/%m/%Y %H:%M') if value else ''
    return '' if value is None else value


def open_note(known_from):
    """What the page says in each tab's header and the workbook in its Definitions sheet."""
    if known_from is None:
        return ('First open and first open after Signed 1 come from the PACS audit trail, which has '
                'not been copied yet: these columns are blank.')
    day = known_from.strftime('%d-%b-%Y')
    return (f'First open and first open after Signed 1 come from the PACS audit trail; the oldest '
            f'data is {day}. Before that date these columns are blank.')


def definitions(known_from=None):
    """[(term, meaning)] for the workbook's Definitions sheet and the page."""
    return [
        ('Exams', 'RH studies dated in the period with an accession number; structured reports, OT and BMD left out.'),
        ('Urgent', 'ER exams: PACS location ER or an emergency patient class, or the HIS order came from the emergency department (Report 38\'s rule).'),
        ('IN', 'PACS patient class I (inpatient), not ER.'),
        ('OUT', 'PACS patient class O (outpatient), not ER.'),
        ('Patient MRN', 'The hospital MRN (PACS fallback patient ID).'),
        ('Type of exam', 'The RIS procedure of the order, else the PACS study description.'),
        ('Unit', 'The RIS ordering department (not the Generic one), else the PACS location.'),
        ('Exam done', 'The first "exam done" status on the RIS.'),
        ('Images arrival', 'When the images reached PACS.'),
        ('First open', 'The first time a resident or radiologist displayed the images or locked the study for reading (PACS audit trail).'),
        ('First open: oldest data', open_note(known_from) + ' The minutes from them are blank too, and '
                                   'those exams are not counted as measured for those measures.'),
        ('Sticky note', 'The first sticky note on the study in PACS.'),
        ('Signed 1 / Resident', 'The first signature of the RIS report (Signed 1) and who signed it.'),
        ('First open after signed 1', 'The first open by a radiologist at or after Signed 1.'),
        ('Approved / Radiologist', 'The first approval of the RIS report and who approved it.'),
        ('Minutes', 'Whole minutes between the two times; blank when a time is missing or the second is before the first.'),
        ('Within', 'YES when the minutes are at most the limit, NO otherwise; blank when not measured.'),
        ('Limits', 'Urgent: first open to signed 1 30 min, signed 1 to approved 24 h. '
                   'IN: 6 h, 18 h, exam done to approved 24 h. OUT: 12 h, 36 h, exam done to approved 48 h.'),
        ('Clocks', 'First open is the reading station\'s clock, the RIS times the RIS server\'s.'),
    ]


def workbook(category, start, end, chosen, site_label):
    """(one patient type's Excel file, its number of exams): the exams, a summary per month, the
    definitions. The exams stream from the database into the file (xlsxwriter's constant_memory
    mode writes each row to a temporary file as it goes), so a whole history fits."""
    chosen = {k: set(v) for k, v in (chosen or {}).items() if v}
    known_from = open_known_from()
    label = CATEGORY_LABEL[category]
    out = io.BytesIO()
    wb = xlsxwriter.Workbook(out, {'constant_memory': True, **XLSX_TEXT_SAFE})
    bold = wb.add_format({'bold': True})
    title = wb.add_format({'bold': True, 'font_size': 14})
    head = wb.add_format({'bold': True, 'bg_color': '#1e3a5f', 'font_color': '#ffffff', 'text_wrap': True,
                          'valign': 'top', 'border': 1})
    when = wb.add_format({'num_format': 'dd/mm/yyyy hh:mm'})
    no = wb.add_format({'font_color': '#9c0006', 'bg_color': '#ffc7ce'})
    yes = wb.add_format({'font_color': '#006100', 'bg_color': '#c6efce'})

    ws = wb.add_worksheet(label)
    ws.write(0, 0, f'{TITLE}: {label} patients, {site_label}', title)
    ws.write(1, 0, f'Exams dated {start.strftime("%d/%m/%Y")} to {end.strftime("%d/%m/%Y")}. '
                   f'{open_note(known_from)}')
    cols = columns(category)
    for c, (header, field, kind) in enumerate(cols):
        ws.set_column(c, c, 18 if kind == 'time' else (14 if kind == 'number' else 22))
    for c, (header, field, kind) in enumerate(cols):
        ws.write(3, c, header, head)
    tally, i = Tally(category), 4
    for row in _stream(start, end, category):
        r = shape(row, known_from)
        if r is None or r['category'] != category or not _kept(r, chosen):
            continue
        tally.add(r)
        for c, (_, field, kind) in enumerate(cols):
            value = r.get(field)
            if value is None or value == '':
                continue
            if kind == 'time':
                ws.write_datetime(i, c, value, when)
            elif kind == 'number':
                ws.write_number(i, c, value)
            elif field.endswith('_within'):
                ws.write_string(i, c, value, yes if value == 'YES' else no)
            else:
                ws.write_string(i, c, str(value))
        i += 1
    ws.freeze_panes(4, 2)
    if tally.exams:
        ws.autofilter(3, 0, 3 + tally.exams, len(cols) - 1)

    sm = wb.add_worksheet('Summary')
    sm.write(0, 0, f'{label} patients: turnaround against the limits, {tally.exams:,} exams', title)
    sm.write_row(2, 0, ['Month', 'Measure', 'Limit', 'Exams', 'Measured', 'Median minutes', 'Within limit', '% within'], head)
    line = 3
    for name, fig in [('All', tally.figures())] + [(mo['month'], mo) for mo in tally.months()]:
        for mz in fig['measures']:
            sm.write_row(line, 0, [name or '', mz['label'], mz['limit_label'] or '-', fig['exams'], mz['measured']])
            for col, key in ((5, 'median'), (6, 'within'), (7, 'within_pct')):
                if mz[key] is not None:
                    sm.write_number(line, col, mz[key])
            line += 1
    sm.set_column(0, 0, 10)
    sm.set_column(1, 1, 28)
    sm.set_column(2, 7, 13)

    df = wb.add_worksheet('Definitions')
    df.set_column(0, 0, 26)
    df.set_column(1, 1, 110)
    for n, (term, meaning) in enumerate(definitions(known_from)):
        df.write_string(n, 0, term, bold)
        df.write_string(n, 1, meaning)
    wb.close()
    return out.getvalue(), tally.exams

"""
utils/his_ris.py — HIS orders vs RIS orders (LAUMC to-do item 1), Report 27's second tab.

The HIS's orders reach RAYD as HL7 ORM^O01 since 2026-11-18 (MSH-3 SAP_P, hl7_listener.py into
hl7_orders, one row per message). The RIS's orders come through the nightly ETL (etl_orders,
one row per RIS order), each with the HIS order number it was created from
(etl_orders.placer_order_number = ORC-2, migration 0160). Both keep the leading zeros
(production, 18 Nov: 146 of 146 the same with or without).

    one HIS order   every message with its HIS order number: ordered at = its first message
                    (MSH-7), what it is now = its latest message (ORC-1: NW new, RQ changed,
                    CA cancelled); procedure, HIS location and class from the latest
    billed          only orders the HIS sent a new-order message for (ORC-1 = NW) count
                    (operator, 2026-11-19: "NW" is the billed order). One seen only as changes
                    (RQ; e.g. created before the feed began) is left out and counted aside; a
                    billed order cancelled later still counts, as cancelled on the HIS
    its RIS orders  the RIS orders carrying that number (all but 4 of 3,968 have one)
    outcome         cancelled on the HIS | done (a RIS order completed or its exam done) |
                    cancelled on the RIS (all of them) | open on the RIS | not on the RIS |
                    not copied yet (no RIS order, ordered after the last nightly RIS copy
                    began: the RIS side is a day late, so it cannot be missing yet)
    hospital        SAP_P sends both hospitals' orders, numbered from one sequence. An order on
                    the RIS takes its RIS order's issuer (sites.ris_issuer). One not on the RIS
                    takes the hospital the HIS names: PV1-3's 7th component, 1000 = RH and
                    2000 = SJH (production, 19 Nov: every order of 18 Nov, against its RIS
                    order's issuer), else an SJH location or entering unit ending in "-J" (EM-J,
                    ENDOS-J), else its HIS location's hospital learned from the orders on the
                    RIS; otherwise it is unknown and only counted, never listed. The matching
                    reads every site's RIS orders (public.etl_orders), then keeps this
                    database's site.
    room            one room per order, each room alone and exportable (operator, 2026-11-19):
                      1. performed: the room the RIS used (rpt.exams.room: its performed step's
                         device, else its PACS study's);
                      2. not performed yet: the room the RIS booked it on (SPS.MODALITY_KEY,
                         etl_orders.booked_ae_title, migration 0172; production 19 Nov: every
                         booked open order has one, and 99.6 % of done exams were performed on
                         their booked device);
                      3. not booked (Requested Signed, Cancelled by OP, or booked more than 30
                         days ago and untouched since): the room the order's hospital performed
                         that procedure in most over the last 90 days (RIS performed steps, std_pps);
                      4. no such exam: the procedure's one bookable room at that hospital, from
                         the RIS's own lookup (the procedure catalogue procedure_duration_map, its
                         SPS key -> MODALITY_SCHEDULE, ris_modality_schedule_stage, refilled
                         nightly -> the RIS device's room); several bookable: "Room not decided";
                      5. a code the RIS lookup does not know: "No room in the RIS lookup".
                    The lookup alone rarely names one room: 673 of the 703 codes it knows are
                    bookable in several (production, 19 Nov). The breakdown opens on Room.
    RIS only        RIS orders created since the HIS feed began with no HIS message for
                    their number, or with no HIS number at all (created on the RIS)

Patient names are never read (hl7_orders has them; this module does not select them).
"""
import io
import statistics
from datetime import timedelta

from sqlalchemy import text

from db import db

TITLE = 'HIS orders vs RIS'
REPORT_TITLE = 'HIS vs RIS vs PACS'           # Report 27's card (operator, 2026-12-07)
DEFAULT_HIS_APPS = ('SAP_P',)
HIS_FACILITY_SITES = {'1000': 'RH', '2000': 'SJH'}   # PV1-3.7, the HIS's hospital code
SJH_SUFFIX = '-J'                                    # SJH's HIS locations and units: EM-J, MRI-J
HIS_APPS_KEY = 'his_sending_apps'
UNKNOWN = 'Not recorded'

OUTCOMES = (
    ('done', 'Done on the RIS'),
    ('open', 'On the RIS, not done yet'),
    ('cancelled_ris', 'Cancelled on the RIS'),
    ('cancelled_his', 'Cancelled on the HIS'),
    ('not_on_ris', 'Not on the RIS'),
    ('pending', 'Not copied yet'),
)
OUTCOME_LABELS = dict(OUTCOMES)

NO_ROOM = 'No room in the RIS lookup'
UNDECIDED_ROOM = 'Room not decided'
USUAL_ROOM_DAYS = 90
ROOM_HOW = {'ris': 'performed there',
            'booked': 'not performed yet: the room the RIS booked',
            'usual': f'not performed yet: most used for this procedure ({USUAL_ROOM_DAYS} days)',
            'lookup': 'not performed yet: its only bookable room',
            'none': ''}

DIMENSIONS = (
    ('room', 'Room'),                     # first: the breakdown opens on it (operator, 19 Nov)
    ('location', 'HIS location'),
    ('procedure', 'Procedure'),
    ('patient_class', 'Patient class'),
    ('control', 'Last HIS message'),
)
BREAKDOWN_ROWS = 60

COLUMNS = (
    ('HIS order number', 'his_no'), ('Ordered on the HIS', 'ordered'), ('Last HIS message', 'control'),
    ('HIS messages', 'messages'), ('Procedure code', 'procedure_code'), ('Procedure', 'procedure'),
    ('Room', 'room'), ('Room decided by', 'room_how'), ('HIS location', 'location'), ('Patient class', 'patient_class'),
    ('MRN', 'patient_id'), ('Visit number', 'visit'),
    ('Outcome', 'outcome_label'), ('Cancelled', 'cancelled_where'), ('RIS orders', 'ris_orders'), ('Registered on the RIS', 'registered'),
    ('HIS to RIS (minutes)', 'his_to_ris_min'), ('Accession', 'accessions'), ('Appointment', 'appointment'),
    ('Exam done', 'exam_done'), ('HIS to exam done (hours)', 'his_to_done_h'),
)

_HIS_SQL = """
WITH msgs AS (
    SELECT BTRIM(h.placer_order_number) AS his_no,
           COALESCE(h.message_datetime, h.received_at) AS at, h.received_at,
           UPPER(BTRIM(substring(h.raw_message from 'ORC\\|([^|]*)'))) AS control,
           h.procedure_code, h.procedure_text, h.patient_location, h.patient_class, h.patient_id,
           BTRIM(split_part(split_part(substring(h.raw_message from 'PV1\\|[^\\r]*'), '|', 20), '^', 1)) AS visit,
           BTRIM(split_part(split_part(substring(h.raw_message from 'PV1\\|[^\\r]*'), '|', 4), '^', 7)) AS facility,
           UPPER(BTRIM(split_part(split_part(substring(h.raw_message from 'ORC\\|[^\\r]*'), '|', 18), '^', 1))) AS entering
    FROM public.hl7_orders h
    WHERE NULLIF(BTRIM(h.placer_order_number), '') IS NOT NULL
      AND UPPER(BTRIM(split_part(h.raw_message, '|', 3))) = ANY(:apps)
),
ranked AS (
    SELECT m.*, MIN(m.at) OVER (PARTITION BY m.his_no) AS ordered_at,
           COUNT(*) OVER (PARTITION BY m.his_no) AS messages,
           BOOL_OR(m.control = 'NW') OVER (PARTITION BY m.his_no) AS billed,
           -- the visit of any message of the order: a cancellation may come without PV1-19
           MAX(NULLIF(m.visit, '')) OVER (PARTITION BY m.his_no) AS any_visit,
           ROW_NUMBER() OVER (PARTITION BY m.his_no ORDER BY m.at DESC, m.received_at DESC) AS rn
    FROM msgs m
)
SELECT his_no, ordered_at, messages, billed, control, procedure_code, procedure_text,
       patient_location, patient_class, patient_id, COALESCE(NULLIF(visit, ''), any_visit) AS visit,
       facility, entering
FROM ranked
WHERE rn = 1 AND ordered_at >= :start AND ordered_at < :end
"""

# Every site's RIS orders with a HIS number from a few days before the period on (a RIS
# order is created after its HIS order), their issuer's site and their first exam done.
_RIS_SQL = """
SELECT BTRIM(o.placer_order_number) AS his_no, o.order_dbid, o.order_created_at, o.order_status,
       o.accession_number, o.scheduled_datetime, o.study_db_uid, si.id AS site_id,
       (SELECT MIN(w.exam_done_at) FROM public.std_worklist_exam_done w
         WHERE w.site_worklist_key = o.order_dbid) AS exam_done_at,
       -- the room the RIS booked it on (migration 0172), named as the usual room is
       CASE WHEN NULLIF(BTRIM(o.booked_ae_title), '') IS NOT NULL THEN
           COALESCE((SELECT NULLIF(BTRIM(m.station_name), '') FROM public.aetitle_modality_map m
                     WHERE UPPER(TRIM(m.aetitle)) = UPPER(TRIM(o.booked_ae_title)) ORDER BY m.id LIMIT 1),
                    UPPER(BTRIM(o.booked_ae_title))) END AS booked_room
FROM public.etl_orders o
LEFT JOIN public.sites si ON si.ris_issuer = o.order_control
WHERE o.placer_order_number = ANY(:numbers)          -- idx_etl_orders_placer_order_number
"""

# This site's RIS orders created in the period since the HIS feed began: with no HIS number,
# or a number the HIS never sent. The RIS orders through the site's views (no other site, no
# duplicates); the HIS's numbers on the same database (each hospital's own once it has moved).
_RIS_CREATED_SQL = """
SELECT NULLIF(BTRIM(o.placer_order_number), '') AS his_no
FROM etl_orders o
WHERE o.order_created_at >= :start AND o.order_created_at < :end
"""
_SENT_SQL = """
SELECT DISTINCT h.placer_order_number AS p FROM public.hl7_orders h
WHERE h.placer_order_number = ANY(:numbers)
  AND UPPER(BTRIM(split_part(h.raw_message, '|', 3))) = ANY(:apps)
"""


def ris_only_count(start, end, apps):
    created = [r[0] for r in db.session.execute(text(_RIS_CREATED_SQL), {'start': start, 'end': end})]
    numbers = sorted({n for n in created if n})
    sent = ({(r[0] or '').strip() for r in db.session.execute(text(_SENT_SQL), {'numbers': numbers, 'apps': apps})}
            if numbers else set())
    return {'no_his_number': sum(1 for n in created if not n),
            'not_sent': sum(1 for n in created if n and n not in sent),
            'created': len(created)}


# Procedure code -> the rooms the RIS lets it be booked on, with each room's site.
_ROOMS_SQL = """
SELECT DISTINCT UPPER(BTRIM(p.procedure_code)) AS code,
       COALESCE(NULLIF(BTRIM(m.station_name), ''), UPPER(BTRIM(m.aetitle))) AS room, m.site_id
FROM public.procedure_duration_map p
JOIN public.ris_modality_schedule_stage st ON st.sps_code_key = p.ris_sps_code_key
JOIN public.aetitle_modality_map m ON m.ris_modality_key = st.modality_key
WHERE NULLIF(BTRIM(p.procedure_code), '') IS NOT NULL AND COALESCE(m.active, TRUE)
"""


def room_lookup():
    """{procedure code: [(room, site_id), ...]} from the RIS's MODALITY_SCHEDULE. Empty when
    the nightly ETL has not created its table (a fresh install)."""
    if not db.session.execute(text("SELECT to_regclass('public.ris_modality_schedule_stage') IS NOT NULL")).scalar():
        return {}
    out = {}
    for code, room, site in db.session.execute(text(_ROOMS_SQL)):
        out.setdefault(code, []).append((room, site))
    return out


def room_of(case, lookup):
    """The procedure's bookable room at the case's hospital: (room, source)."""
    code = (case['procedure_code'] or '').upper()
    if code not in lookup:
        return NO_ROOM, 'none'
    here = sorted({r for r, s in lookup[code] if case['site_id'] is None or s is None or s == case['site_id']})
    if len(here) == 1:
        return here[0], 'lookup'
    return UNDECIDED_ROOM, 'none'


# The room each hospital performed each procedure in most, over the last USUAL_ROOM_DAYS days.
_USUAL_ROOM_SQL = f"""
WITH used AS (
    SELECT UPPER(BTRIM(p.procedure_code)) AS code, m.site_id,
           COALESCE(NULLIF(BTRIM(m.station_name), ''), UPPER(BTRIM(p.performing_ae_title))) AS room,
           COUNT(*) AS n
    FROM public.std_pps p
    JOIN public.aetitle_modality_map m ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(p.performing_ae_title))
    WHERE p.start_datetime >= now() - interval '{USUAL_ROOM_DAYS} days'
      AND NULLIF(BTRIM(p.procedure_code), '') IS NOT NULL
    GROUP BY 1, 2, 3
)
SELECT DISTINCT ON (code, site_id) code, site_id, room FROM used ORDER BY code, site_id, n DESC, room
"""


def usual_rooms():
    """{(procedure code, site_id): the room that hospital performed it in most, lately}."""
    return {(code, site): room for code, site, room in db.session.execute(text(_USUAL_ROOM_SQL))}


def performed_rooms(order_ids):
    """{RIS order id: the room the RIS performed it in} (rpt.exams.room, else its device)."""
    if not order_ids or not db.session.execute(text("SELECT to_regclass('rpt.exams') IS NOT NULL")).scalar():
        return {}
    rows = db.session.execute(text(
        "SELECT e.exam_id, COALESCE(NULLIF(BTRIM(e.room), ''), NULLIF(BTRIM(e.device), '')) AS room "
        "FROM rpt.exams e WHERE e.exam_id = ANY(:ids)"), {'ids': list(order_ids)})
    return {exam_id: room for exam_id, room in rows if room}


def on_main(statement, params=None):
    """Rows of a statement on the main database: the configuration (settings, sites)."""
    with db.engine.connect() as conn:
        return conn.execute(text(statement), params or {}).mappings().all()


# The hospital an HIS message names: PV1-3's 7th component (1000 RH, 2000 SJH = sites.hl7_building).
HIS_FACILITY_SQL = ("BTRIM(split_part(split_part(substring({t}.raw_message from 'PV1\\|[^\\r]*'), '|', 4), '^', 7))")


def his_site_clause(alias, site_code):
    """(SQL, params) keeping the HIS messages of one hospital: the code PV1-3.7 carries, else
    (no code) an SJH location or entering unit (ORC-17) ending in -J for SJH, and anything else
    for RH: the same rule as the tab's _his_site()."""
    row = on_main("SELECT hl7_building FROM sites WHERE code = :c", {'c': site_code})
    fac = HIS_FACILITY_SQL.format(t=alias)
    unit = (f"UPPER(BTRIM(split_part(split_part(substring({alias}.raw_message from 'ORC\\|[^\\r]*'), "
            f"'|', 18), '^', 1)))")
    sql = (f"({fac} = :his_site_code OR (COALESCE({fac}, '') = '' AND "
           f"(UPPER(COALESCE({alias}.patient_location, '')) LIKE :his_suffix "
           f"OR COALESCE({unit}, '') LIKE :his_suffix) = :his_is_sjh))")
    return sql, {'his_site_code': (row[0]['hl7_building'] if row else None) or '',
                 'his_suffix': '%' + SJH_SUFFIX, 'his_is_sjh': site_code == 'SJH'}


def his_apps():
    rows = on_main("SELECT value FROM settings WHERE key = :k", {'k': HIS_APPS_KEY})
    value = rows[0]['value'] if rows else None
    apps = [a.strip().upper() for a in (value or '').split(',') if a.strip()]
    return apps or list(DEFAULT_HIS_APPS)


def feed_start(apps):
    return db.session.execute(text(
        "SELECT MIN(received_at) FROM public.hl7_orders "
        "WHERE UPPER(BTRIM(split_part(raw_message, '|', 3))) = ANY(:apps)"), {'apps': apps}).scalar()


def last_ris_copy():
    """When the last successful nightly RIS orders copy began: orders after it cannot be on it.
    From the main database's ETL log, whichever hospital is read (the ETL runs there)."""
    from utils.site_db import default_site_id, use_site
    with use_site(default_site_id()):
        return db.session.execute(text(
            "SELECT MAX(start_time) FROM etl_job_log WHERE job_name = 'ORDERS_ETL' AND status = 'SUCCESS'")).scalar()


def _clean(value):
    v = (value or '').strip()
    return v if v and v.strip('^') else None


def _minutes(a, b):
    return round((b - a).total_seconds() / 60, 1) if a and b else None


def _when(v):
    return v.strftime('%Y-%m-%d %H:%M') if v else None


def _outcome(case, copied_until):
    ris = case['ris']
    if case['control'] == 'CA':
        return 'cancelled_his'
    if any(r['order_status'] == 'CM' or r['exam_done_at'] for r in ris):
        return 'done'
    if ris and all(r['order_status'] == 'CA' for r in ris):
        return 'cancelled_ris'
    if ris:
        return 'open'
    if copied_until is None or case['ordered_at'] >= copied_until:
        return 'pending'
    return 'not_on_ris'


# Cancellations seen from both sides (operator, 2026-12-07, item 4C): "Cancelled on the HIS"
# and "Cancelled on the RIS" above are exclusive outcomes, so their counts say nothing about
# whether the two systems agree. Here: cancelled on both, on the HIS only (the RIS order still
# open, or done, or there is none), on the RIS only (the HIS order still live).
CANCELS = (
    ('both', 'Cancelled on both'),
    ('his_open', 'Cancelled on the HIS only: still open on the RIS'),
    ('his_done', 'Cancelled on the HIS only: done on the RIS'),
    ('his_none', 'Cancelled on the HIS only: never on the RIS'),
    ('ris_only', 'Cancelled on the RIS only: still live on the HIS'),
)
CANCEL_LABELS = {'both': 'HIS and RIS', 'his_open': 'HIS only', 'his_done': 'HIS only',
                 'his_none': 'HIS only', 'ris_only': 'RIS only'}


def _cancel(case):
    ris = case['ris']
    his_ca = case['control'] == 'CA'
    ris_ca = bool(ris) and all(r['order_status'] == 'CA' for r in ris)
    if his_ca and ris_ca:
        return 'both'
    if his_ca:
        if not ris:
            return 'his_none'
        if any(r['order_status'] == 'CM' or r['exam_done_at'] for r in ris):
            return 'his_done'
        return 'his_open'
    if ris_ca:
        return 'ris_only'
    return None


def _shape(row, ris, copied_until):
    case = {
        'his_no': row['his_no'], 'ordered_at': row['ordered_at'], 'messages': int(row['messages']),
        'billed': bool(row.get('billed', True)),
        'control': row['control'] or UNKNOWN, 'procedure_code': _clean(row['procedure_code']),
        'procedure': _clean(row['procedure_text']) or _clean(row['procedure_code']) or UNKNOWN,
        'location': _clean(row['patient_location']) or UNKNOWN,
        'patient_class': _clean(row['patient_class']) or UNKNOWN,
        'patient_id': _clean(row['patient_id']), 'ris': ris,
        'visit': _clean(row.get('visit')),
        'facility': _clean(row.get('facility')), 'entering': _clean(row.get('entering')),
    }
    case['outcome'] = _outcome(case, copied_until)
    case['outcome_label'] = OUTCOME_LABELS[case['outcome']]
    case['cancel'] = _cancel(case)
    case['cancelled_where'] = CANCEL_LABELS.get(case['cancel'], '')
    registered = min((r['order_created_at'] for r in ris if r['order_created_at']), default=None)
    done = min((r['exam_done_at'] for r in ris if r['exam_done_at']), default=None)
    appointment = min((r['scheduled_datetime'] for r in ris if r['scheduled_datetime']), default=None)
    case.update({
        'ris_orders': len(ris), 'registered_at': registered, 'exam_done_at': done,
        'registered': _when(registered), 'exam_done': _when(done), 'appointment': _when(appointment),
        'ordered': _when(row['ordered_at']),
        'accessions': ', '.join(sorted({r['accession_number'] for r in ris if r['accession_number']})) or None,
        'his_to_ris_min': _minutes(row['ordered_at'], registered),
        'his_to_done_h': round(_minutes(row['ordered_at'], done) / 60, 1) if done else None,
        'ris_sites': {r['site_id'] for r in ris if r['site_id'] is not None},
    })
    return case


def _his_site(case, site_ids):
    """The hospital the HIS message names: its PV1-3.7 code, else an SJH location or unit."""
    code = HIS_FACILITY_SITES.get(case['facility'] or '')
    if code:
        return site_ids.get(code)
    if any((v or '').upper().endswith(SJH_SUFFIX) for v in (case['location'], case['entering'])):
        return site_ids.get('SJH')
    return None


def _assign_sites(cases, site_ids):
    """An order on the RIS: its RIS orders' site. Otherwise the hospital its HIS message names,
    else its HIS location's, when every order of that location on the RIS is at one site."""
    seen = {}
    for c in cases:
        if len(c['ris_sites']) == 1 and c['location'] != UNKNOWN:
            seen.setdefault(c['location'], set()).update(c['ris_sites'])
    for c in cases:
        his_site = _his_site(c, site_ids)
        if len(c['ris_sites']) == 1:
            c['site_id'], c['site_from'] = next(iter(c['ris_sites'])), 'ris'
        elif his_site is not None:
            c['site_id'], c['site_from'] = his_site, 'his'
        elif len(seen.get(c['location'], ())) == 1:
            c['site_id'], c['site_from'] = next(iter(seen[c['location']])), 'location'
        else:
            c['site_id'], c['site_from'] = None, None


def _median(values):
    values = [v for v in values if v is not None]
    return round(statistics.median(values), 1) if values else None


def _block(cases):
    decided = [c for c in cases if c['outcome'] != 'pending']
    on_ris = [c for c in decided if c['outcome'] in ('done', 'open', 'cancelled_ris')]
    counts = {k: sum(c['outcome'] == k for c in cases) for k, _ in OUTCOMES}
    return {
        'orders': len(cases), **counts,
        'on_ris_pct': round(100.0 * len(on_ris) / len(decided), 1) if decided else None,
        'not_on_ris_pct': round(100.0 * counts['not_on_ris'] / len(decided), 1) if decided else None,
        'median_to_ris_min': _median([c['his_to_ris_min'] for c in cases
                                      if c['his_to_ris_min'] is not None and c['his_to_ris_min'] >= 0]),
        'ris_first': sum(1 for c in cases if c['his_to_ris_min'] is not None and c['his_to_ris_min'] < 0),
        'median_to_done_h': _median([c['his_to_done_h'] for c in cases
                                     if c['his_to_done_h'] is not None and c['his_to_done_h'] >= 0]),
        'several_ris': sum(1 for c in cases if c['ris_orders'] > 1),
    }


def _breakdown(cases, key):
    groups = {}
    for c in cases:
        groups.setdefault(c[key], []).append(c)
    order = sorted(groups, key=lambda v: (-len(groups[v]), str(v)))
    rows = [{'value': v, **_block(groups[v])} for v in order]
    return {'rows': rows[:BREAKDOWN_ROWS], 'total': len(rows)}


# The left panel's filters (operator 2026-12-16): parameter -> what it compares, as the breakdown
# and the Excel show it.
FILTER_FIELDS = {'his_room': 'room', 'his_location': 'location', 'his_class': 'patient_class'}


def _kept(case, chosen):
    norm = lambda v: str(v or '').strip().upper()
    return all(norm(case[field]) in {norm(v) for v in chosen[name]}
               for name, field in FILTER_FIELDS.items() if chosen.get(name))


def build(start, end, site_id, chosen=None):
    """(cases, summary) for the HIS orders placed from start to end (dates, both included) at
    site_id, of the values chosen ({FILTER_FIELDS name: values}). Cases of another site are left
    out; those whose site is unknown are only counted. The RIS orders with no HIS order, and the
    unknown ones, are counted for the whole hospital: no filter reads them."""
    apps = his_apps()
    params = {'start': start, 'end': end + timedelta(days=1), 'apps': apps}
    his = [dict(r) for r in db.session.execute(text(_HIS_SQL), params).mappings().all()]
    ris_by_no = {}
    if his:
        for r in db.session.execute(text(_RIS_SQL), {'numbers': [h['his_no'] for h in his]}).mappings().all():
            ris_by_no.setdefault(r['his_no'], []).append(dict(r))
    copied_until = last_ris_copy()
    every = [_shape(h, ris_by_no.get(h['his_no'], []), copied_until) for h in his]
    site_ids = {code: sid for code, sid in db.session.execute(text("SELECT code, id FROM public.sites"))}
    _assign_sites(every, site_ids)
    rooms = room_lookup()
    usual = usual_rooms()
    used = performed_rooms([r['order_dbid'] for c in every for r in c['ris']])
    for c in every:
        # several RIS orders of one HIS order (4 in 3,968) performed apart: the first one's room
        actual = [used[r['order_dbid']] for r in sorted(c['ris'], key=lambda r: r['order_dbid']) if r['order_dbid'] in used]
        booked = [r['booked_room'] for r in sorted(c['ris'], key=lambda r: r['order_dbid']) if r.get('booked_room')]
        if actual:
            c['room'], c['room_from'] = actual[0], 'ris'
        elif booked:
            c['room'], c['room_from'] = booked[0], 'booked'
        elif (key := ((c['procedure_code'] or '').upper(), c['site_id'])) in usual:
            c['room'], c['room_from'] = usual[key], 'usual'
        else:
            c['room'], c['room_from'] = room_of(c, rooms)
        c['room_how'] = ROOM_HOW[c['room_from']]
    here = [c for c in every if (site_id is None or c['site_id'] == site_id) and _kept(c, chosen or {})]
    cases = [c for c in here if c['billed']]                  # billed = an NW message
    not_billed = len(here) - len(cases)
    unknown_site = sum(1 for c in every if c['site_id'] is None and c['billed']) if site_id is not None else 0
    cases.sort(key=lambda c: c['ordered_at'])

    started = feed_start(apps)
    ris_only = None
    if started is not None:
        ris_only = ris_only_count(max(started, _as_datetime(start)), params['end'], apps)
    summary = {
        'kpi': _block(cases),
        'outcomes': [{'key': k, 'label': label, 'orders': sum(c['outcome'] == k for c in cases)} for k, label in OUTCOMES],
        'cancels': [{'key': k, 'label': label, 'orders': sum(c['cancel'] == k for c in cases)} for k, label in CANCELS],
        'cancel_his': sum(1 for c in cases if c['control'] == 'CA'),
        'cancel_ris': sum(1 for c in cases if c['cancel'] in ('both', 'ris_only')),
        # cancelled on the RIS with an exam-done time there: 'Done' among the outcomes
        'cancel_ris_done': sum(1 for c in cases if c['cancel'] == 'ris_only' and c['outcome'] == 'done'),
        'breakdowns': {k: _breakdown(cases, k) for k, _ in DIMENSIONS},
        'not_on_ris': [c for c in cases if c['outcome'] == 'not_on_ris'][:200],
        'unknown_site': unknown_site, 'not_billed': not_billed,
        'feed_start': started, 'copied_until': copied_until, 'apps': apps, 'ris_only': ris_only,
        'room_from_ris': sum(1 for c in cases if c['room_from'] == 'ris'),
        'room_from_booked': sum(1 for c in cases if c['room_from'] == 'booked'),
        'room_from_usual': sum(1 for c in cases if c['room_from'] == 'usual'),
        'room_from_lookup': sum(1 for c in cases if c['room_from'] == 'lookup'),
        'room_unknown': sum(1 for c in cases if c['room_from'] == 'none'),
        'site_from_his': sum(1 for c in cases if c['site_from'] == 'his'),
        'site_from_location': sum(1 for c in cases if c['site_from'] == 'location'),
    }
    return cases, summary


def _as_datetime(d):
    from datetime import datetime, time
    return datetime.combine(d, time.min)


def workbook(start, end, cases, summary, site_label, room=None):
    """The orders as an .xlsx; with room, that room's orders only (and its figures)."""
    import xlsxwriter
    if room is not None:
        cases = [c for c in cases if c['room'] == room]
        summary = {**summary, 'kpi': _block(cases)}
    buf = io.BytesIO()
    book = xlsxwriter.Workbook(buf, {'in_memory': True, 'strings_to_formulas': False,
                                     'strings_to_urls': False, 'strings_to_numbers': False})
    sheet = book.add_worksheet('HIS vs RIS')
    bold = book.add_format({'bold': True})
    k = summary['kpi']
    sheet.write(0, 0, f'{TITLE}, {site_label}{", room " + room if room else ""}: HIS orders placed {start} to {end}', bold)
    sheet.write(1, 0, f"{k['orders']:,} HIS orders; on the RIS {k['on_ris_pct']} %; not on the RIS "
                      f"{k['not_on_ris']:,}; cancelled on the HIS {k['cancelled_his']:,}; not copied yet {k['pending']:,}")
    sheet.write(2, 0, 'One row per billed HIS order (the HIS sent it as a new order, ORC-1 NW), as its latest '
                      f"message shows it; {summary['not_billed']:,} seen only as changes are not counted. No patient names.")
    sheet.write_row(4, 0, [h for h, _ in COLUMNS], bold)
    for i, c in enumerate(cases, 5):
        sheet.write_row(i, 0, [c[key] for _, key in COLUMNS])
    sheet.freeze_panes(5, 0)
    sheet.autofilter(4, 0, 4 + len(cases), len(COLUMNS) - 1)
    sheet.set_column(0, len(COLUMNS) - 1, 16)
    book.close()
    return buf.getvalue()

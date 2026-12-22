"""
utils/er_reading.py — Report 38's reading clock: from the first open to the report, per resident
and per radiologist, for ER studies (operator, 2026-12-22).

THE REQUEST: "from first open to 1 hour after it to be reported; how many radiologists are
compliant, by resident and by radiologist; for the ER studies, how many studies each radiologist
has read, within and outside the reporting target; export each chart as CSV with the most data".
The operator's choices (2026-12-22):
  - each person is measured on their own step, not the whole study:
      resident     their own first open of the study -> their wet read (Signed 1)
      radiologist  their own first open after the wet read (their first open at all when the study
                   had no wet read, or when they signed the wet read themselves) -> their approval
  - a person is compliant when 100 % of their measured studies are within the target
    (COMPLIANT_PCT); the target is the page's "Reporting target", 1 h by default
  - two study clocks to the approval stand beside them (operator 2026-12-22: "PACS insert time
    -> final (approved TS)" and "first open -> final"), both ending at the approval: the PACS
    audit trail's first approve, else the PACS final timestamp (operator's choice, once shown that
    rep_final_timestamp is empty on most of LAUMC's studies: 0 of 2,445 in the October sample):
      arrival  images arrival (PACS insert time) -> approved (arr_*)
      open     the study's first open by any resident or radiologist -> approved (opn_*),
               measured only where first opens are known

WHERE EACH TIME COMES FROM: the PACS audit trail copy, etl_pacs_audit_events (Report 37's opens,
Report 36's wet reads and approvals: utils/sign_tat.py), so start and end are on the same clock.
'open' and 'lock' are opens; 'wetread' and 'approve' the signatures, the first of each a study.
The wet read is the resident's step unless its signer is in the PACS radiologists group
(utils/pacs_roles): those wet reads are counted aside (wet_by_radiologist), not as a resident.
First opens are known only for studies whose images arrived from where the audit copy starts and
1 January 2026 (report_41.open_known_from); earlier ones are "not measured", as are steps whose
signer never opened the study first (signed from the RIS, or the open was not copied).

Speed: the ER is a few thousand studies a month. Their audit events are read once (a set-based
join through the (study_instance_uid, event_at) index), every step worked out from that set.
"""
import statistics
from datetime import datetime, timedelta

from sqlalchemy import text

from db import db
from utils.pacs_roles import role_lookup_cte
from utils.report_41 import _MODALITY_JOIN, _name, _person_sql, _readers, open_known_from

COMPLIANT_PCT = 100
BASE_BANDS = (30, 60, 120, 240)                 # minutes; the target is always one of the edges
STEPS = (('resident', 'Residents', 'first open → wet read'),
         ('radiologist', 'Radiologists', 'first open → approval'))

_SQL = """
WITH {roles},
er AS MATERIALIZED (
    SELECT s.study_db_uid, BTRIM(s.accession_number) AS accession, s.study_date,
           NULLIF(BTRIM(s.study_instance_uid), '') AS uid,
           COALESCE(NULLIF(m.modality, 'PACS'), s.study_modality, 'Unknown') AS modality,
           NULLIF(BTRIM(s.patient_class), '') AS patient_class,
           NULLIF(BTRIM(s.patient_location), '') AS patient_location,
           s.insert_time AS arrived_at,
           s.rep_final_timestamp AS pacs_final_at
    FROM etl_didb_studies s
    {modality_join}
    WHERE s.study_date BETWEEN :start AND :end
      AND {er_where}
      -- the same expression as the modality shown: a gateway's AE is mapped to 'PACS', and the
      -- study behind it may be an SR (local sample of Oct 2026: one was listed as SR)
      AND COALESCE(NULLIF(m.modality, 'PACS'), s.study_modality, 'Unknown') NOT IN ('SR', 'OT', 'BMD')
      {mod_clause}
),
ev AS MATERIALIZED (
    SELECT e.study_instance_uid AS uid, e.kind, e.event_at, e.log_dbid, e.user_name,
           LOWER(BTRIM(e.user_name)) AS login
    FROM etl_pacs_audit_events e
    WHERE e.study_instance_uid IN (SELECT uid FROM er WHERE uid IS NOT NULL)
      AND e.event_at >= :events_from
      AND NULLIF(BTRIM(e.user_name), '') IS NOT NULL
),
wet AS MATERIALIZED (
    SELECT DISTINCT ON (uid) uid, event_at AS wet_at, user_name AS wet_by, login AS wet_login
    FROM ev WHERE kind = 'wetread' ORDER BY uid, event_at, log_dbid
),
appr AS MATERIALIZED (
    SELECT DISTINCT ON (uid) uid, event_at AS appr_at, user_name AS appr_by, login AS appr_login
    FROM ev WHERE kind = 'approve' ORDER BY uid, event_at, log_dbid
),
first_open AS MATERIALIZED (
    SELECT DISTINCT ON (uid) uid, event_at AS open_at, user_name AS open_by
    FROM ev
    WHERE kind IN ('open', 'lock') AND UPPER(SPLIT_PART(user_name, '@', 1)) = ANY(CAST(:readers AS text[]))
    ORDER BY uid, event_at, log_dbid
),
res_open AS MATERIALIZED (
    SELECT w.uid, MIN(v.event_at) AS res_open_at
    FROM wet w
    JOIN ev v ON v.uid = w.uid AND v.kind IN ('open', 'lock') AND v.login = w.wet_login
             AND v.event_at <= w.wet_at
    GROUP BY w.uid
),
rad_open AS MATERIALIZED (
    SELECT a.uid, MIN(v.event_at) AS rad_open_at
    FROM appr a
    LEFT JOIN wet w ON w.uid = a.uid
    JOIN ev v ON v.uid = a.uid AND v.kind IN ('open', 'lock') AND v.login = a.appr_login
             AND v.event_at <= a.appr_at
             AND (w.wet_at IS NULL OR w.wet_login = a.appr_login OR v.event_at >= w.wet_at)
    GROUP BY a.uid
)
SELECT er.*, fo.open_at, fo.open_by, w.wet_at, w.wet_by, ro.res_open_at,
       a.appr_at, a.appr_by, rd.rad_open_at, COALESCE(a.appr_at, er.pacs_final_at) AS final_at,
       (SELECT rl.role FROM role_lookup rl WHERE rl.login_id = UPPER(SPLIT_PART(w.wet_by, '@', 1))) AS wet_role,
       {open_person}, {wet_person}, {appr_person}
FROM er
LEFT JOIN first_open fo ON fo.uid = er.uid
LEFT JOIN wet w ON w.uid = er.uid
LEFT JOIN res_open ro ON ro.uid = er.uid
LEFT JOIN appr a ON a.uid = er.uid
LEFT JOIN rad_open rd ON rd.uid = er.uid
ORDER BY er.study_date, er.arrived_at, er.study_db_uid
"""


def minutes(start, end):
    """Minutes from start to end, one decimal; None when either is missing or end is before start."""
    if start is None or end is None or end < start:
        return None
    return round((end - start).total_seconds() / 60, 1)


def _known(row, known_from):
    ref = row.get('arrived_at')
    if ref is None and row.get('study_date') is not None:
        ref = datetime.combine(row['study_date'], datetime.min.time())
    return known_from is not None and ref is not None and ref >= known_from


def shape(row, known_from, target):
    """One study: who did each step, its minutes and whether within the target (None = not
    measured), and the two study clocks to the approval."""
    known = _known(row, known_from)
    resident = radiologist = None
    if row.get('wet_by') and row.get('wet_role') != 'radiologists':
        resident = _name(row['wet_by'], row.get('wet_alias'), row.get('wet_left'))
    if row.get('appr_by'):
        radiologist = _name(row['appr_by'], row.get('appr_alias'), row.get('appr_left'))
    res_min = minutes(row.get('res_open_at'), row.get('wet_at')) if resident and known else None
    rad_min = minutes(row.get('rad_open_at'), row.get('appr_at')) if radiologist and known else None
    arr_min = minutes(row.get('arrived_at'), row.get('final_at'))
    opn_min = minutes(row.get('open_at'), row.get('final_at')) if known else None
    return {
        'accession': row.get('accession'), 'study_date': row.get('study_date'),
        'modality': row.get('modality'), 'patient_class': row.get('patient_class'),
        'patient_location': row.get('patient_location'), 'arrived_at': row.get('arrived_at'),
        'hour': row['arrived_at'].hour if row.get('arrived_at') else None,
        'open_known': known,
        'open_at': row.get('open_at') if known else None,
        'open_by': _name(row.get('open_by'), row.get('open_alias'), row.get('open_left')) if known else None,
        'wet_at': row.get('wet_at'),
        'wet_by_radiologist': bool(row.get('wet_by')) and row.get('wet_role') == 'radiologists',
        'resident': resident, 'res_open_at': row.get('res_open_at') if known else None,
        'res_min': res_min, 'res_within': None if res_min is None else res_min <= target,
        'radiologist': radiologist, 'rad_open_at': row.get('rad_open_at') if known else None,
        'appr_at': row.get('appr_at'),
        'rad_min': rad_min, 'rad_within': None if rad_min is None else rad_min <= target,
        'final_at': row.get('final_at'),
        'arr_min': arr_min, 'arr_within': None if arr_min is None else arr_min <= target,
        'opn_min': opn_min, 'opn_within': None if opn_min is None else opn_min <= target,
    }


def _pct(part, whole):
    return round(100.0 * part / whole, 1) if whole else None


def _p90(values):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * 0.9))] if values else None


def _summary(values):
    """{'n', 'within', 'outside', 'pct', 'median', 'p90', 'avg'} of measured minutes and their
    within flags: values is [(minutes, within)] of the measured ones."""
    mins = [m for m, _ in values]
    within = sum(1 for _, w in values if w)
    return {'n': len(values), 'within': within, 'outside': len(values) - within,
            'pct': _pct(within, len(values)),
            'median': round(statistics.median(mins), 1) if mins else None,
            'p90': _p90(mins), 'avg': round(sum(mins) / len(mins), 1) if mins else None}


def _measured(studies, step):
    key = {'resident': 'res', 'radiologist': 'rad', 'arrival': 'arr', 'open': 'opn'}[step]
    return [(s[f'{key}_min'], s[f'{key}_within']) for s in studies if s[f'{key}_min'] is not None]


def figures(studies):
    """Every figure a group of studies has: volume, each step, and the two study clocks."""
    return {'studies': len(studies),
            'approved': sum(1 for s in studies if s['final_at'] is not None),
            'resident': {'steps': sum(1 for s in studies if s['resident']), **_summary(_measured(studies, 'resident'))},
            'radiologist': {'steps': sum(1 for s in studies if s['radiologist']), **_summary(_measured(studies, 'radiologist'))},
            'arrival': _summary(_measured(studies, 'arrival')),
            'open': _summary(_measured(studies, 'open'))}


def people(studies, step):
    """One row per resident (step 'resident') or radiologist: the ER studies they read, measured,
    within and outside the target, not measured, % within, median / p90 / average minutes, and
    whether compliant (every measured study within: COMPLIANT_PCT). Most studies first."""
    key = 'res' if step == 'resident' else 'rad'
    groups = {}
    for s in studies:
        if s[step]:
            groups.setdefault(s[step], []).append(s)
    out = []
    for name, items in groups.items():
        summ = _summary([(s[f'{key}_min'], s[f'{key}_within']) for s in items if s[f'{key}_min'] is not None])
        out.append({'name': name, 'read': len(items), **summ, 'not_measured': len(items) - summ['n'],
                    'compliant': summ['n'] > 0 and summ['pct'] >= COMPLIANT_PCT})
    return sorted(out, key=lambda r: (-r['read'], r['name']))


def headcount(rows):
    """{'compliant', 'measured'}: people with at least one measured study, and of them those
    compliant. "Former staff" is several people under one name: left out of the count."""
    from utils.staff_status import FORMER
    measured = [r for r in rows if r['n'] and r['name'] != FORMER]
    return {'compliant': sum(1 for r in measured if r['compliant']), 'measured': len(measured)}


def band_edges(target):
    return sorted(set(BASE_BANDS) | {int(round(target))})


def _dur(m):
    if m < 60:
        return f'{m:g} min'
    h = m / 60
    return f'{h:g} h'


def distribution(studies, target):
    """[{'label', 'upper', 'within', 'resident': {'n','pct'}, 'radiologist': {...}}] of the measured
    steps in fixed bands; the target is always an edge, so a band is wholly within or outside."""
    edges = band_edges(target)
    labels, low = [], None
    for upper in edges:
        labels.append((f'≤ {_dur(upper)}' if low is None else f'{_dur(low)} – {_dur(upper)}', upper))
        low = upper
    labels.append((f'> {_dur(low)}', None))
    out = [{'label': label, 'upper': upper, 'within': upper is not None and upper <= target}
           for label, upper in labels]
    for step in ('resident', 'radiologist'):
        mins = [m for m, _ in _measured(studies, step)]
        for band in out:
            band[step] = {'n': 0}
        for m in mins:
            for i, upper in enumerate(edges):
                if m <= upper:
                    out[i][step]['n'] += 1
                    break
            else:
                out[-1][step]['n'] += 1
        for band in out:
            band[step]['pct'] = _pct(band[step]['n'], len(mins))
    return out


def _grouped(studies, key, keys=None):
    groups = {}
    for s in studies:
        groups.setdefault(s[key], []).append(s)
    order = keys if keys is not None else sorted(groups, key=lambda k: (-len(groups[k]), str(k)))
    return [(k, figures(groups.get(k, []))) for k in order]


def fetch(start, end, params, er_where, mod_clause, target):
    """(the ER studies dated start..end, shaped; when first opens are known from)."""
    known_from = open_known_from()
    readers, _radiologists = _readers()
    db.session.execute(text("SET LOCAL jit = off"))
    sql = _SQL.format(roles=role_lookup_cte('role_lookup'), modality_join=_MODALITY_JOIN,
                      er_where=er_where, mod_clause=mod_clause,
                      open_person=_person_sql('fo.open_by', 'open'),
                      wet_person=_person_sql('w.wet_by', 'wet'),
                      appr_person=_person_sql('a.appr_by', 'appr'))
    start_d = start if not isinstance(start, str) else datetime.fromisoformat(start).date()
    bind = {**params, 'start': start, 'end': end, 'readers': readers,
            'events_from': datetime.combine(start_d - timedelta(days=2), datetime.min.time())}
    rows = db.session.execute(text(sql), bind).mappings().all()
    return [shape(dict(r), known_from, target) for r in rows], known_from


# ── CSV, one per chart (operator: "each chart with the maximum data possible and relevant") ──
EXPORT_PARTS = ('studies', 'people', 'trend', 'modality', 'hour', 'distribution', 'critical')


def _yes_no(flag):
    return None if flag is None else ('YES' if flag else 'NO')


def _ts(value):
    return value.strftime('%Y-%m-%d %H:%M:%S') if value else None


def _step_header(label):
    return [f'{label} {c}' for c in ('studies', 'measured', 'within target', 'outside target',
                                     '% within', 'median min', 'p90 min', 'average min')]


def _step_cells(f, steps=True):
    return ([f['steps']] if steps else []) + [f['n'], f['within'], f['outside'], f['pct'],
                                             f['median'], f['p90'], f['avg']]


def _figure_header(first):
    return ([first, 'ER studies', 'Approved'] + _step_header('Resident (first open → wet read)')
            + _step_header('Radiologist (first open → approval)')
            + _step_header('Arrival → approved')[1:]
            + _step_header('First open (any reader) → approved')[1:])


def _figure_cells(key, f):
    return ([key, f['studies'], f['approved']] + _step_cells(f['resident'])
            + _step_cells(f['radiologist']) + _step_cells(f['arrival'], steps=False)
            + _step_cells(f['open'], steps=False))


def export_rows(part, result, critical=None):
    """(header, rows) of one CSV. Times in minutes, target in result['target'] minutes."""
    t = result['target']
    if part == 'studies':
        header = ['Accession', 'Study date', 'Modality', 'Patient class', 'PACS location',
                  'Images arrival', 'First open known', 'First open (any reader)', 'First open by',
                  'Resident', 'Resident first open', 'Wet read', 'Resident minutes',
                  f'Resident within {t:g} min', 'Wet read signed by a radiologist',
                  'Radiologist', 'Radiologist first open', 'Approved', 'Radiologist minutes',
                  f'Radiologist within {t:g} min', 'Approved (audit trail, else PACS final)',
                  'Arrival → approved minutes', f'Arrival → approved within {t:g} min',
                  'First open → approved minutes', f'First open → approved within {t:g} min']
        rows = [[s['accession'], s['study_date'].isoformat() if s['study_date'] else None,
                 s['modality'], s['patient_class'], s['patient_location'], _ts(s['arrived_at']),
                 'YES' if s['open_known'] else 'NO', _ts(s['open_at']), s['open_by'],
                 s['resident'], _ts(s['res_open_at']), _ts(s['wet_at']), s['res_min'],
                 _yes_no(s['res_within']), 'YES' if s['wet_by_radiologist'] else 'NO',
                 s['radiologist'], _ts(s['rad_open_at']), _ts(s['appr_at']), s['rad_min'],
                 _yes_no(s['rad_within']), _ts(s['final_at']), s['arr_min'], _yes_no(s['arr_within']),
                 s['opn_min'], _yes_no(s['opn_within'])]
                for s in result['studies']]
        return header, rows
    if part == 'people':
        header = ['Role', 'Step', 'Name', 'ER studies read', 'Measured', f'Within {t:g} min',
                  f'Outside {t:g} min', 'Not measured', '% within', 'Median minutes', 'P90 minutes',
                  'Average minutes', f'Compliant ({COMPLIANT_PCT} % within)']
        rows = []
        for step, label, clock in STEPS:
            for r in result['residents' if step == 'resident' else 'radiologists']:
                rows.append([label[:-1], clock, r['name'], r['read'], r['n'], r['within'], r['outside'],
                             r['not_measured'], r['pct'], r['median'], r['p90'], r['avg'],
                             ('YES' if r['compliant'] else 'NO') if r['n'] else None])
        return header, rows
    if part in ('trend', 'modality', 'hour'):
        key, first, fmt = {'trend': ('by_day', 'Date', lambda r: r['day']),
                           'modality': ('by_modality', 'Modality', lambda r: r['modality']),
                           'hour': ('by_hour', 'Hour of arrival', lambda r: f"{r['hour']:02d}:00")}[part]
        return _figure_header(first), [_figure_cells(fmt(r), r) for r in result[key]]
    if part == 'distribution':
        header = ['Band', f'Within {t:g} min', 'Resident studies', 'Resident %',
                  'Radiologist studies', 'Radiologist %']
        return header, [[b['label'], 'YES' if b['within'] else 'NO', b['resident']['n'], b['resident']['pct'],
                         b['radiologist']['n'], b['radiologist']['pct']] for b in result['distribution']]
    if part == 'critical':
        header = ['Group', 'Studies', 'First result measured', 'First result median h', 'First result p90 h',
                  f'First result within {t / 60:g} h', 'First result % within', 'Final measured',
                  'Final report median h', 'Final report p90 h']
        rows = []
        c = critical or {}
        for name, label in (('critical', 'All critical ER studies'), ('other', 'All other ER studies')):
            g = (c.get('overall') or {}).get(name)
            if g:
                w = c.get('first_within') if name == 'critical' else {}
                rows.append([label, g['n'], g['first']['n'], g['first']['median'], g['first']['p90'],
                             (w or {}).get('n'), (w or {}).get('pct'), g['final']['n'],
                             g['final']['median'], g['final']['p90']])
        for r in c.get('by_label') or []:
            w = r.get('first_within') or {}
            rows.append([f"Finding: {r['label']}", r['n'], r['first']['n'], r['first']['median'],
                         r['first']['p90'], w.get('n'), w.get('pct'), r['final']['n'],
                         r['final']['median'], r['final']['p90']])
        return header, rows
    raise ValueError(part)


def build(start, end, params, er_where, mod_clause, target):
    """Every figure of the page, and the studies (for the export). target: minutes."""
    studies, known_from = fetch(start, end, params, er_where, mod_clause, target)
    residents, radiologists = people(studies, 'resident'), people(studies, 'radiologist')
    return {
        'target': target,
        'compliant_pct': COMPLIANT_PCT,
        'open_known_from': known_from.strftime('%Y-%m-%d') if known_from else None,
        'kpi': {**figures(studies),
                'not_known': sum(1 for s in studies if not s['open_known']),
                'wet_by_radiologist': sum(1 for s in studies if s['wet_by_radiologist']),
                'residents': headcount(residents), 'radiologists': headcount(radiologists)},
        'residents': residents,
        'radiologists': radiologists,
        'by_day': [{'day': k.isoformat() if k else None, **f} for k, f in _grouped(studies, 'study_date', sorted({s['study_date'] for s in studies if s['study_date']}))],
        'by_modality': [{'modality': k, **f} for k, f in _grouped(studies, 'modality')],
        'by_hour': [{'hour': h, **f} for h, f in _grouped(studies, 'hour', list(range(24)))],
        'distribution': distribution(studies, target),
        'studies': studies,
    }
